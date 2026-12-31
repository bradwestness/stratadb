//! Advisory catalog publication, isolated from the segment upload and commit paths.

use std::time::Duration;

use anyhow::{Result, bail, ensure};
use strata_node::archive::{
    ArchiveProgress, ArchiveReadError, ArchiveReader, ArchiveStep, ArchivedSegment, CatalogBuilder,
    CatalogDraft, CatalogError, LandedPrefix, UploaderConfig, publish_catalog,
};
use strata_node::coord::CoordError;
use strata_substrate::{Clock, Env, Epoch, LogPosition, ObjectStore, StoreError};
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until, timeout_at};

use crate::grpc::{ServerContext, wait_for_shutdown};

#[cfg(test)]
mod tests;

const MINUTE_MS: u64 = 60_000;
const WALL_CHECK: Duration = Duration::from_secs(1);
const RETRY_DELAY: Duration = Duration::from_secs(1);
const SHUTDOWN_RETRY_DELAY: Duration = Duration::from_millis(50);
const SHUTDOWN_READ_BUDGET: Duration = Duration::from_millis(750);
const SHUTDOWN_BUDGET: Duration = Duration::from_secs(1);

pub(super) async fn run(
    ctx: &ServerContext,
    config: &UploaderConfig,
    landed: watch::Receiver<LandedPrefix>,
    resume_after: LogPosition,
) {
    let mut shutdown = ctx.subscribe_shutdown();
    run_for_partition(
        ctx,
        &ctx.partition_id,
        config,
        landed,
        resume_after,
        wait_for_shutdown(&mut shutdown),
    )
    .await;
}

pub(crate) async fn run_for_partition(
    ctx: &ServerContext,
    partition_id: &str,
    config: &UploaderConfig,
    landed: watch::Receiver<LandedPrefix>,
    resume_after: LogPosition,
    stop: impl Future<Output = ()>,
) {
    let primary = ctx.env.primary_store();
    // The advisory filesystem handle changes GETs, including collision
    // readback, while catalog PUTs still use the normal durable write path.
    let advisory = super::advisory_filesystem_store(primary);
    let result = Publisher::starting_after(config, resume_after)
        .follow(
            advisory.as_ref().unwrap_or(primary),
            ctx.env.clock(),
            partition_id,
            landed,
            stop,
        )
        .await;
    if let Err(err) = result {
        tracing::warn!(%err, partition = %partition_id, "archive catalog publication stopped");
    }
}

struct Publisher<'a> {
    config: &'a UploaderConfig,
    progress: ArchiveProgress,
    starts_at_origin: bool,
    sequence: u64,
    minute_ms: u64,
    collecting: Option<CatalogBuilder>,
    pending: Option<CatalogDraft>,
}

impl<'a> Publisher<'a> {
    #[cfg(test)]
    fn new(config: &'a UploaderConfig) -> Self {
        Self::starting_after(config, LogPosition(0))
    }

    fn starting_after(config: &'a UploaderConfig, resume_after: LogPosition) -> Self {
        Self {
            config,
            progress: ArchiveProgress::new(config.generation),
            starts_at_origin: resume_after.0 == 0,
            sequence: 0,
            minute_ms: 0,
            collecting: None,
            pending: None,
        }
    }

    async fn follow(
        &mut self,
        store: &impl ObjectStore,
        clock: &impl Clock,
        partition: &str,
        mut landed: watch::Receiver<LandedPrefix>,
        stop: impl Future<Output = ()>,
    ) -> Result<()> {
        let mut source = SegmentSource {
            config: self.config,
            partition,
            store,
            reader: None,
        };
        let (start_shutdown, read_deadline) = watch::channel(None);
        let shutdown = Shutdown { read_deadline };
        let closed = landed_closed(landed.clone());
        let (deadline, drain) = {
            // Keep the same reads and writes in flight when shutdown begins.
            let mut follow =
                std::pin::pin!(self.read_prefix(clock, &mut source, &mut landed, &shutdown));
            let finished = tokio::select! {
                biased;
                () = stop => false,
                () = closed => false,
                result = &mut follow => {
                    result?;
                    true
                }
            };
            let started = Instant::now();
            start_shutdown.send_replace(Some(started + SHUTDOWN_READ_BUDGET));
            let deadline = started + SHUTDOWN_BUDGET;
            let drain = if finished {
                Ok(())
            } else {
                timeout_at(deadline, follow).await?
            };
            (deadline, drain)
        };
        timeout_at(deadline, self.flush(store, clock, &shutdown)).await??;
        drain
    }

    async fn read_prefix(
        &mut self,
        clock: &impl Clock,
        source: &mut SegmentSource<'_, impl ObjectStore>,
        landed: &mut watch::Receiver<LandedPrefix>,
        shutdown: &Shutdown,
    ) -> Result<()> {
        loop {
            self.publish_pending(source.store, clock, shutdown).await?;
            self.roll_minute(clock.wall().0 / 1000)?;
            self.publish_pending(source.store, clock, shutdown).await?;
            let prefix = *landed.borrow_and_update();
            if prefix.sequence > self.sequence {
                self.read_segment(clock, source, prefix.upload_epoch, shutdown)
                    .await?;
            } else if !self.wait_for_work(clock, landed, shutdown).await {
                return Ok(());
            }
        }
    }

    async fn read_segment(
        &mut self,
        clock: &impl Clock,
        source: &mut SegmentSource<'_, impl ObjectStore>,
        epoch: Epoch,
        shutdown: &Shutdown,
    ) -> Result<()> {
        let store = source.store;
        let mut next = std::pin::pin!(source.read_retrying(clock, epoch, shutdown));
        let mut cutoff = std::pin::pin!(shutdown.read_cutoff());
        loop {
            tokio::select! {
                biased;
                () = &mut cutoff => bail!("shutdown deadline reached while reading landed segments"),
                segment = &mut next => return self.capture(clock.wall().0 / 1000, &segment?),
                () = clock.sleep(WALL_CHECK), if self.collecting.is_some() => {
                    self.roll_minute(clock.wall().0 / 1000)?;
                    self.publish_pending(store, clock, shutdown).await?;
                }
            }
        }
    }

    async fn wait_for_work(
        &self,
        clock: &impl Clock,
        landed: &mut watch::Receiver<LandedPrefix>,
        shutdown: &Shutdown,
    ) -> bool {
        tokio::select! {
            biased;
            changed = landed.changed() => changed.is_ok(),
            () = shutdown.read_cutoff() => false,
            () = clock.sleep(WALL_CHECK), if self.collecting.is_some() => true,
        }
    }

    fn roll_minute(&mut self, observed_ms: u64) -> Result<()> {
        let minute_ms = observed_ms - observed_ms % MINUTE_MS;
        if minute_ms > self.minute_ms {
            self.finish_minute()?;
            self.minute_ms = minute_ms;
        }
        Ok(())
    }

    fn capture(&mut self, observed_ms: u64, archived: &ArchivedSegment) -> Result<()> {
        self.roll_minute(observed_ms)?;
        // A resumed stream can publish its spans. Its earlier positions still
        // belong to other streams and cannot support this catalog's watermark.
        if self.starts_at_origin {
            self.progress.observe(archived)?;
        }
        if !archived.runs().is_empty() {
            if self.collecting.is_none() {
                self.collecting = Some(CatalogBuilder::new(
                    self.config.generation,
                    &self.config.node_id,
                    self.config.node_epoch,
                    self.minute_ms,
                )?);
            }
            if let Some(collecting) = &mut self.collecting {
                collecting.record_verified(archived)?;
            }
        }
        self.sequence = archived.header.sequence;
        Ok(())
    }

    fn finish_minute(&mut self) -> Result<()> {
        ensure!(
            self.collecting.is_none() || self.pending.is_none(),
            "previous catalog minute is still pending"
        );
        if let Some(builder) = self.collecting.take() {
            self.pending = Some(builder.finish(&self.progress)?);
        }
        Ok(())
    }

    async fn flush(
        &mut self,
        store: &impl ObjectStore,
        clock: &impl Clock,
        shutdown: &Shutdown,
    ) -> Result<()> {
        self.publish_pending(store, clock, shutdown).await?;
        self.finish_minute()?;
        self.publish_pending(store, clock, shutdown).await
    }

    async fn publish_pending(
        &mut self,
        store: &impl ObjectStore,
        clock: &impl Clock,
        shutdown: &Shutdown,
    ) -> Result<()> {
        loop {
            match self.publish_one(store).await {
                Ok(()) => return Ok(()),
                Err(
                    CatalogError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_))
                    | CatalogError::AmbiguousWrite(_),
                ) => shutdown.retry(clock).await,
                Err(err) => return Err(err.into()),
            }
        }
    }

    async fn publish_one(&mut self, store: &impl ObjectStore) -> Result<(), CatalogError> {
        let Some(draft) = &self.pending else {
            return Ok(());
        };
        match publish_catalog(store, self.config.generation, draft).await {
            Ok(_) => {}
            Err(CatalogError::Conflict(path)) => {
                tracing::warn!(%path, "archive catalog minute already contains different data");
            }
            Err(err) => return Err(err),
        }
        self.pending = None;
        Ok(())
    }
}

struct Shutdown {
    read_deadline: watch::Receiver<Option<Instant>>,
}

impl Shutdown {
    async fn read_cutoff(&self) {
        let mut read_deadline = self.read_deadline.clone();
        let deadline = read_deadline
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|deadline| *deadline);
        if let Some(deadline) = deadline {
            sleep_until(deadline).await;
        }
    }

    async fn retry(&self, clock: &impl Clock) {
        let mut read_deadline = self.read_deadline.clone();
        if read_deadline.borrow_and_update().is_none() {
            tokio::select! {
                biased;
                _ = read_deadline.changed() => {}
                () = clock.sleep(RETRY_DELAY) => return,
            }
        }
        clock.sleep(SHUTDOWN_RETRY_DELAY).await;
    }
}

async fn landed_closed(mut landed: watch::Receiver<LandedPrefix>) {
    while landed.changed().await.is_ok() {}
}

struct SegmentSource<'a, S> {
    config: &'a UploaderConfig,
    partition: &'a str,
    store: &'a S,
    reader: Option<ArchiveReader<'a, S>>,
}

impl<S: ObjectStore> SegmentSource<'_, S> {
    async fn read_retrying(
        &mut self,
        clock: &impl Clock,
        epoch: Epoch,
        shutdown: &Shutdown,
    ) -> Result<ArchivedSegment> {
        loop {
            if let Some(segment) = self.next(epoch).await? {
                return Ok(segment);
            }
            shutdown.retry(clock).await;
        }
    }

    async fn next(&mut self, epoch: Epoch) -> Result<Option<ArchivedSegment>> {
        match self.read(epoch).await {
            Ok(Some(ArchiveStep::Segment(segment))) => Ok(Some(segment)),
            Ok(Some(ArchiveStep::Fenced(_) | ArchiveStep::Exhausted)) => {
                bail!("archive stream ended before the latest landed sequence")
            }
            Ok(None | Some(ArchiveStep::Gap { .. }))
            | Err(
                ArchiveReadError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_))
                | ArchiveReadError::Coordination(CoordError::Store(
                    StoreError::Unavailable(_) | StoreError::Indeterminate(_),
                )),
            ) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn read(&mut self, epoch: Epoch) -> Result<Option<ArchiveStep>, ArchiveReadError> {
        if self.reader.is_none() {
            let reader = ArchiveReader::open(
                self.store,
                self.partition,
                self.config.retention_class,
                &self.config.node_id,
                self.config.node_epoch,
            )
            .await?;
            if reader.generation() != self.config.generation {
                return Err(strata_node::archive::ArchiveError::Format(
                    "catalog stream generation changed",
                )
                .into());
            }
            self.reader = Some(reader);
        }
        match &mut self.reader {
            Some(reader) => reader.next_for_catalog(epoch).await,
            None => Ok(None),
        }
    }
}
