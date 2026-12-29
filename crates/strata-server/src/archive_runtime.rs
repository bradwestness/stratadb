//! Background archiving of the live owner's committed and applied journal prefix.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use strata_node::TierProfile;
use strata_node::archive::{
    ArchiveIncarnation, ArchivePartition, SegmentUploader, UploadError, UploadHandle,
    UploaderConfig,
};
use strata_node::coord::PartitionHead;
use strata_node::doc::{
    ArchiveJournal, ArchivePrefix, DocError, JournalReceiptCollector, JournalUploadError,
    JournalUploadQueue, PartitionDocumentStore,
};
use strata_node::repl::ReplError;
use strata_substrate::{Clock, Env, LogError, LogPosition, LogReplayBase};
use tokio::sync::{Mutex, watch};

use crate::env::{ConfiguredObjectStore, ServerEnv};
use crate::grpc::{ServerContext, wait_for_shutdown};

mod bootstrap;
mod catalogs;
pub(crate) mod durability;
mod resume;
mod slot;
#[cfg(test)]
mod tests;

pub(crate) use bootstrap::{BootstrapArchive, PreparedOwnerArchive, prepare_bootstrap};
#[cfg(test)]
pub(crate) use bootstrap::{prepare_bootstrap_with_readback, recover_passive_replica};
pub(crate) use resume::{ProofCancelled, ProofUnavailable};

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const FLUSH_TICK: Duration = Duration::from_millis(100);
const MAX_PENDING_RECEIPTS: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

pub(crate) fn advisory_filesystem_store(
    store: &ConfiguredObjectStore,
) -> Option<ConfiguredObjectStore> {
    match store {
        ConfiguredObjectStore::Filesystem(store) => Some(ConfiguredObjectStore::Filesystem(
            store.with_advisory_reads(),
        )),
        _ => None,
    }
}

#[derive(Clone)]
pub(crate) struct ArchiveSource {
    head: Arc<PartitionHead>,
    prefix: watch::Receiver<Option<ArchivePrefix>>,
    recovered_base: Option<LogReplayBase>,
    drive: ArchiveDrive,
}

#[derive(Clone)]
enum ArchiveDrive {
    Deferred,
    Prepared(Arc<Mutex<Option<ArchiveWorker>>>),
    Attached,
}

impl ArchiveSource {
    pub(crate) fn new(store: &PartitionDocumentStore) -> Option<Self> {
        let head = store.owner().head();
        (head.tier_profile == TierProfile::Full).then(|| Self {
            head: Arc::new(head.clone()),
            prefix: store.subscribe_archive_prefix(),
            recovered_base: store.recovered_archive_base().cloned(),
            drive: ArchiveDrive::Deferred,
        })
    }

    async fn worker(&self, ctx: &ServerContext) -> Result<Option<ArchiveWorker>> {
        match &self.drive {
            ArchiveDrive::Deferred => self.start_deferred(ctx).await,
            ArchiveDrive::Prepared(worker) => Ok(worker.lock().await.take()),
            ArchiveDrive::Attached => Ok(None),
        }
    }

    async fn start_deferred(&self, ctx: &ServerContext) -> Result<Option<ArchiveWorker>> {
        while self.prefix.has_changed().is_ok()
            && self
                .prefix
                .borrow()
                .as_ref()
                .is_some_and(|prefix| prefix.epoch == self.head.epoch)
        {
            match ArchiveWorker::prepare(ctx, self).await {
                Err(err) if err.is::<ProofUnavailable>() => {}
                Err(err) if err.is::<ProofCancelled>() => return Ok(None),
                result => return result,
            }
        }
        Ok(None)
    }
}

pub(crate) fn validate_staged_scope(ctx: &ServerContext, head: &PartitionHead) -> Result<()> {
    ensure!(
        ctx.staged_a5
            .as_ref()
            .is_none_or(|policy| policy.includes(head)),
        "network.staged_a5 requires continuous protection for the head generation and retention class"
    );
    Ok(())
}

pub(crate) async fn run(ctx: &ServerContext) -> Result<()> {
    let Some(source) = ctx.archive_source.read().await.clone() else {
        return Ok(());
    };
    match source.worker(ctx).await {
        Ok(Some(worker)) => return worker.run_applied(ctx, source).await,
        Ok(None) => {}
        Err(err) => {
            tracing::warn!(%err, partition = %ctx.partition_id, "could not start archive uploader");
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) async fn spawn(ctx: &Arc<ServerContext>) -> Option<tokio::task::JoinHandle<()>> {
    let source = ctx.archive_source.read().await.clone()?;
    let worker = source.worker(ctx).await.ok()??;
    let ctx = Arc::clone(ctx);
    Some(tokio::spawn(async move {
        worker.run_applied(&ctx, source).await.unwrap();
    }))
}

struct ArchiveWorker {
    config: UploaderConfig,
    queue: Arc<Mutex<JournalUploadQueue>>,
    uploader: SegmentUploader<ServerEnv>,
    pending: JournalReceiptCollector,
    reporter: durability::Reporter,
    after: LogPosition,
}

impl ArchiveWorker {
    async fn prepare(ctx: &ServerContext, source: &ArchiveSource) -> Result<Option<Self>> {
        let Some(resumed) = Self::resume(ctx, source).await? else {
            return Ok(None);
        };
        Self::open_committed(ctx, &source.head, resumed, || std::future::ready(Ok(()))).await
    }

    async fn resume(
        ctx: &ServerContext,
        source: &ArchiveSource,
    ) -> Result<Option<resume::CommittedResume>> {
        if ctx.is_shutting_down() {
            return Err(ProofCancelled.into());
        }
        if source.head.owner != ctx.node_id {
            return Ok(None);
        }
        let applied = source
            .prefix
            .borrow()
            .as_ref()
            .map_or(LogPosition(0), |prefix| prefix.applied);
        resume::find(ctx, &source.head, applied, source.recovered_base.as_ref()).await
    }

    async fn open_committed<F: Future<Output = Result<()>> + Send>(
        ctx: &ServerContext,
        head: &PartitionHead,
        resumed: resume::CommittedResume,
        before_attempt: impl FnMut() -> F + Send,
    ) -> Result<Option<Self>> {
        resumed
            .install(ctx, head.epoch, before_attempt, |plan| {
                ctx.publish_before_shutdown(|| Self::open(ctx, head, plan))
                    .ok_or(ProofCancelled)?
            })
            .await
    }

    fn open(
        ctx: &ServerContext,
        head: &PartitionHead,
        resumed: resume::ResumePlan,
    ) -> Result<Self> {
        Self::open_with_reporter(ctx, head, resumed, || ctx.archive_durability.reporter())
    }

    fn open_with_reporter(
        ctx: &ServerContext,
        head: &PartitionHead,
        resumed: resume::ResumePlan,
        reporter: impl FnOnce() -> durability::Reporter,
    ) -> Result<Self> {
        let (config, partition) = Self::scope(ctx, head)?;
        let upload = SegmentUploader::new_for_partition(
            Arc::clone(&ctx.env),
            config.clone(),
            partition.clone(),
        )?;
        Self::with_uploader(config, partition, resumed, upload, reporter)
    }

    async fn resume_takeover(
        ctx: &ServerContext,
        head: &PartitionHead,
        resumed: resume::ResumePlan,
        verify_start: impl Future<Output = Result<bool, ReplError>>,
    ) -> Result<Option<Self>> {
        let (config, partition) = Self::scope(ctx, head)?;
        let upload = SegmentUploader::resume(
            Arc::clone(&ctx.env),
            config.clone(),
            Some(partition.clone()),
        )
        .await?;
        if !verify_start.await? {
            return Ok(None);
        }
        Self::with_uploader(config, partition, resumed, upload, || {
            ctx.archive_durability.reporter()
        })
        .map(Some)
    }

    fn scope(
        ctx: &ServerContext,
        head: &PartitionHead,
    ) -> Result<(UploaderConfig, ArchivePartition)> {
        let node_epoch = ctx
            .env
            .local_node_epoch(&ctx.node_id)
            .context("missing archive uploader incarnation")?;
        let partition = ArchivePartition::parse(&ctx.partition_id)
            .context("partition ID does not support segment archiving")?;
        let config = UploaderConfig {
            generation: head.generation,
            retention_class: head.retention_class,
            node_id: ctx.node_id.clone(),
            node_epoch: node_epoch.get(),
            flush_tick: FLUSH_TICK,
            max_in_flight: 1,
        };
        Ok((config, partition))
    }

    fn with_uploader(
        config: UploaderConfig,
        partition: ArchivePartition,
        resumed: resume::ResumePlan,
        (handle, uploader): (UploadHandle, SegmentUploader<ServerEnv>),
        reporter: impl FnOnce() -> durability::Reporter,
    ) -> Result<Self> {
        let after = resumed.point();
        let (queue, pending) =
            JournalUploadQueue::new(handle, partition, after, MAX_PENDING_RECEIPTS)?;
        let reporter = reporter();
        reporter.start(resumed, queue.admission());
        Ok(Self {
            config,
            queue: Arc::new(Mutex::new(queue)),
            uploader,
            pending,
            reporter,
            after: after.position,
        })
    }

    async fn run_applied(self, ctx: &ServerContext, source: ArchiveSource) -> Result<()> {
        let shared = matches!(source.drive, ArchiveDrive::Prepared(_));
        self.run(ctx, shared, std::future::ready(Some(source.prefix)), None)
            .await
    }

    async fn run(
        self,
        ctx: &ServerContext,
        required: bool,
        applied: impl Future<Output = Option<watch::Receiver<Option<ArchivePrefix>>>>,
        retired: Option<watch::Receiver<bool>>,
    ) -> Result<()> {
        let Self {
            config,
            queue,
            uploader,
            pending,
            reporter,
            after,
        } = self;
        let mut upload_stop = ctx.subscribe_shutdown();
        let mut source_stop = ctx.subscribe_shutdown();
        let catalog_rx = uploader.subscribe_landed();
        let (upload_done, upload_finished) = watch::channel(false);
        let mut source_upload_finished = upload_finished.clone();
        let source = async {
            let drive = async {
                let prefix = applied
                    .await
                    .context("archive journal source was dropped")?;
                drive_journal(ctx, &queue, &prefix).await
            };
            let result: Result<()> = tokio::select! {
                biased;
                () = wait_for_shutdown(&mut source_stop) => Ok(()),
                () = wait_for_shutdown(&mut source_upload_finished) => Ok(()),
                result = drive => result,
            };
            drop(queue);
            if let Err(err) = result {
                return archive_failure(
                    ctx,
                    required,
                    err.context("archive journal source stopped"),
                );
            }
            Ok(())
        };
        let upload = async {
            let mut stop_requested = false;
            let stop = async {
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut upload_stop) => {}
                    () = wait_for_retirement(retired) => {}
                }
                stop_requested = true;
            };
            let result = uploader.run_until(stop).await;
            let result = finish_uploader(ctx, required && !stop_requested, result);
            upload_done.send_replace(true);
            result
        };
        let (source_result, upload_result, (), ()) = tokio::join!(
            source,
            upload,
            collect_receipts(ctx, pending, reporter, &config, upload_finished),
            catalogs::run(ctx, &config, catalog_rx, after),
        );
        upload_result.and(source_result)
    }
}

async fn wait_for_retirement(retired: Option<watch::Receiver<bool>>) {
    match retired {
        Some(mut retired) => wait_for_shutdown(&mut retired).await,
        None => std::future::pending().await,
    }
}

fn finish_uploader(
    ctx: &ServerContext,
    required: bool,
    result: Result<(), UploadError>,
) -> Result<()> {
    match result {
        Ok(()) if required => {
            archive_failure(ctx, true, anyhow!("archive uploader exited unexpectedly"))
        }
        Ok(()) => Ok(()),
        Err(err) => archive_failure(
            ctx,
            required,
            anyhow::Error::new(err).context("archive segment uploader stopped"),
        ),
    }
}

fn archive_failure(ctx: &ServerContext, required: bool, err: anyhow::Error) -> Result<()> {
    tracing::error!(error = %format_args!("{err:#}"), partition = %ctx.partition_id, "archive worker failed");
    if required {
        ctx.set_ready(false);
        ctx.trigger_shutdown();
        return Err(err);
    }
    Ok(())
}

async fn collect_receipts(
    ctx: &ServerContext,
    mut pending: JournalReceiptCollector,
    reporter: durability::Reporter,
    config: &UploaderConfig,
    mut upload_finished: watch::Receiver<bool>,
) {
    let stream = Arc::new(slot::SlotStream {
        generation: config.generation,
        retention_class: config.retention_class,
        incarnation: ArchiveIncarnation {
            node_id: config.node_id.clone(),
            node_epoch: config.node_epoch,
        },
    });
    let mut force = ctx.subscribe_force_cancel();
    let mut closing = false;
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut force) => return,
            () = wait_for_shutdown(&mut upload_finished), if !closing => {
                pending.close();
                closing = true;
            }
            receipt = pending.next() => {
                let Ok(Some(receipt)) = receipt else { return };
                let Some(sequence) = NonZeroU64::new(receipt.segment.header.sequence) else { return };
                reporter.land(&stream, sequence, receipt.after, receipt.point.position);
            }
        }
    }
}

async fn drive_journal(
    ctx: &ServerContext,
    queue: &Mutex<JournalUploadQueue>,
    applied: &watch::Receiver<Option<ArchivePrefix>>,
) -> Result<()> {
    let mut lagging_since_ns: Option<u64> = None;
    loop {
        let still_lagging = queue_committed(ctx, queue, applied).await?;
        let now_ns = ctx.env.clock().now().0;
        if still_lagging {
            let start = *lagging_since_ns.get_or_insert(now_ns);
            ctx.record_upload_lag(Duration::from_nanos(now_ns.saturating_sub(start)));
        } else {
            lagging_since_ns = None;
            ctx.record_upload_lag(Duration::ZERO);
        }
        ctx.env.clock().sleep(POLL_INTERVAL).await;
    }
}

async fn queue_committed(
    ctx: &ServerContext,
    queue: &Mutex<JournalUploadQueue>,
    applied: &watch::Receiver<Option<ArchivePrefix>>,
) -> Result<bool> {
    let replica = ctx
        .replica
        .as_ref()
        .context("archive owner has no replica")?;
    let log = ctx
        .env
        .log_device()
        .context("archive owner has no journal")?;
    loop {
        let prefix = applied.borrow().clone();
        let Some(prefix) = prefix else {
            return Ok(false);
        };
        let mut queue = queue.lock().await;
        if !queue.needs_applied_prefix(&prefix) {
            return Ok(false);
        }
        let source = ArchiveJournal::committed(&prefix);
        match queue.queue_batch(log, replica, &source).await {
            Ok(true) => {}
            Ok(false)
            | Err(
                JournalUploadError::StreamMismatch
                | JournalUploadError::Journal(DocError::Repl(
                    ReplError::ReplayAnchorChanged
                    | ReplError::Log(LogError::ReplayAnchorChanged)
                    | ReplError::Fenced { .. },
                )),
            ) => {
                return Ok(queue.needs_applied_prefix(&prefix));
            }
            Err(err) => return Err(err.into()),
        }
    }
}
