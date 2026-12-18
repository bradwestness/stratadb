//! Background archiving of the live owner's committed and applied journal prefix.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use strata_node::TierProfile;
use strata_node::archive::{ArchiveIncarnation, ArchivePartition, SegmentUploader, UploaderConfig};
use strata_node::coord::PartitionHead;
use strata_node::doc::{
    ArchiveJournal, ArchivePrefix, DocError, JournalReceiptCollector, JournalUploadError,
    JournalUploadQueue, PartitionDocumentStore,
};
use strata_node::repl::ReplError;
use strata_substrate::{Clock, Env, LogPosition};
use tokio::sync::{Mutex, oneshot, watch};

use crate::env::{ConfiguredObjectStore, ServerEnv};
use crate::grpc::{ServerContext, wait_for_shutdown};

mod bootstrap;
mod catalogs;
pub(crate) mod durability;
mod resume;
mod slot;
#[cfg(test)]
mod tests;

pub(crate) use bootstrap::{BootstrapArchive, prepare_bootstrap, source_for_owner};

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

struct ArchiveUploadEnv {
    server: Arc<ServerEnv>,
    advisory: Option<ConfiguredObjectStore>,
}

impl ArchiveUploadEnv {
    fn new(server: Arc<ServerEnv>) -> Self {
        let advisory = advisory_filesystem_store(server.primary_store());
        Self { server, advisory }
    }
}

impl Env for ArchiveUploadEnv {
    type PrimaryStore = ConfiguredObjectStore;
    type Log = <ServerEnv as Env>::Log;
    type PeerTransport = <ServerEnv as Env>::PeerTransport;
    type EnvClock = <ServerEnv as Env>::EnvClock;
    type Rng = <ServerEnv as Env>::Rng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        // Collision and shutdown readback use bounded workers. Creates keep
        // the filesystem store's normal durable write path.
        self.advisory
            .as_ref()
            .unwrap_or(self.server.primary_store())
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.server.log_device()
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.server.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.server.clock()
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.server.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.server.with_rng(f)
    }
}

#[derive(Clone)]
pub(crate) struct ArchiveSource {
    head: Arc<PartitionHead>,
    prefix: watch::Receiver<Option<ArchivePrefix>>,
    prepared: Option<Arc<Mutex<Option<ArchiveWorker>>>>,
}

impl ArchiveSource {
    pub(crate) fn new(store: &PartitionDocumentStore) -> Option<Self> {
        let head = store.owner().head();
        (head.tier_profile == TierProfile::Full).then(|| Self {
            head: Arc::new(head.clone()),
            prefix: store.subscribe_archive_prefix(),
            prepared: None,
        })
    }

    pub(crate) async fn staged(
        ctx: &ServerContext,
        store: PartitionDocumentStore,
    ) -> Result<(PartitionDocumentStore, Self)> {
        let mut source = Self::new(&store).context("staged A5 requires a full-profile owner")?;
        validate_staged_scope(ctx, &source.head)?;
        let worker = ArchiveWorker::prepare(ctx, &source)
            .await?
            .context("staged A5 uploader did not start")?;
        let store = store.with_staged_archive(Arc::clone(&worker.queue));
        source.prepared = Some(Arc::new(Mutex::new(Some(worker))));
        Ok((store, source))
    }

    async fn worker(&self, ctx: &ServerContext) -> Result<Option<ArchiveWorker>> {
        if ctx.bootstrap_archive.is_some() {
            return Ok(None);
        }
        if let Some(prepared) = &self.prepared {
            return Ok(prepared.lock().await.take());
        }
        ArchiveWorker::prepare(ctx, self).await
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

pub(crate) async fn run(ctx: &ServerContext) {
    let Some(source) = ctx.archive_source.read().await.clone() else {
        return;
    };
    match source.worker(ctx).await {
        Ok(Some(worker)) => worker.run_applied(ctx, source).await,
        Ok(None) => {}
        Err(err) => {
            tracing::warn!(%err, partition = %ctx.partition_id, "could not start archive uploader");
        }
    }
}

#[cfg(test)]
pub(crate) async fn spawn(ctx: &Arc<ServerContext>) -> Option<tokio::task::JoinHandle<()>> {
    let source = ctx.archive_source.read().await.clone()?;
    let worker = source.worker(ctx).await.ok()??;
    let ctx = Arc::clone(ctx);
    Some(tokio::spawn(async move {
        worker.run_applied(&ctx, source).await;
    }))
}

struct ArchiveWorker {
    config: UploaderConfig,
    queue: Arc<Mutex<JournalUploadQueue>>,
    uploader: SegmentUploader<ArchiveUploadEnv>,
    pending: JournalReceiptCollector,
    reporter: durability::Reporter,
    after: LogPosition,
}

impl ArchiveWorker {
    async fn prepare(ctx: &ServerContext, source: &ArchiveSource) -> Result<Option<Self>> {
        if source.head.owner != ctx.node_id || ctx.is_shutting_down() {
            return Ok(None);
        }
        let applied = source
            .prefix
            .borrow()
            .as_ref()
            .map_or(LogPosition(0), |prefix| prefix.applied);
        let Some(resumed) = resume::find(ctx, &source.head, applied).await else {
            return Ok(None);
        };
        if ctx.is_shutting_down() {
            return Ok(None);
        }
        Self::open(ctx, &source.head, resumed).map(Some)
    }

    fn open(
        ctx: &ServerContext,
        head: &PartitionHead,
        resumed: resume::ResumePlan,
    ) -> Result<Self> {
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
        let upload_env = Arc::new(ArchiveUploadEnv::new(Arc::clone(&ctx.env)));
        let (handle, uploader) =
            SegmentUploader::new_for_partition(upload_env, config.clone(), partition.clone())?;
        let after = resumed.point();
        let (queue, pending) =
            JournalUploadQueue::new(handle, partition, after, MAX_PENDING_RECEIPTS)?;
        let reporter = ctx.archive_durability.reporter();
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

    async fn run_applied(self, ctx: &ServerContext, source: ArchiveSource) {
        let shared = source.prepared.is_some();
        self.run(ctx, shared, std::future::ready(Some(source.prefix)))
            .await;
    }

    async fn run(
        self,
        ctx: &ServerContext,
        shared: bool,
        applied: impl Future<Output = Option<watch::Receiver<Option<ArchivePrefix>>>>,
    ) {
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
        let (source_done, source_finished) = oneshot::channel();
        let source = async {
            let drive = async {
                if let Some(prefix) = applied.await {
                    drive_journal(ctx, &queue, &prefix).await?;
                }
                Ok(())
            };
            let result: Result<()> = tokio::select! {
                biased;
                () = wait_for_shutdown(&mut source_stop) => Ok(()),
                () = wait_for_shutdown(&mut source_upload_finished) => Ok(()),
                result = drive => result,
            };
            drop(queue);
            let _ = source_done.send(());
            if let Err(err) = result {
                tracing::error!(%err, partition = %ctx.partition_id, "archive journal source stopped");
            }
        };
        let upload = async {
            let stop = async {
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut upload_stop) => {}
                    _ = source_finished, if shared => {}
                }
            };
            let result = uploader.run_until(stop).await;
            upload_done.send_replace(true);
            if let Err(err) = result {
                tracing::error!(%err, partition = %ctx.partition_id, "archive segment uploader stopped");
            }
        };
        tokio::join!(
            source,
            upload,
            collect_receipts(ctx, pending, reporter, &config, upload_finished),
            catalogs::run(ctx, &config, catalog_rx, after),
        );
    }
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
    loop {
        queue_committed(ctx, queue, applied).await?;
        ctx.env.clock().sleep(POLL_INTERVAL).await;
    }
}

async fn queue_committed(
    ctx: &ServerContext,
    queue: &Mutex<JournalUploadQueue>,
    applied: &watch::Receiver<Option<ArchivePrefix>>,
) -> Result<()> {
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
            return Ok(());
        };
        let mut queue = queue.lock().await;
        if !queue.needs_applied_prefix(&prefix) {
            return Ok(());
        }
        let source = ArchiveJournal::committed(&prefix);
        match queue.queue_batch(log, replica, &source).await {
            Ok(true) => {}
            Ok(false)
            | Err(
                JournalUploadError::StreamMismatch
                | JournalUploadError::Journal(DocError::Repl(ReplError::Fenced { .. })),
            ) => {
                return Ok(());
            }
            Err(err) => return Err(err.into()),
        }
    }
}
