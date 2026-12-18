//! Background archiving of the live owner's committed and applied journal prefix.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::TierProfile;
use strata_node::archive::{ArchiveIncarnation, ArchivePartition, SegmentUploader, UploaderConfig};
use strata_node::coord::PartitionHead;
use strata_node::doc::{
    ArchiveJournal, ArchivePrefix, DocError, JournalReceiptCollector, JournalUploadError,
    JournalUploadQueue, PartitionDocumentStore,
};
use strata_node::repl::ReplError;
use strata_substrate::{Clock, Env, LogPosition};
use tokio::sync::{oneshot, watch};

use crate::env::{ConfiguredObjectStore, ServerEnv};
use crate::grpc::{ServerContext, wait_for_shutdown};

mod catalogs;
pub(crate) mod durability;
mod resume;
mod slot;
#[cfg(test)]
mod tests;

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
}

impl ArchiveSource {
    pub(crate) fn new(store: &PartitionDocumentStore) -> Option<Self> {
        let head = store.owner().head();
        (head.tier_profile == TierProfile::Full).then(|| Self {
            head: Arc::new(head.clone()),
            prefix: store.subscribe_archive_prefix(),
        })
    }
}

pub(crate) async fn run(ctx: &ServerContext) {
    if let Some(worker) = prepare(ctx).await {
        worker.run(ctx).await;
    }
}

#[cfg(test)]
pub(crate) async fn spawn(ctx: &Arc<ServerContext>) -> Option<tokio::task::JoinHandle<()>> {
    let worker = prepare(ctx).await?;
    let ctx = Arc::clone(ctx);
    Some(tokio::spawn(async move { worker.run(&ctx).await }))
}

struct ArchiveWorker {
    config: UploaderConfig,
    partition: ArchivePartition,
    source: ArchiveSource,
    reporter: durability::Reporter,
}

impl ArchiveWorker {
    async fn run(self, ctx: &ServerContext) {
        run_archive(ctx, self.config, self.partition, self.source, self.reporter).await;
    }
}

async fn prepare(ctx: &ServerContext) -> Option<ArchiveWorker> {
    let source = ctx.archive_source.read().await.clone()?;
    if source.head.owner != ctx.node_id {
        return None;
    }
    let node_epoch = ctx.env.local_node_epoch(&ctx.node_id)?;
    let Some(partition) = ArchivePartition::parse(&ctx.partition_id) else {
        tracing::warn!(partition = %ctx.partition_id, "partition ID does not support segment archiving");
        return None;
    };
    let config = UploaderConfig {
        generation: source.head.generation,
        retention_class: source.head.retention_class,
        node_id: ctx.node_id.clone(),
        node_epoch: node_epoch.get(),
        flush_tick: FLUSH_TICK,
        max_in_flight: 1,
    };
    Some(ArchiveWorker {
        config,
        partition,
        source,
        reporter: ctx.archive_durability.reporter(),
    })
}

async fn run_archive(
    ctx: &ServerContext,
    config: UploaderConfig,
    partition: ArchivePartition,
    archive: ArchiveSource,
    reporter: durability::Reporter,
) {
    let applied = archive
        .prefix
        .borrow()
        .as_ref()
        .map_or(LogPosition(0), |prefix| prefix.applied);
    let Some(resumed) = resume::find(ctx, &archive.head, applied).await else {
        return;
    };
    let after = resumed.point();
    if ctx.is_shutting_down() {
        return;
    }
    let upload_env = Arc::new(ArchiveUploadEnv::new(Arc::clone(&ctx.env)));
    let (handle, uploader) =
        match SegmentUploader::new_for_partition(upload_env, config.clone(), partition.clone()) {
            Ok(worker) => worker,
            Err(err) => {
                tracing::warn!(%err, "could not start archive segment uploader");
                return;
            }
        };
    let mut upload_stop = ctx.subscribe_shutdown();
    let mut source_stop = ctx.subscribe_shutdown();
    let catalog_rx = uploader.subscribe_landed();
    let (mut queue, pending) =
        match JournalUploadQueue::new(handle, partition, after, MAX_PENDING_RECEIPTS) {
            Ok(queue) => queue,
            Err(err) => {
                tracing::warn!(%err, "could not start archive journal queue");
                return;
            }
        };
    reporter.start(resumed, queue.admission());
    let (upload_done, mut upload_finished) = oneshot::channel();
    let source = async {
        let result = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut source_stop) => Ok(()),
            _ = &mut upload_finished => Ok(()),
            result = drive_journal(ctx, &mut queue, &archive.prefix) => result,
        };
        drop(queue);
        if let Err(err) = result {
            tracing::error!(%err, partition = %ctx.partition_id, "archive journal source stopped");
        }
    };
    let upload = async {
        let result = uploader
            .run_until(wait_for_shutdown(&mut upload_stop))
            .await;
        let _ = upload_done.send(());
        if let Err(err) = result {
            tracing::error!(%err, partition = %ctx.partition_id, "archive segment uploader stopped");
        }
    };
    tokio::join!(
        source,
        upload,
        collect_receipts(ctx, pending, reporter, &config),
        catalogs::run(ctx, &config, catalog_rx, after.position),
    );
}

async fn collect_receipts(
    ctx: &ServerContext,
    mut pending: JournalReceiptCollector,
    reporter: durability::Reporter,
    config: &UploaderConfig,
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
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut force) => {}
        () = async {
            while let Ok(Some(receipt)) = pending.next().await {
                let Some(sequence) = NonZeroU64::new(receipt.segment.header.sequence) else { break };
                reporter.land(&stream, sequence, receipt.after, receipt.point.position);
            }
        } => {}
    }
}

async fn drive_journal(
    ctx: &ServerContext,
    queue: &mut JournalUploadQueue,
    applied: &watch::Receiver<Option<ArchivePrefix>>,
) -> Result<()> {
    loop {
        queue_committed(ctx, queue, applied).await?;
        if queue.queued().position.0 == u64::MAX {
            return Ok(());
        }
        ctx.env.clock().sleep(POLL_INTERVAL).await;
    }
}

async fn queue_committed(
    ctx: &ServerContext,
    queue: &mut JournalUploadQueue,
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
        let Some(prefix) = prefix.filter(|prefix| prefix.applied > queue.queued().position) else {
            return Ok(());
        };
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
