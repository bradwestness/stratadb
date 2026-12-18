//! Background archiving of the live owner's committed and applied journal prefix.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::archive::{
    ArchiveIncarnation, ArchivePartition, SegmentUploader, UploadHandle, UploadReceipt,
    UploaderConfig,
};
use strata_node::coord::PartitionHead;
use strata_node::doc::{ArchivePrefix, DocLogRecord, PartitionDocumentStore};
use strata_node::repl::{
    LogRecord, MAX_RPC_ENTRIES_WIRE_BYTES, STLE_VERSION_JOURNAL, StleHeader, StleKind, encode_stle,
};
use strata_substrate::{Clock, Env, Epoch, LogEntry, LogPoint, LogPosition};
use tokio::sync::{mpsc, oneshot, watch};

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
const READ_ENTRIES: usize = 32;
const MAX_PENDING_RECEIPTS: usize = 4096;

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
        .map_or(LogPosition(0), |prefix| prefix.applied);
    let Some(resumed) = resume::find(ctx, &archive.head, applied).await else {
        return;
    };
    let after = resumed.point();
    if ctx.is_shutting_down() {
        return;
    }
    let frame_id = partition.frame_id();
    let upload_env = Arc::new(ArchiveUploadEnv::new(Arc::clone(&ctx.env)));
    let (handle, uploader) =
        match SegmentUploader::new_for_partition(upload_env, config.clone(), partition) {
            Ok(worker) => worker,
            Err(err) => {
                tracing::warn!(%err, "could not start archive segment uploader");
                return;
            }
        };
    let mut upload_stop = ctx.subscribe_shutdown();
    let mut source_stop = ctx.subscribe_shutdown();
    let catalog_rx = uploader.subscribe_landed();
    reporter.start(resumed, handle.admission());
    let (receipts, pending) = mpsc::channel(MAX_PENDING_RECEIPTS);
    let (upload_done, mut upload_finished) = oneshot::channel();
    let mut cursor = ArchiveCursor {
        queued: after.position,
        prev_epoch: after.epoch,
    };
    let source = async {
        let result = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut source_stop) => Ok(()),
            _ = &mut upload_finished => Ok(()),
            result = cursor.run(ctx, &config, frame_id, &handle, &receipts, &archive.prefix) => result,
        };
        drop(handle);
        drop(receipts);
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

struct PendingReceipt {
    after: LogPoint,
    position: LogPosition,
    receipt: UploadReceipt,
}

async fn collect_receipts(
    ctx: &ServerContext,
    mut pending: mpsc::Receiver<PendingReceipt>,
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
            while let Some(PendingReceipt { after, position, receipt }) = pending.recv().await {
                let Ok(segment) = receipt.wait().await else { break };
                let Some(sequence) = NonZeroU64::new(segment.header.sequence) else { break };
                reporter.land(&stream, sequence, after, position);
            }
        } => {}
    }
}

struct ActivatedPrefix {
    epoch: Epoch,
    barrier: LogPosition,
    applied: LogPosition,
}

impl ActivatedPrefix {
    fn for_upload(prefix: ArchivePrefix, config: &UploaderConfig) -> Option<Self> {
        if prefix.node_epoch != config.node_epoch
            || prefix.generation != config.generation
            || prefix.retention_class != config.retention_class
        {
            return None;
        }
        Some(Self {
            epoch: prefix.epoch,
            barrier: prefix.barrier,
            applied: prefix.applied,
        })
    }

    fn encode(&self, partition_id: u64, prev_epoch: Epoch, entry: &LogEntry) -> Result<Bytes> {
        ensure!(
            entry.position <= self.applied
                && ((entry.epoch < self.epoch && entry.position < self.barrier)
                    || (entry.epoch == self.epoch && entry.position >= self.barrier)),
            "journal position {} disagrees with the activated archive prefix",
            entry.position.0
        );
        let (kind, hlc_us) = match LogRecord::decode(&entry.payload)? {
            LogRecord::Barrier { epoch } if epoch == entry.epoch => (StleKind::Barrier, 0),
            LogRecord::Barrier { .. } => bail!("journal barrier epoch disagrees with its entry"),
            LogRecord::Data { payload } => {
                let record = DocLogRecord::decode(&payload)?;
                (StleKind::Write, u64::try_from(record.updated_at_micros)?)
            }
        };
        ensure!(
            entry.position != self.barrier || kind == StleKind::Barrier,
            "activated archive prefix is missing its barrier"
        );
        Ok(encode_stle(
            &StleHeader {
                version: STLE_VERSION_JOURNAL,
                kind,
                flags: 0,
                partition_id,
                epoch: entry.epoch,
                position: entry.position,
                prev_epoch,
                hlc_us,
            },
            &entry.payload,
        )?)
    }
}

#[derive(Default)]
struct ArchiveCursor {
    queued: LogPosition,
    prev_epoch: Epoch,
}

impl ArchiveCursor {
    async fn run(
        &mut self,
        ctx: &ServerContext,
        config: &UploaderConfig,
        partition_id: u64,
        handle: &UploadHandle,
        receipts: &mpsc::Sender<PendingReceipt>,
        applied: &watch::Receiver<Option<ArchivePrefix>>,
    ) -> Result<()> {
        loop {
            self.queue_committed(ctx, config, partition_id, handle, receipts, applied)
                .await?;
            if self.queued.0 == u64::MAX {
                return Ok(());
            }
            ctx.env.clock().sleep(POLL_INTERVAL).await;
        }
    }

    async fn queue_committed(
        &mut self,
        ctx: &ServerContext,
        config: &UploaderConfig,
        partition_id: u64,
        handle: &UploadHandle,
        receipts: &mpsc::Sender<PendingReceipt>,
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
        while let Some(next) = self.queued.0.checked_add(1).map(LogPosition) {
            let prefix = applied
                .borrow()
                .and_then(|prefix| ActivatedPrefix::for_upload(prefix, config));
            if let Some(prefix) = prefix.filter(|prefix| next <= prefix.applied) {
                let slice = replica
                    .read_committed_slice(
                        log,
                        &ctx.partition_id,
                        prefix.epoch,
                        next,
                        READ_ENTRIES,
                        MAX_RPC_ENTRIES_WIRE_BYTES,
                    )
                    .await?;
                if slice.promised_epoch == prefix.epoch
                    && self
                        .queue_slice(partition_id, &prefix, slice.entries, handle, receipts)
                        .await?
                {
                    continue;
                }
            }
            break;
        }
        Ok(())
    }

    async fn queue_slice(
        &mut self,
        partition_id: u64,
        prefix: &ActivatedPrefix,
        entries: Vec<LogEntry>,
        handle: &UploadHandle,
        receipts: &mpsc::Sender<PendingReceipt>,
    ) -> Result<bool> {
        let mut advanced = false;
        for entry in entries
            .into_iter()
            .take_while(|entry| entry.position <= prefix.applied)
        {
            let slot = receipts
                .reserve()
                .await
                .context("archive receipt collector stopped")?;
            let frame = prefix.encode(partition_id, self.prev_epoch, &entry)?;
            let receipt = handle.queue(prefix.epoch, frame).await?;
            slot.send(PendingReceipt {
                after: LogPoint {
                    position: self.queued,
                    epoch: self.prev_epoch,
                },
                position: entry.position,
                receipt,
            });
            self.queued = entry.position;
            self.prev_epoch = entry.epoch;
            advanced = true;
        }
        Ok(advanced)
    }
}
