//! Background archiving of the live owner's committed and applied journal prefix.

use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::archive::{
    ArchivePartition, SegmentUploader, UploadHandle, UploadReceipt, UploaderConfig,
};
use strata_node::coord::PartitionHead;
use strata_node::doc::{DocLogRecord, PartitionDocumentStore};
use strata_node::repl::{
    LogRecord, MAX_RPC_ENTRIES_WIRE_BYTES, STLE_VERSION_JOURNAL, StleHeader, StleKind, encode_stle,
};
use strata_substrate::{Clock, Env, Epoch, LogEntry, LogPosition};
use tokio::task::JoinHandle;

use crate::env::{ConfiguredObjectStore, ServerEnv};
use crate::grpc::{ServerContext, wait_for_shutdown};

mod catalogs;
mod resume;
#[cfg(test)]
mod tests;

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const FLUSH_TICK: Duration = Duration::from_millis(100);
const READ_ENTRIES: usize = 32;
const MAX_PENDING_RECEIPTS: usize = 4096;

fn advisory_filesystem_store(store: &ConfiguredObjectStore) -> Option<ConfiguredObjectStore> {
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

pub(crate) async fn spawn(ctx: &Arc<ServerContext>) -> Option<JoinHandle<()>> {
    let store = ctx.owner_store().await?;
    let node_epoch = ctx.env.local_node_epoch(&ctx.node_id)?.get();
    let Some(partition) = ArchivePartition::parse(&ctx.partition_id) else {
        tracing::warn!(partition = %ctx.partition_id, "partition ID does not support segment archiving");
        return None;
    };
    let ctx = Arc::clone(ctx);
    Some(tokio::spawn(async move {
        let mut stop = ctx.subscribe_shutdown();
        // A live mutation can hold this mutex across I/O before the node is ready.
        let (config, head, applied) = {
            let guard = tokio::select! {
                biased;
                () = wait_for_shutdown(&mut stop) => return,
                guard = store.lock() => guard,
            };
            let head = guard.owner().head();
            if head.tier_profile != TierProfile::Full {
                return;
            }
            let config = UploaderConfig {
                generation: head.generation,
                retention_class: head.retention_class,
                node_id: ctx.node_id.clone(),
                node_epoch,
                flush_tick: FLUSH_TICK,
                max_in_flight: 1,
            };
            let applied = guard.applied_position().min(guard.owner().commit_index());
            (config, head.clone(), applied)
        };
        run_archive(&ctx, config, partition, &head, applied).await;
    }))
}

async fn run_archive(
    ctx: &ServerContext,
    config: UploaderConfig,
    partition: ArchivePartition,
    head: &PartitionHead,
    applied: LogPosition,
) {
    let after = resume::find(ctx, head, applied).await;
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
    let mut cursor = ArchiveCursor {
        landed: after.position,
        prev_epoch: after.epoch,
        ..ArchiveCursor::default()
    };
    let source = async {
        let result = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut source_stop) => Ok(()),
            result = cursor.run(ctx, &config, frame_id, &handle) => result,
        };
        drop(handle);
        drop(cursor);
        if let Err(err) = result {
            tracing::error!(%err, partition = %ctx.partition_id, "archive journal source stopped");
        }
    };
    let ((), result, ()) = tokio::join!(
        source,
        uploader.run_until(wait_for_shutdown(&mut upload_stop)),
        catalogs::run(ctx, &config, catalog_rx, after.position),
    );
    if let Err(err) = result {
        tracing::error!(%err, partition = %ctx.partition_id, "archive segment uploader stopped");
    }
}

struct ActivatedPrefix {
    epoch: Epoch,
    barrier: LogPosition,
    applied: LogPosition,
}

impl ActivatedPrefix {
    fn capture(store: &PartitionDocumentStore, config: &UploaderConfig) -> Option<Self> {
        let owner = store.owner();
        let head = owner.head();
        if owner.is_stepped_down()
            || !head.activated
            || head.tier_profile != TierProfile::Full
            || head.generation != config.generation
            || head.retention_class != config.retention_class
        {
            return None;
        }
        let history = head.owner_history.get(&head.epoch.0)?;
        if !history.authorizes_upload(&config.node_id, config.node_epoch) {
            return None;
        }
        Some(Self {
            epoch: head.epoch,
            barrier: history.first_position?,
            applied: store.applied_position().min(owner.commit_index()),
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
    landed: LogPosition,
    prev_epoch: Epoch,
    pending: VecDeque<(LogPosition, UploadReceipt)>,
}

impl ArchiveCursor {
    fn next_position(&self) -> Option<LogPosition> {
        self.pending
            .back()
            .map_or(self.landed, |(position, _)| *position)
            .0
            .checked_add(1)
            .map(LogPosition)
    }

    async fn run(
        &mut self,
        ctx: &ServerContext,
        config: &UploaderConfig,
        partition_id: u64,
        handle: &UploadHandle,
    ) -> Result<()> {
        loop {
            self.queue_committed(ctx, config, partition_id, handle)
                .await?;
            if self.next_position().is_none() {
                return self.drain_receipts().await;
            }
            if self.pending.is_empty() {
                ctx.env.clock().sleep(POLL_INTERVAL).await;
            } else {
                self.drain_receipts().await?;
            }
        }
    }

    async fn queue_committed(
        &mut self,
        ctx: &ServerContext,
        config: &UploaderConfig,
        partition_id: u64,
        handle: &UploadHandle,
    ) -> Result<()> {
        let replica = ctx
            .replica
            .as_ref()
            .context("archive owner has no replica")?;
        let log = ctx
            .env
            .log_device()
            .context("archive owner has no journal")?;
        let store = ctx
            .owner_store()
            .await
            .context("archive owner has no document store")?;
        while let Some(next) = self.next_position() {
            let prefix = {
                let guard = store.lock().await;
                ActivatedPrefix::capture(&guard, config)
            };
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
                        .queue_slice(partition_id, &prefix, slice.entries, handle)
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
    ) -> Result<bool> {
        let mut advanced = false;
        for entry in entries
            .into_iter()
            .take_while(|entry| entry.position <= prefix.applied)
        {
            if self.pending.len() == MAX_PENDING_RECEIPTS {
                self.land_next().await?;
            }
            let frame = prefix.encode(partition_id, self.prev_epoch, &entry)?;
            let receipt = handle.queue(prefix.epoch, frame).await?;
            self.pending.push_back((entry.position, receipt));
            self.prev_epoch = entry.epoch;
            advanced = true;
        }
        Ok(advanced)
    }

    async fn land_next(&mut self) -> Result<()> {
        if let Some((position, receipt)) = self.pending.pop_front() {
            receipt.wait().await?;
            self.landed = position;
        }
        Ok(())
    }

    async fn drain_receipts(&mut self) -> Result<()> {
        while !self.pending.is_empty() {
            self.land_next().await?;
        }
        Ok(())
    }
}
