use std::collections::BTreeSet;
use std::future::{Future, ready};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use strata_substrate::memory::{MemoryLogDevice, MemoryObjectStore};
use strata_substrate::{
    DurabilityClass, Epoch, LogError, LogPosition, LogRecoveryCheckpoint, LogReplayAnchor,
    LogReplayBase, LogReplayIncarnation, LogReplayView, ObjectPath, PutMode, ReplicaMeta,
};

use crate::archive::{
    ArchiveProgress, CatalogBuilder, SegmentBuilder, SegmentHeader, UploadedSegment,
    publish_catalog, segment_path,
};
use crate::coord::{OwnerHistoryEntry, PartitionHead, RetentionClass, create_head};
use crate::doc::{CommittedMutation, DocLogRecord, DocRecordKind};
use crate::repl::{
    LogRecord, ReclaimedStartupCommit, STLE_FLAG_STAGED_A5, STLE_VERSION_JOURNAL, StleHeader,
    StleKind, encode_stle,
};

use super::*;
use crate::repl::recovery_anchor::journal_digest;

pub(super) const PARTITION: &str = "0000000000000005";
pub(super) const NODE: &str = "node-a";
const BOOT: u64 = 9;

pub(super) struct Fixture {
    pub(super) store: MemoryObjectStore,
    pub(super) head: PartitionHead,
    pub(super) entries: Vec<LogEntry>,
    pub(super) older: SealedRecoveryAnchor,
    pub(super) cut: SealedRecoveryAnchor,
    pub(super) log: CutLog,
    pub(super) local: Arc<ReplicaState>,
    staged_frames: bool,
}

impl Fixture {
    pub(super) async fn new() -> Self {
        let entries = vec![
            barrier(1, 1),
            write(2, b"a"),
            write(3, b"b"),
            write(4, b"retained"),
        ];
        let mut head = initial_head();
        head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(4));
        Self::with_history(head, entries).await
    }

    pub(super) async fn with_history(head: PartitionHead, entries: Vec<LogEntry>) -> Self {
        let store = MemoryObjectStore::default();
        create_head(&store, &head).await.unwrap();
        Self::with_existing_head(store, head, entries).await
    }

    pub(super) async fn with_existing_head(
        store: MemoryObjectStore,
        head: PartitionHead,
        entries: Vec<LogEntry>,
    ) -> Self {
        let cut_index = entries.len() - 2;
        Self::with_cut(store, head, entries, cut_index).await
    }

    pub(super) async fn with_cut(
        store: MemoryObjectStore,
        head: PartitionHead,
        entries: Vec<LogEntry>,
        cut_index: usize,
    ) -> Self {
        let before_trim = MemoryLogDevice::default();
        before_trim.append(None, &entries).await.unwrap();
        let older = checkpoint(&before_trim, &head, point(&entries[0])).await;
        let cut = checkpoint(&before_trim, &head, point(&entries[cut_index])).await;
        let log = CutLog::new(cut.point, head.epoch, &entries[cut_index + 1..]).await;
        let local = Arc::new(ReplicaState::open(PARTITION, &log).await.unwrap());
        Self {
            store,
            head,
            entries,
            older,
            cut,
            log,
            local,
            staged_frames: false,
        }
    }

    pub(super) fn with_staged_frames(mut self) -> Self {
        self.staged_frames = true;
        self
    }

    pub(super) async fn install(&self) {
        self.install_checked(&self.head, ready(Ok(())))
            .await
            .unwrap();
    }

    pub(super) async fn install_checked(
        &self,
        head: &PartitionHead,
        confirm_head: impl Future<Output = Result<(), ReplError>>,
    ) -> Result<(), ReplError> {
        let witness = self.entries.last().unwrap();
        self.local
            .install_reclaimed_startup_commit::<ReplError>(
                &self.log,
                ReclaimedStartupCommit {
                    head,
                    anchor: &self.log.live_anchor(),
                    expiration: witness,
                    witness,
                    sealed_digest: Some(self.cut.digest),
                    max_promise: head.epoch,
                },
                confirm_head,
            )
            .await
    }

    pub(super) async fn publish(&self, entries: &[LogEntry]) {
        self.publish_for(&self.head, entries).await;
    }

    pub(super) async fn publish_for(
        &self,
        owner: &PartitionHead,
        entries: &[LogEntry],
    ) -> ObjectPath {
        self.publish_windows(owner, 60_000, &[(owner.retention_class, 1, entries)])
            .await
    }

    pub(super) async fn publish_windows(
        &self,
        owner: &PartitionHead,
        minute: u64,
        windows: &[(RetentionClass, u64, &[LogEntry])],
    ) -> ObjectPath {
        let mut catalog = CatalogBuilder::new(
            owner.generation,
            &owner.owner,
            owner.owner_node_epoch,
            minute,
        )
        .unwrap();
        for &(class, sequence, entries) in windows {
            catalog
                .record(&self.persist_slot(owner, class, sequence, entries).await)
                .unwrap();
        }
        let draft = catalog
            .finish(&ArchiveProgress::new(self.head.generation))
            .unwrap();
        publish_catalog(&self.store, owner.generation, &draft)
            .await
            .unwrap()
            .unwrap()
    }

    pub(super) async fn persist_slot(
        &self,
        owner: &PartitionHead,
        class: RetentionClass,
        sequence: u64,
        entries: &[LogEntry],
    ) -> UploadedSegment {
        let header = SegmentHeader {
            sequence,
            node_epoch: owner.owner_node_epoch,
            created_at_ms: 60_000,
        };
        let mut segment = SegmentBuilder::new(header).unwrap();
        let flags = if self.staged_frames && owner.a5_archive_mode().requires_shared_receipt() {
            STLE_FLAG_STAGED_A5
        } else {
            0
        };
        for entry in entries {
            let (kind, prior, hlc_us) = match LogRecord::decode(&entry.payload).unwrap() {
                LogRecord::Barrier { .. } | LogRecord::SplitChildBarrier { .. } => {
                    (StleKind::Barrier, Epoch(entry.epoch.0 - 1), 0)
                }
                LogRecord::Seal { .. } => (StleKind::Seal, entry.epoch, 0),
                LogRecord::ProfileSeal { .. } => (StleKind::ProfileSeal, entry.epoch, 0),
                LogRecord::Data { .. } => (StleKind::Write, entry.epoch, 42),
            };
            let frame = encode_stle(
                &StleHeader {
                    version: STLE_VERSION_JOURNAL,
                    kind,
                    flags,
                    partition_id: 5,
                    epoch: entry.epoch,
                    position: entry.position,
                    hlc_us,
                    prev_epoch: prior,
                },
                &entry.payload,
            )
            .unwrap();
            segment.push(owner.epoch, &frame).unwrap();
        }
        let receipt = UploadedSegment {
            header,
            retention_class: class,
            runs: segment.index().to_vec(),
            path: segment_path(
                owner.generation,
                class,
                &owner.owner,
                owner.owner_node_epoch,
                sequence,
            )
            .unwrap(),
        };
        self.store
            .put(&receipt.path, segment.finish(), PutMode::Create)
            .await
            .unwrap();
        receipt
    }
}

pub(super) fn initial_head() -> PartitionHead {
    let mut head =
        PartitionHead::initial(PARTITION, NODE, BTreeSet::from([NODE.to_owned()]), 1).unwrap();
    head.owner_node_epoch = BOOT;
    head.owner_history
        .insert(1, OwnerHistoryEntry::with_node_epoch(Epoch(1), NODE, BOOT));
    head.next_activate_at(2, Some(LogPosition(1))).unwrap()
}

pub(super) fn point(entry: &LogEntry) -> LogPoint {
    LogPoint {
        position: entry.position,
        epoch: entry.epoch,
    }
}

pub(super) async fn checkpoint(
    log: &impl LogDevice,
    head: &PartitionHead,
    point: LogPoint,
) -> SealedRecoveryAnchor {
    SealedRecoveryAnchor {
        point,
        digest: journal_digest(log, head, point, &[], None)
            .await
            .unwrap()
            .unwrap(),
    }
}

fn entry(position: u64, epoch: Epoch, record: &LogRecord) -> LogEntry {
    LogEntry {
        position: LogPosition(position),
        epoch,
        payload: record.encode().unwrap(),
    }
}

pub(super) fn barrier(position: u64, epoch: u64) -> LogEntry {
    let epoch = Epoch(epoch);
    entry(position, epoch, &LogRecord::Barrier { epoch })
}

pub(super) fn write(position: u64, key: &'static [u8]) -> LogEntry {
    let payload = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 42,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: Bytes::from_static(key),
        }],
    }
    .encode()
    .unwrap();
    entry(position, Epoch(1), &LogRecord::Data { payload })
}

pub(super) struct CutLog {
    journal: MemoryLogDevice,
    base: Mutex<LogReplayBase>,
    incarnation: LogReplayIncarnation,
    reset_count: AtomicU64,
    pub(super) reset_before_save: AtomicBool,
    pub(super) write_guard: tokio::sync::Mutex<()>,
}

impl CutLog {
    pub(super) async fn new(base: LogPoint, epoch: Epoch, entries: &[LogEntry]) -> Self {
        let log = Self {
            journal: MemoryLogDevice::default(),
            base: Mutex::new(LogReplayBase {
                point: base,
                context: None,
            }),
            incarnation: LogReplayIncarnation::default(),
            reset_count: AtomicU64::new(0),
            reset_before_save: AtomicBool::new(false),
            write_guard: tokio::sync::Mutex::new(()),
        };
        log.reset(base).await.unwrap();
        log.save_meta(&ReplicaMeta {
            promised_epoch: epoch,
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
        log.append(None, entries).await.unwrap();
        log
    }

    pub(super) async fn trim(&self, base: LogReplayBase) {
        let _guard = self.write_guard.lock().await;
        *self.base.lock().unwrap() = base;
    }

    pub(super) fn live_anchor(&self) -> LogReplayAnchor {
        LogReplayAnchor {
            reset_count: self.reset_count.load(Ordering::Relaxed),
            base: self.base.lock().unwrap().clone(),
            incarnation: self.incarnation.clone(),
        }
    }

    async fn maybe_reset_before_save(&self) -> Result<(), LogError> {
        if self.reset_before_save.swap(false, Ordering::Relaxed) {
            let base = self.live_anchor().base.point;
            self.reset(base).await?;
        }
        Ok(())
    }
}

impl LogDevice for CutLog {
    fn durability(&self) -> DurabilityClass {
        self.journal.durability()
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.journal.append(truncate_after, entries).await
    }

    async fn append_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        let _guard = self.write_guard.lock().await;
        if self.live_anchor() != *anchor
            || self.load_meta().await?.map(|meta| meta.promised_epoch) != Some(epoch)
        {
            return Err(LogError::ReplayAnchorChanged);
        }
        self.journal.append(truncate_after, entries).await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        assert_eq!(base, self.live_anchor().base.point);
        let _guard = self.write_guard.lock().await;
        self.journal.reset(base).await?;
        self.reset_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        let first = self.live_anchor().base.point.position.0.saturating_add(1);
        self.journal.read(from.max(LogPosition(first)), max).await
    }

    async fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayView, LogError> {
        Ok(LogReplayView {
            base: Some(self.live_anchor().base),
            entries: self.read(from, max).await?,
        })
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        let Ok(_guard) = self.write_guard.try_lock() else {
            return Ok(None);
        };
        Ok(Some(inspect(Some(self.live_anchor()))))
    }

    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        let Ok(_guard) = self.write_guard.try_lock() else {
            return Ok(None);
        };
        self.journal
            .with_promised_epoch(epoch, || inspect(Some(self.live_anchor())))
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.journal.trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.maybe_reset_before_save().await?;
        let _guard = self.write_guard.lock().await;
        self.journal.save_meta(meta).await
    }

    async fn save_meta_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        meta: &ReplicaMeta,
    ) -> Result<(), LogError> {
        self.maybe_reset_before_save().await?;
        let _guard = self.write_guard.lock().await;
        if self.live_anchor() != *anchor {
            return Err(LogError::ReplayAnchorChanged);
        }
        self.journal.save_meta(meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.journal.load_meta().await
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        self.journal.save_recovery_checkpoint(checkpoint).await
    }

    async fn save_recovery_checkpoint_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        let _guard = self.write_guard.lock().await;
        if self.live_anchor() != *anchor
            || self.load_meta().await?.map(|meta| meta.promised_epoch) != Some(epoch)
        {
            return Err(LogError::ReplayAnchorChanged);
        }
        self.journal.save_recovery_checkpoint(checkpoint).await
    }

    async fn load_recovery_checkpoint(&self) -> Result<Option<LogRecoveryCheckpoint>, LogError> {
        self.journal.load_recovery_checkpoint().await
    }
}
