//! CRC32C-framed durable local/volume [`LogDevice`] (`FormattedJournal`) with
//! group-commit `fdatasync` batching, segment rotation/compaction, and torn-tail recovery.

mod codec;
mod crc32c;
mod header;
mod queue;
mod recovery;
mod replay;
mod segment_io;
mod segment_names;
pub mod shared_format;
#[cfg(feature = "shared-journal")]
pub mod shared_segment;
#[cfg(feature = "shared-journal")]
pub use shared_segment::{NodeJournal, PartitionJournal, PartitionJournals};
mod state;
mod writer;

use std::fmt;
use std::fs::File;
use std::future::{Future, ready};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use strata_substrate::{
    DurabilityClass, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, ReplicaMeta,
};
use tokio::sync::oneshot;

pub use queue::JournalMetricsSnapshot;
pub use recovery::RecoveryStats;

use codec::JournalOp;
use queue::{JournalMetrics, WriteQueue, WriteRequest};
use recovery::open_and_recover;
use state::SharedJournalState;
use writer::JournalWriter;

/// Host durability class for [`FormattedJournal`] (`local-file` vs `volume-file`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JournalDurability {
    /// Local NVMe / ephemeral host storage (`local-file` -> [`DurabilityClass::Node`]).
    #[default]
    LocalNode,
    /// Persistent network block volume (`volume-file` -> [`DurabilityClass::Volume`]).
    PersistentVolume,
}

impl From<JournalDurability> for DurabilityClass {
    fn from(value: JournalDurability) -> Self {
        match value {
            JournalDurability::LocalNode => Self::Node,
            JournalDurability::PersistentVolume => Self::Volume,
        }
    }
}

/// Configuration knobs for [`FormattedJournal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalConfig {
    /// Declared host durability (`local-file` vs `volume-file`).
    pub durability: JournalDurability,
    /// Optional delay window to coalesce concurrent writes before `fdatasync`.
    ///
    /// Defaults to `Duration::ZERO` (zero-latency leader-follower coalescing:
    /// an idle writer flushes immediately while concurrent callers that arrive
    /// during an in-flight `fdatasync` automatically coalesce into the next batch).
    pub group_commit_delay: Duration,
    /// Maximum number of queued write requests coalesced into a single `CommitBatch` frame.
    pub max_batch_ops: usize,
    /// Soft byte cap for a single coalesced `CommitBatch`.
    pub max_batch_bytes: usize,
    /// Maximum encoded body length accepted for any single frame (guards against OOM on corruption).
    pub max_frame_bytes: usize,
    /// Segment file size threshold that triggers rotation to a fresh segment.
    pub max_segment_bytes: u64,
    /// Total disk byte threshold at which `trim_before` triggers snapshot compaction.
    pub compact_threshold_bytes: u64,
}

impl Default for JournalConfig {
    fn default() -> Self {
        Self {
            durability: JournalDurability::LocalNode,
            group_commit_delay: Duration::ZERO,
            max_batch_ops: 128,
            max_batch_bytes: 4 * 1024 * 1024,
            max_frame_bytes: 64 * 1024 * 1024,
            max_segment_bytes: 64 * 1024 * 1024,
            compact_threshold_bytes: 16 * 1024 * 1024,
        }
    }
}

/// CRC32C-framed, group-committed durable [`LogDevice`] backed by segmented journal files.
pub struct FormattedJournal {
    dir: PathBuf,
    durability: DurabilityClass,
    shared_state: Arc<RwLock<SharedJournalState>>,
    queue: Arc<WriteQueue>,
    metrics: Arc<JournalMetrics>,
    recovery_stats: RecoveryStats,
    writer_handle: Option<JoinHandle<()>>,
    // Dropped only after `Drop::drop` closes the queue and joins `writer_handle`.
    _dir_lock: File,
}

impl fmt::Debug for FormattedJournal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FormattedJournal")
            .field("dir", &self.dir)
            .field("durability", &self.durability)
            .field("recovery_stats", &self.recovery_stats)
            .finish_non_exhaustive()
    }
}

impl FormattedJournal {
    /// Opens or creates a `local-file` (`DurabilityClass::Node`) journal with default settings.
    pub fn open_local(dir: impl AsRef<Path>) -> Result<Self, LogError> {
        Self::open(dir, JournalConfig::default())
    }

    /// Opens or creates a `volume-file` (`DurabilityClass::Volume`) journal with default settings.
    pub fn open_volume(dir: impl AsRef<Path>) -> Result<Self, LogError> {
        Self::open(
            dir,
            JournalConfig {
                durability: JournalDurability::PersistentVolume,
                ..JournalConfig::default()
            },
        )
    }

    /// Opens or creates a journal in `dir`, replaying existing segments and truncating any torn tail.
    pub fn open(dir: impl AsRef<Path>, config: JournalConfig) -> Result<Self, LogError> {
        let dir = dir.as_ref().to_path_buf();
        let (recovered, dir_lock) = open_and_recover(&dir, config.max_frame_bytes)?;
        let recovery_stats = recovered.stats;
        let shared_state = Arc::new(RwLock::new(SharedJournalState::new(
            recovered.state.clone(),
        )));
        let queue = Arc::new(WriteQueue::new());
        let metrics = Arc::new(JournalMetrics::default());

        let writer = JournalWriter::new(
            dir.clone(),
            config,
            recovered,
            Arc::clone(&shared_state),
            Arc::clone(&metrics),
        );
        let writer_queue = Arc::clone(&queue);
        let writer_handle = thread::Builder::new()
            .name("strata-journal-writer".to_owned())
            .spawn(move || writer.run(&writer_queue))
            .map_err(|e| LogError::Io(format!("spawn journal writer thread: {e}")))?;

        Ok(Self {
            dir,
            durability: DurabilityClass::from(config.durability),
            shared_state,
            queue,
            metrics,
            recovery_stats,
            writer_handle: Some(writer_handle),
            _dir_lock: dir_lock,
        })
    }

    /// Returns the journal directory path.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns recovery statistics captured when this journal was opened.
    #[must_use]
    pub const fn recovery_stats(&self) -> RecoveryStats {
        self.recovery_stats
    }

    /// Returns a point-in-time snapshot of durability and group-commit counters.
    #[must_use]
    pub fn metrics(&self) -> JournalMetricsSnapshot {
        self.metrics.snapshot()
    }

    async fn submit_op(&self, op: JournalOp, approx_bytes: usize) -> Result<(), LogError> {
        let (tx, rx) = oneshot::channel();
        self.queue.submit(WriteRequest {
            op,
            approx_bytes,
            reply: tx,
        })?;
        rx.await
            .map_err(|_| LogError::Io("journal writer terminated before replying".to_owned()))?
    }
}

impl Drop for FormattedJournal {
    fn drop(&mut self) {
        self.queue.close();
        if let Some(handle) = self.writer_handle.take() {
            let _ = handle.join();
        }
    }
}

impl LogDevice for FormattedJournal {
    fn durability(&self) -> DurabilityClass {
        self.durability
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        let approx_bytes = entries
            .iter()
            .fold(32_usize, |acc, e| acc.saturating_add(24 + e.payload.len()));
        self.submit_op(
            JournalOp::Append {
                truncate_after,
                entries: entries.to_vec(),
            },
            approx_bytes,
        )
        .await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.submit_op(JournalOp::Reset(base), 24).await
    }

    fn read(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<Vec<LogEntry>, LogError>> + Send {
        let res = self
            .shared_state
            .read()
            .map_err(|e| LogError::Io(format!("journal read lock poisoned: {e}")))
            .and_then(|guard| {
                guard.check_healthy()?;
                Ok(guard.state.read(from, max))
            });
        ready(res)
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.submit_op(JournalOp::TrimBefore(position), 16).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.submit_op(JournalOp::SaveMeta(meta.clone()), 16).await
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        let res = self
            .shared_state
            .read()
            .map_err(|e| LogError::Io(format!("journal read lock poisoned: {e}")))
            .and_then(|guard| {
                guard.check_healthy()?;
                Ok(guard.state.meta.clone())
            });
        ready(res)
    }

    fn with_promised_epoch(
        &self,
        epoch: Epoch,
        install: impl FnOnce() -> bool,
    ) -> Result<Option<bool>, LogError> {
        let guard = match self.shared_state.try_read() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(error) => return Err(LogError::Io(format!("journal read lock poisoned: {error}"))),
        };
        guard.check_healthy()?;
        // The writer marks metadata batches before any disk writes and clears the
        // marker after updating the shared state. Hold the read lock through install.
        if guard.writing_meta {
            return Ok(None);
        }
        Ok(Some(
            guard
                .state
                .meta
                .as_ref()
                .is_some_and(|meta| meta.promised_epoch == epoch)
                && install(),
        ))
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        if !cfg!(unix) {
            return Err(LogError::Io(
                "durable recovery checkpoints require Unix directory sync".into(),
            ));
        }
        self.submit_op(JournalOp::RecoveryCheckpoint(checkpoint), 53)
            .await
    }

    fn load_recovery_checkpoint(
        &self,
    ) -> impl Future<Output = Result<Option<LogRecoveryCheckpoint>, LogError>> + Send {
        let result = self
            .shared_state
            .read()
            .map_err(|e| LogError::Io(format!("journal read lock poisoned: {e}")))
            .and_then(|guard| {
                guard.check_healthy()?;
                Ok(guard.state.checkpoint)
            });
        ready(result)
    }
}
