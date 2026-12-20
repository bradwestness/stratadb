//! Partition log handles backed by one shared journal owner and writer queue.

pub(super) mod replay;
mod state;
mod trim;
mod writer;

#[cfg(all(test, target_os = "linux"))]
mod checkpoint_tests;
#[cfg(all(test, target_os = "linux"))]
mod roll_tests;
#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::future::{Future, ready};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, TryLockError, Weak};
use std::thread::{self, JoinHandle};

use strata_substrate::{
    DurabilityClass, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, LogReplayAnchor, LogReplayBase, LogReplayPage, LogReplayView,
    ReplicaMeta,
};
use tokio::sync::{Semaphore, oneshot, watch};

use crate::journal::JournalConfig;
use crate::journal::codec::JournalOp;
use crate::journal::queue::{WriteQueue, WriteRequest};
use crate::journal::shared_format::CHECKPOINT_RECORD_BYTES;
use crate::journal::state::JournalState;

use super::NodeJournal;
use super::provision::provision;
use state::{AttachedPartition, PublishedPartitions};
pub use trim::{
    JournalTrimGuard, JournalTrimmer, OldestFoldTargets, SealedFoldTarget, SegmentRollWatch,
};
use writer::{Command, Operation, PartitionWriter};

/// Owns the writer and shared state for all partition log handles in a node journal.
#[derive(Clone)]
pub struct PartitionJournals {
    runtime: Arc<Runtime>,
}

impl PartitionJournals {
    /// Reopens the shared journal and starts its group-commit writer.
    ///
    /// The directory and filesystem requirements of [the node journal](NodeJournal::open)
    /// apply. This uses the configured segment size as the cap on record bytes.
    pub fn open(dir: impl AsRef<Path>, config: JournalConfig) -> Result<Self, LogError> {
        let journal = NodeJournal::open(dir, config.max_segment_bytes)?;
        Ok(Self {
            runtime: Runtime::start(
                journal,
                config,
                Arc::new(WriteQueue::new()),
                PublishedPartitions::default(),
            )?,
        })
    }

    /// Opens a partition against its confirmed records and durable promise.
    ///
    /// Multiple handles for the same partition share the same confirmed state.
    pub async fn partition(&self, partition_id: u64) -> Result<PartitionJournal, LogError> {
        let attachment = Arc::new(Attachment::new(partition_id, &self.runtime.queue));
        self.runtime
            .submit(&attachment, Operation::Attach, 0)
            .await?;
        Ok(PartitionJournal {
            runtime: Arc::clone(&self.runtime),
            attachment,
        })
    }

    /// Returns a maintenance handle for this node's shared journal.
    #[must_use]
    pub fn trimmer(&self) -> JournalTrimmer {
        JournalTrimmer::new(Arc::clone(&self.runtime))
    }
}

// Each successful open registers once. Handle clones and queued requests share
// that registration, so a dropped reply cannot strand the partition view.
struct Attachment {
    partition_id: u64,
    queue: Weak<WriteQueue<Command>>,
    attached: AtomicBool,
}

impl Attachment {
    fn new(partition_id: u64, queue: &Arc<WriteQueue<Command>>) -> Self {
        Self {
            partition_id,
            queue: Arc::downgrade(queue),
            attached: AtomicBool::new(false),
        }
    }
}

impl Drop for Attachment {
    fn drop(&mut self) {
        if self.attached.load(Ordering::Acquire)
            && let Some(queue) = self.queue.upgrade()
        {
            let (reply, _) = oneshot::channel();
            let _ = queue.submit(WriteRequest {
                op: Command::Detach(self.partition_id),
                approx_bytes: 0,
                reply,
            });
        }
    }
}

struct Runtime {
    queue: Arc<WriteQueue<Command>>,
    published: Arc<RwLock<PublishedPartitions>>,
    thread: Option<JoinHandle<()>>,
    durability: DurabilityClass,
    trim_permit: Arc<Semaphore>,
    rolls: watch::Receiver<NonZeroU64>,
}

impl Runtime {
    fn start(
        journal: NodeJournal,
        mut config: JournalConfig,
        queue: Arc<WriteQueue<Command>>,
        published: PublishedPartitions,
    ) -> Result<Arc<Self>, LogError> {
        let segment_limit = usize::try_from(config.max_segment_bytes).unwrap_or(usize::MAX);
        config.max_batch_bytes = config.max_batch_bytes.min(segment_limit);
        let published = Arc::new(RwLock::new(published));
        let writer = PartitionWriter::new(journal, Arc::clone(&published))?;
        let rolls = writer.subscribe_rolls();
        let writer_queue = Arc::clone(&queue);
        let thread = thread::Builder::new()
            .name("strata-node-journal-writer".into())
            .spawn(move || writer.run(&writer_queue, &config))
            .map_err(|error| LogError::Io(format!("spawn node journal writer: {error}")))?;
        Ok(Arc::new(Self {
            queue,
            published,
            thread: Some(thread),
            durability: config.durability.into(),
            trim_permit: Arc::new(Semaphore::new(1)),
            rolls,
        }))
    }

    async fn submit(
        &self,
        attachment: &Arc<Attachment>,
        operation: Operation,
        approx_bytes: usize,
    ) -> Result<(), LogError> {
        let (reply, response) = oneshot::channel();
        self.queue.submit(WriteRequest {
            op: Command::Partition {
                attachment: Arc::clone(attachment),
                operation,
            },
            approx_bytes,
            reply,
        })?;
        response
            .await
            .map_err(|_| LogError::Io("node journal writer stopped before replying".into()))?
    }

    fn read<T>(
        &self,
        partition_id: u64,
        read: impl FnOnce(&JournalState) -> T,
    ) -> Result<T, LogError> {
        let state = self.published.read().map_err(|_| state::poisoned())?;
        state.partition(partition_id).map(read)
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.queue.close();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A partition's durable full-profile log and replica metadata within a shared journal.
///
/// Save a replica promise before writing entries, resetting the log, or persisting a checkpoint.
#[derive(Clone)]
pub struct PartitionJournal {
    attachment: Arc<Attachment>,
    runtime: Arc<Runtime>,
}

impl PartitionJournal {
    /// Durably provisions a journal directory and opens a named partition in it.
    ///
    /// The directory binds the numeric partition slot to the authoritative name
    /// before the writer can accept operations. An existing binding must match.
    /// Startup syncs the directory and its ancestry, including the directories
    /// traversed through symlinks. Keep the configured path and aliases stable.
    /// The same Linux filesystem guarantees as [the node journal](NodeJournal::open) apply.
    pub fn open_bound(
        dir: impl AsRef<Path>,
        config: JournalConfig,
        partition_id: u64,
        name: &str,
    ) -> Result<Self, LogError> {
        if !cfg!(target_os = "linux") {
            return Err(LogError::Io(
                "shared partition journals require Linux with procfs".into(),
            ));
        }
        let (directory, ancestry) = provision(dir.as_ref())?;
        let mut journal = NodeJournal::open_bound(
            directory,
            &ancestry,
            config.max_segment_bytes,
            partition_id,
            name,
        )?;
        let state = replay::recover(&mut journal, partition_id)?;
        let mut published = PublishedPartitions::default();
        published
            .partitions
            .insert(partition_id, AttachedPartition::new(state));
        let queue = Arc::new(WriteQueue::new());
        let attachment = Arc::new(Attachment::new(partition_id, &queue));
        attachment.attached.store(true, Ordering::Release);
        ancestry.verify()?;
        let runtime = Runtime::start(journal, config, queue, published)?;
        Ok(Self {
            attachment,
            runtime,
        })
    }

    #[must_use]
    pub fn partition_id(&self) -> u64 {
        self.attachment.partition_id
    }

    /// Returns a maintenance handle for the journal containing this partition.
    #[must_use]
    pub fn trimmer(&self) -> JournalTrimmer {
        JournalTrimmer::new(Arc::clone(&self.runtime))
    }

    async fn submit(&self, operation: Operation, approx_bytes: usize) -> Result<(), LogError> {
        self.runtime
            .submit(&self.attachment, operation, approx_bytes)
            .await
    }

    fn confirmed_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayView, LogError> {
        self.runtime
            .read(self.partition_id(), |state| LogReplayView {
                base: Some(LogReplayBase {
                    point: state.base,
                    context: state.replay_context.clone(),
                }),
                entries: state.read(from, max),
            })
    }

    fn with_confirmed_replay_metadata<T>(
        &self,
        inspect: impl FnOnce(&AttachedPartition) -> T,
    ) -> Result<Option<T>, LogError> {
        let published = match self.runtime.published.try_read() {
            Ok(published) => published,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Poisoned(_)) => return Err(state::poisoned()),
        };
        let id = self.partition_id();
        let partition = published.attached_partition(id)?;
        if published.writing_meta == Some(id) || published.changing_replay.contains(&id) {
            return Ok(None);
        }
        Ok(Some(inspect(partition)))
    }

    async fn append_entries(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
        guard: Option<(&LogReplayAnchor, Epoch)>,
    ) -> Result<(), LogError> {
        let bytes = entries.iter().fold(48_usize, |total, entry| {
            total.saturating_add(60).saturating_add(entry.payload.len())
        });
        let op = JournalOp::Append {
            truncate_after,
            entries: entries.to_vec(),
        };
        let operation = match guard {
            Some((anchor, epoch)) => Operation::GuardedWrite(op, anchor.clone(), epoch),
            None => Operation::Write(op),
        };
        self.submit(operation, bytes).await
    }
}

impl LogDevice for PartitionJournal {
    fn durability(&self) -> DurabilityClass {
        self.runtime.durability
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.append_entries(truncate_after, entries, None).await
    }

    async fn append_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.append_entries(truncate_after, entries, Some((anchor, epoch)))
            .await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.submit(Operation::Write(JournalOp::Reset(base)), 48)
            .await
    }

    fn read(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<Vec<LogEntry>, LogError>> + Send {
        ready(
            self.runtime
                .read(self.partition_id(), |state| state.read(from, max)),
        )
    }

    fn read_for_replay(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<LogReplayPage, LogError>> + Send {
        ready(self.confirmed_replay_view(from, max).map(Into::into))
    }

    fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> impl Future<Output = Result<LogReplayView, LogError>> + Send {
        ready(self.confirmed_replay_view(from, max))
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        let published = self
            .runtime
            .published
            .read()
            .map_err(|_| state::poisoned())?;
        let id = self.partition_id();
        let partition = published.attached_partition(id)?;
        if published.changing_replay.contains(&id) {
            return Ok(None);
        }
        Ok(Some(inspect(Some(partition.replay_anchor()))))
    }

    fn trim_before(
        &self,
        _position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        // Retention is advisory. The shared trimmer can reclaim covered segments
        // only after persisting its partition bases.
        ready(self.runtime.read(self.partition_id(), |_| ()))
    }

    async fn save_meta(&self, metadata: &ReplicaMeta) -> Result<(), LogError> {
        self.submit(Operation::SaveMeta(metadata.clone(), None), 44)
            .await
    }

    async fn save_meta_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        metadata: &ReplicaMeta,
    ) -> Result<(), LogError> {
        self.submit(
            Operation::SaveMeta(metadata.clone(), Some(anchor.clone())),
            44,
        )
        .await
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        ready(
            self.runtime
                .read(self.partition_id(), |state| state.meta.clone()),
        )
    }

    fn read_replay_metadata(
        &self,
    ) -> impl Future<Output = Result<Option<(LogReplayAnchor, Option<ReplicaMeta>)>, LogError>> + Send
    {
        ready(self.with_confirmed_replay_metadata(|partition| {
            (partition.replay_anchor(), partition.state.meta.clone())
        }))
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        self.submit(
            Operation::Write(JournalOp::RecoveryCheckpoint(checkpoint)),
            CHECKPOINT_RECORD_BYTES,
        )
        .await
    }

    async fn save_recovery_checkpoint_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        self.submit(
            Operation::GuardedWrite(
                JournalOp::RecoveryCheckpoint(checkpoint),
                anchor.clone(),
                epoch,
            ),
            CHECKPOINT_RECORD_BYTES,
        )
        .await
    }

    fn load_recovery_checkpoint(
        &self,
    ) -> impl Future<Output = Result<Option<LogRecoveryCheckpoint>, LogError>> + Send {
        ready(
            self.runtime
                .read(self.partition_id(), |state| state.checkpoint),
        )
    }

    fn with_promised_epoch(
        &self,
        epoch: Epoch,
        install: impl FnOnce() -> bool,
    ) -> Result<Option<bool>, LogError> {
        let published = match self.runtime.published.try_read() {
            Ok(published) => published,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Poisoned(_)) => return Err(state::poisoned()),
        };
        let id = self.partition_id();
        let partition = published.attached_partition(id)?;
        if published.writing_meta == Some(id) {
            return Ok(None);
        }
        Ok(Some(partition.has_promise(epoch) && install()))
    }

    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        self.with_confirmed_replay_metadata(|partition| {
            partition.has_promise(epoch) && inspect(Some(partition.replay_anchor()))
        })
    }
}
