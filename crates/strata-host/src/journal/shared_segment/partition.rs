//! Partition log handles backed by one shared journal owner and writer queue.

mod replay;
mod state;
mod writer;

#[cfg(all(test, target_os = "linux"))]
mod checkpoint_tests;
#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::future::{Future, ready};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, TryLockError, Weak};
use std::thread::{self, JoinHandle};

use strata_substrate::{
    DurabilityClass, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition,
    LogRecoveryCheckpoint, ReplicaMeta,
};
use tokio::sync::oneshot;

use crate::journal::JournalConfig;
use crate::journal::codec::JournalOp;
use crate::journal::queue::{WriteQueue, WriteRequest};
use crate::journal::shared_format::CHECKPOINT_RECORD_BYTES;
use crate::journal::state::JournalState;

use super::NodeJournal;
use state::PublishedPartitions;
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
    pub fn open(dir: impl AsRef<Path>, mut config: JournalConfig) -> Result<Self, LogError> {
        let journal = NodeJournal::open(dir, config.max_segment_bytes)?;
        let segment_limit = usize::try_from(config.max_segment_bytes).unwrap_or(usize::MAX);
        config.max_batch_bytes = config.max_batch_bytes.min(segment_limit);
        let queue = Arc::new(WriteQueue::new());
        let published = Arc::new(RwLock::new(PublishedPartitions::default()));
        let writer = PartitionWriter::new(journal, Arc::clone(&published));
        let writer_queue = Arc::clone(&queue);
        let thread = thread::Builder::new()
            .name("strata-node-journal-writer".into())
            .spawn(move || writer.run(&writer_queue, &config))
            .map_err(|error| LogError::Io(format!("spawn node journal writer: {error}")))?;
        Ok(Self {
            runtime: Arc::new(Runtime {
                queue,
                published,
                thread: Some(thread),
                durability: config.durability.into(),
            }),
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
}

impl Runtime {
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
    #[must_use]
    pub fn partition_id(&self) -> u64 {
        self.attachment.partition_id
    }

    async fn submit(&self, operation: Operation, approx_bytes: usize) -> Result<(), LogError> {
        self.runtime
            .submit(&self.attachment, operation, approx_bytes)
            .await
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
        let bytes = entries.iter().fold(48_usize, |total, entry| {
            total.saturating_add(60).saturating_add(entry.payload.len())
        });
        self.submit(
            Operation::Write(JournalOp::Append {
                truncate_after,
                entries: entries.to_vec(),
            }),
            bytes,
        )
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

    fn trim_before(
        &self,
        _position: LogPosition,
    ) -> impl Future<Output = Result<(), LogError>> + Send {
        // Retention is advisory. The shared trimmer can reclaim covered segments
        // only after persisting its partition bases.
        ready(self.runtime.read(self.partition_id(), |_| ()))
    }

    async fn save_meta(&self, metadata: &ReplicaMeta) -> Result<(), LogError> {
        self.submit(Operation::SaveMeta(metadata.clone()), 44).await
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        ready(
            self.runtime
                .read(self.partition_id(), |state| state.meta.clone()),
        )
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
        let state = published.partition(self.partition_id())?;
        if published.writing_meta == Some(self.partition_id()) {
            return Ok(None);
        }
        Ok(Some(
            state
                .meta
                .as_ref()
                .is_some_and(|meta| meta.promised_epoch == epoch)
                && install(),
        ))
    }
}
