use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use strata_substrate::{Clock, Env, Epoch, MonoTime, ObjectPath, StoreError};
use thiserror::Error;
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinError;

pub(crate) use self::queue::JournalUploadHandle;
use self::queue::{AdmissionState, ReceiptSender, Request};
pub use self::queue::{UploadAdmission, UploadHandle, UploadReceipt};
pub(crate) use self::resume::{ResumedStream, ResumedUpload};
use self::tasks::{Landed, UploadTasks};
use super::{
    ArchiveError, ArchivePartition, ArchiveReadError, MAX_SEGMENT_BYTES, RunIndex, SegmentBuilder,
    SegmentHeader, segment_path_in,
};
use crate::coord::RetentionClass;

mod queue;
mod resume;
mod tasks;

const QUEUE_FRAMES: usize = 32;
const MAX_BATCH_FRAMES: usize = 4096;
const SHUTDOWN_RECONCILE_BUDGET: Duration = Duration::from_millis(250);

/// Configuration of one node incarnation's upload stream for a retention class.
#[derive(Clone, Debug)]
pub struct UploaderConfig {
    pub generation: u64,
    pub retention_class: RetentionClass,
    pub node_id: String,
    pub node_epoch: u64,
    /// Maximum delay from the first buffered frame to a flush when a slot is available.
    pub flush_tick: Duration,
    /// Maximum number of assigned sequences beyond the published contiguous prefix.
    pub max_in_flight: usize,
}

impl UploaderConfig {
    fn path(
        &self,
        partition: Option<&ArchivePartition>,
        sequence: u64,
    ) -> Result<ObjectPath, ArchiveError> {
        segment_path_in(
            partition,
            self.generation,
            self.retention_class,
            &self.node_id,
            self.node_epoch,
            sequence,
        )
    }
}

/// Errors encountered while queueing or uploading a segment.
#[derive(Debug, Error)]
pub enum UploadError {
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("flush tick must be 25–1000 ms, with 1–4 in-flight segments")]
    InvalidConfig,
    #[error("archive upload queue is full")]
    QueueFull,
    #[error("archive uploader stopped")]
    Stopped,
    #[error("archive upload partition {0:?} is reserved for its journal cursor")]
    JournalPartitionClaimed(ArchivePartition),
    #[error("archive upload partition {0:?} already accepted raw frames")]
    RawPartitionAlreadyUsed(ArchivePartition),
    #[error("archive sequence exhausted for this node incarnation")]
    SequenceExhausted,
    #[error("monotonic clock cannot represent the next archive upload retry deadline")]
    RetryDeadlineExhausted,
    #[error("archive slot {0} is occupied by a fence or different bytes")]
    SlotOccupied(ObjectPath),
    #[error("cannot resume an archive stream with gaps in its physical slots")]
    ResumeGap,
    #[error("could not verify the existing archive stream: {0}")]
    ResumeRead(#[from] ArchiveReadError),
    #[error("archive upload task failed: {0}")]
    Task(#[from] JoinError),
}

/// Metadata for an immutably stored segment in the contiguous landed sequence prefix.
/// Callers must verify partition epoch activation before treating the run as committed.
#[derive(Debug)]
pub struct UploadedSegment {
    pub header: SegmentHeader,
    pub retention_class: RetentionClass,
    pub path: ObjectPath,
    pub runs: Vec<RunIndex>,
}

/// The uploader's contiguous prefix of durably stored segment slots.
#[derive(Clone, Copy, Debug, Default)]
pub struct LandedPrefix {
    /// Last published sequence, or zero before the first segment lands.
    pub sequence: u64,
    /// Highest upload epoch across all runs in the prefix.
    pub upload_epoch: Epoch,
}

struct Batch {
    header: SegmentHeader,
    deadline: MonoTime,
    builder: SegmentBuilder,
    receipts: Vec<ReceiptSender>,
}

impl Batch {
    fn add(&mut self, request: Request) -> Result<Option<Request>, ArchiveError> {
        match self
            .builder
            .push_checked(request.header, request.upload_epoch, &request.frame)
        {
            Ok(()) => {
                self.receipts.push(request.done);
                Ok(None)
            }
            Err(ArchiveError::SegmentFull) => Ok(Some(request)),
            Err(err) => Err(err),
        }
    }

    fn flush_due(&self, now: MonoTime) -> bool {
        self.receipts.len() == MAX_BATCH_FRAMES || now >= self.deadline
    }
}

/// Single worker for one generation, node incarnation, and retention class.
///
/// Create one worker for each active retention class. A fresh worker starts at sequence 1,
/// and a process restart must use a new node epoch. Use [`Self::resume`] to replace a
/// quiesced worker within the same boot.
pub struct SegmentUploader<E: Env> {
    env: Arc<E>,
    config: Arc<UploaderConfig>,
    partition: Option<ArchivePartition>,
    requests: mpsc::Receiver<Request>,
    byte_budget: Arc<Semaphore>,
    admission: Arc<Mutex<AdmissionState>>,
    tasks: UploadTasks,
    landed: BTreeMap<u64, Landed>,
    last_allocated: u64,
    last_published: u64,
    progress: watch::Sender<LandedPrefix>,
    batch: Option<Batch>,
    deferred: Option<Request>,
    closed: bool,
}

impl<E: Env> SegmentUploader<E> {
    /// Constructs a producer and its worker. Drive the worker with [`Self::run`].
    pub fn new(env: Arc<E>, config: UploaderConfig) -> Result<(UploadHandle, Self), UploadError> {
        Self::new_scoped(env, config, None)
    }

    /// Constructs a producer scoped to one partition and its worker.
    /// Canonical partitions share a stream, so use [`Self::new`] for multiplexing.
    pub fn new_for_partition(
        env: Arc<E>,
        config: UploaderConfig,
        partition: ArchivePartition,
    ) -> Result<(UploadHandle, Self), UploadError> {
        Self::new_scoped(env, config, Some(partition))
    }

    fn new_scoped(
        env: Arc<E>,
        config: UploaderConfig,
        partition: Option<ArchivePartition>,
    ) -> Result<(UploadHandle, Self), UploadError> {
        if !(Duration::from_millis(25)..=Duration::from_millis(1000)).contains(&config.flush_tick)
            || !(1..=4).contains(&config.max_in_flight)
        {
            return Err(UploadError::InvalidConfig);
        }
        config.path(partition.as_ref(), 1)?;
        let (sender, requests) = mpsc::channel(QUEUE_FRAMES);
        let byte_budget = Arc::new(Semaphore::new(MAX_SEGMENT_BYTES));
        let admission = Arc::new(Mutex::new(AdmissionState::default()));
        let config = Arc::new(config);
        let worker_env = Arc::clone(&env);
        let handle = UploadHandle {
            sender,
            byte_budget: Arc::clone(&byte_budget),
            state: Arc::clone(&admission),
            config: Arc::clone(&config),
            partition: partition.clone(),
            resumed: None,
            worker_env,
        };
        let uploader = Self {
            env,
            config,
            partition,
            requests,
            byte_budget,
            admission,
            tasks: UploadTasks::default(),
            landed: BTreeMap::new(),
            last_allocated: 0,
            last_published: 0,
            progress: watch::Sender::new(LandedPrefix::default()),
            batch: None,
            deferred: None,
            closed: false,
        };
        Ok((handle, uploader))
    }

    /// Watches the latest contiguous prefix. The worker updates it before releasing
    /// frame receipts and closes the watch after stopping. Slow receivers may skip updates.
    #[must_use]
    pub fn subscribe_landed(&self) -> watch::Receiver<LandedPrefix> {
        self.progress.subscribe()
    }

    /// Drives flushes, retrying transient store failures with the original segment bytes.
    ///
    /// Dropping every producer closes the queue and flushes its remaining work. Cancelling
    /// this future drops all outstanding receipts and aborts its upload tasks. A store
    /// operation already underway may still land a segment without a receipt.
    pub async fn run(self) -> Result<(), UploadError> {
        self.run_until(std::future::pending()).await
    }

    /// Drives uploads until `stop` completes, then cancels and joins outstanding upload tasks.
    /// Publishes completed uploads and canceled creates confirmed by bounded durable readback
    /// in contiguous order before closing the landed watch.
    pub async fn run_until(mut self, stop: impl Future<Output = ()>) -> Result<(), UploadError> {
        let result = tokio::select! {
            biased;
            () = stop => Ok(()),
            result = self.run_loop() => result,
        };
        self.close_queue();
        result.and(self.finish_uploads().await)
    }

    async fn finish_uploads(&mut self) -> Result<(), UploadError> {
        self.tasks.abort_all();
        while let Some(completion) = self.tasks.join_next().await {
            if let Ok(upload) = completion {
                self.publish(upload);
            }
        }
        let env = Arc::clone(&self.env);
        let mut timeout = std::pin::pin!(env.clock().sleep(SHUTDOWN_RECONCILE_BUDGET));
        loop {
            let upload = tokio::select! {
                biased;
                () = &mut timeout => None,
                result = self.tasks.reconcile(&*env, self.last_published) => result?,
            };
            let Some(upload) = upload else {
                return Ok(());
            };
            self.publish(upload);
        }
    }

    fn close_queue(&mut self) {
        self.admission
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .stopped = true;
        self.requests.close();
        self.byte_budget.close();
    }

    async fn run_loop(&mut self) -> Result<(), UploadError> {
        loop {
            if self.prepare()? {
                continue;
            }
            if self.closed && self.tasks.is_empty() {
                return Ok(());
            }
            let has_slot = self.tasks.len() + self.landed.len() < self.config.max_in_flight;
            let deadline = self.batch.as_ref().map(|batch| batch.deadline);
            tokio::select! {
                biased;
                Some(result) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                    self.publish(result?);
                }
                () = flush_deadline(self.env.clock(), deadline), if deadline.is_some() => {}
                request = self.requests.recv(), if has_slot && !self.closed => {
                    match request {
                        Some(request) => self.add(request)?,
                        None => self.closed = true,
                    }
                }
            }
        }
    }

    fn prepare(&mut self) -> Result<bool, UploadError> {
        if self.tasks.len() + self.landed.len() >= self.config.max_in_flight {
            return Ok(false);
        }
        if let Some(batch) = &self.batch
            && (self.closed || self.deferred.is_some() || batch.flush_due(self.env.clock().now()))
        {
            self.flush()?;
            return Ok(true);
        }
        if let Some(request) = self.deferred.take() {
            self.add(request)?;
        }
        Ok(false)
    }

    fn add(&mut self, request: Request) -> Result<(), UploadError> {
        if self.batch.is_none() {
            let sequence = self
                .last_allocated
                .checked_add(1)
                .ok_or(UploadError::SequenceExhausted)?;
            let header = SegmentHeader {
                sequence,
                node_epoch: self.config.node_epoch,
                created_at_ms: self.env.clock().wall().0 / 1000,
            };
            let tick_ns = u64::try_from(self.config.flush_tick.as_nanos()).unwrap_or(u64::MAX);
            let deadline = MonoTime(self.env.clock().now().0.saturating_add(tick_ns));
            self.batch = Some(Batch {
                header,
                deadline,
                builder: SegmentBuilder::new(header)?,
                receipts: Vec::new(),
            });
        }
        if let Some(batch) = &mut self.batch {
            self.deferred = batch.add(request)?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), UploadError> {
        let Some(batch) = self.batch.take() else {
            return Ok(());
        };
        let path = self
            .config
            .path(self.partition.as_ref(), batch.header.sequence)?;
        self.last_allocated = batch.header.sequence;
        let segment = Arc::new(UploadedSegment {
            header: batch.header,
            retention_class: self.config.retention_class,
            path,
            runs: batch.builder.index().to_vec(),
        });
        let bytes = batch.builder.finish();
        self.tasks.start(
            Arc::clone(&self.env),
            Landed {
                segment,
                receipts: batch.receipts,
            },
            bytes,
        );
        Ok(())
    }

    fn publish(&mut self, upload: Landed) {
        self.landed.insert(upload.segment.header.sequence, upload);
        while let Some(sequence) = self.last_published.checked_add(1) {
            let Some(ready) = self.landed.remove(&sequence) else {
                break;
            };
            self.last_published = sequence;
            self.progress.send_modify(|prefix| {
                prefix.sequence = sequence;
                for run in &ready.segment.runs {
                    prefix.upload_epoch = prefix.upload_epoch.max(run.upload_epoch);
                }
            });
            for receipt in ready.receipts {
                let _ = receipt.send(Arc::clone(&ready.segment));
            }
        }
    }
}

impl<E: Env> Drop for SegmentUploader<E> {
    fn drop(&mut self) {
        self.close_queue();
    }
}

async fn flush_deadline(clock: &impl Clock, deadline: Option<MonoTime>) {
    if let Some(deadline) = deadline {
        clock.sleep_until(deadline).await;
    }
}
