use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{Clock, Env, Epoch, MonoTime, ObjectPath, StoreError};
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot};
use tokio::task::{JoinError, JoinSet};

use super::run::checked_frame_header;
use super::upload_store::create_segment;
use super::{
    ArchiveError, ArchivePartition, MAX_SEGMENT_BYTES, RunIndex, SegmentBuilder, SegmentHeader,
    segment_path_in,
};
use crate::coord::RetentionClass;
use crate::repl::{MAX_LOG_RECORD_BYTES, STLE_HEADER_LEN, STLE_TRAILER_LEN, StleHeader};

const QUEUE_FRAMES: usize = 32;
const MAX_BATCH_FRAMES: usize = 4096;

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
    #[error("archive sequence exhausted for this node incarnation")]
    SequenceExhausted,
    #[error("monotonic clock cannot represent the next archive upload retry deadline")]
    RetryDeadlineExhausted,
    #[error("archive slot {0} is occupied by a fence or different bytes")]
    SlotOccupied(ObjectPath),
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

/// A queued frame's receipt. Dropping the receipt leaves the upload queued.
#[derive(Debug)]
pub struct UploadReceipt(oneshot::Receiver<Arc<UploadedSegment>>);

impl UploadReceipt {
    /// Waits until the frame's segment is in the contiguous landed sequence prefix.
    pub async fn wait(self) -> Result<Arc<UploadedSegment>, UploadError> {
        self.0.await.map_err(|_| UploadError::Stopped)
    }
}

/// Cloneable producer for one uploader. The same producer can serve many partitions.
#[derive(Clone)]
pub struct UploadHandle {
    sender: mpsc::Sender<Request>,
    byte_budget: Arc<Semaphore>,
    stopped: Arc<Mutex<bool>>,
    partition_id: Option<u64>,
}

impl UploadHandle {
    /// Validates an STLE frame and queues it for the next flush.
    ///
    /// When the bounded queue is full, callers may retry with the same frame.
    pub fn try_queue(
        &self,
        upload_epoch: Epoch,
        frame: Bytes,
    ) -> Result<UploadReceipt, UploadError> {
        let bytes = frame_size(&frame)?;
        let slot = self.sender.try_reserve().map_err(|err| match err {
            mpsc::error::TrySendError::Full(()) => UploadError::QueueFull,
            mpsc::error::TrySendError::Closed(()) => UploadError::Stopped,
        })?;
        let budget = Arc::clone(&self.byte_budget)
            .try_acquire_many_owned(bytes)
            .map_err(|err| match err {
                TryAcquireError::Closed => UploadError::Stopped,
                TryAcquireError::NoPermits => UploadError::QueueFull,
            })?;
        self.submit(upload_epoch, frame, slot, budget)
    }

    /// Queues an STLE frame, waiting for both a queue slot and byte capacity.
    /// Cancelling the wait releases reserved capacity without submitting the frame.
    pub async fn queue(
        &self,
        upload_epoch: Epoch,
        frame: Bytes,
    ) -> Result<UploadReceipt, UploadError> {
        let bytes = frame_size(&frame)?;
        let slot = self
            .sender
            .reserve()
            .await
            .map_err(|_| UploadError::Stopped)?;
        let budget = Arc::clone(&self.byte_budget)
            .acquire_many_owned(bytes)
            .await
            .map_err(|_| UploadError::Stopped)?;
        self.submit(upload_epoch, frame, slot, budget)
    }

    fn submit(
        &self,
        upload_epoch: Epoch,
        frame: Bytes,
        slot: mpsc::Permit<'_, Request>,
        budget: OwnedSemaphorePermit,
    ) -> Result<UploadReceipt, UploadError> {
        let header = checked_frame_header(&frame, upload_epoch)?;
        if let Some(partition_id) = self.partition_id
            && header.partition_id != partition_id
        {
            return Err(ArchiveError::Format("frame belongs to another archive partition").into());
        }
        // A frame slice can retain an entire segment. Release it before publishing the copy.
        let queued_frame = Bytes::copy_from_slice(&frame);
        drop(frame);
        let (done, receipt) = oneshot::channel();
        // Reserved permits can send after the receiver closes. Serialize publication with shutdown.
        let stopped = self.stopped.lock().map_err(|_| UploadError::Stopped)?;
        if *stopped {
            return Err(UploadError::Stopped);
        }
        slot.send(Request {
            frame: queued_frame,
            upload_epoch,
            header,
            done,
            _budget: budget,
        });
        Ok(UploadReceipt(receipt))
    }
}

fn frame_size(frame: &Bytes) -> Result<u32, ArchiveError> {
    if frame.len() > MAX_LOG_RECORD_BYTES + STLE_HEADER_LEN + STLE_TRAILER_LEN {
        return Err(ArchiveError::Format("oversized STLE frame"));
    }
    u32::try_from(frame.len()).map_err(|_| ArchiveError::Format("oversized STLE frame"))
}

type ReceiptSender = oneshot::Sender<Arc<UploadedSegment>>;

struct Request {
    frame: Bytes,
    upload_epoch: Epoch,
    header: StleHeader,
    done: ReceiptSender,
    _budget: OwnedSemaphorePermit,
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

struct Landed {
    segment: Arc<UploadedSegment>,
    receipts: Vec<ReceiptSender>,
}

/// Single worker for one generation, node incarnation, and retention class.
///
/// Create one worker for each active retention class. A worker starts at sequence 1 and
/// each process restart must use a new node epoch.
pub struct SegmentUploader<E: Env> {
    env: Arc<E>,
    config: UploaderConfig,
    partition: Option<ArchivePartition>,
    requests: mpsc::Receiver<Request>,
    byte_budget: Arc<Semaphore>,
    stopped: Arc<Mutex<bool>>,
    running: JoinSet<Result<Landed, UploadError>>,
    landed: BTreeMap<u64, Landed>,
    last_allocated: u64,
    last_published: u64,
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
        let stopped = Arc::new(Mutex::new(false));
        let handle = UploadHandle {
            sender,
            byte_budget: Arc::clone(&byte_budget),
            stopped: Arc::clone(&stopped),
            partition_id: partition.as_ref().map(ArchivePartition::frame_id),
        };
        let uploader = Self {
            env,
            config,
            partition,
            requests,
            byte_budget,
            stopped,
            running: JoinSet::new(),
            landed: BTreeMap::new(),
            last_allocated: 0,
            last_published: 0,
            batch: None,
            deferred: None,
            closed: false,
        };
        Ok((handle, uploader))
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
    /// A store operation already underway may still land a segment without a receipt.
    pub async fn run_until(mut self, stop: impl Future<Output = ()>) -> Result<(), UploadError> {
        let result = tokio::select! {
            biased;
            () = stop => Ok(()),
            result = self.run_loop() => result,
        };
        self.close_queue();
        self.running.shutdown().await;
        result
    }

    fn close_queue(&mut self) {
        *self.stopped.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.requests.close();
        self.byte_budget.close();
    }

    async fn run_loop(&mut self) -> Result<(), UploadError> {
        loop {
            if self.prepare()? {
                continue;
            }
            if self.closed && self.running.is_empty() {
                return Ok(());
            }
            let has_slot = self.running.len() + self.landed.len() < self.config.max_in_flight;
            let deadline = self.batch.as_ref().map(|batch| batch.deadline);
            tokio::select! {
                biased;
                Some(result) = self.running.join_next(), if !self.running.is_empty() => {
                    self.publish(result??);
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
        if self.running.len() + self.landed.len() >= self.config.max_in_flight {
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
        let env = Arc::clone(&self.env);
        self.running.spawn(async move {
            create_segment(&*env, &segment.path, &bytes).await?;
            Ok(Landed {
                segment,
                receipts: batch.receipts,
            })
        });
        Ok(())
    }

    fn publish(&mut self, upload: Landed) {
        self.landed.insert(upload.segment.header.sequence, upload);
        while let Some(sequence) = self.last_published.checked_add(1) {
            let Some(ready) = self.landed.remove(&sequence) else {
                break;
            };
            self.last_published = sequence;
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
