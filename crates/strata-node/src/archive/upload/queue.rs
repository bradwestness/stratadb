//! Bounded producer queue and its admission state.

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use strata_substrate::{Env, Epoch};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot};

use super::{ResumedUpload, UploadError, UploadedSegment, UploaderConfig};
use crate::archive::{ArchiveError, ArchivePartition, run::checked_frame_header};
use crate::coord::RetentionClass;
use crate::repl::{MAX_LOG_RECORD_BYTES, STLE_HEADER_LEN, STLE_TRAILER_LEN, StleHeader};

enum SubmissionMode {
    Raw,
    Journal,
}

#[derive(Default)]
pub(super) struct AdmissionState {
    pub(super) stopped: bool,
    partitions: BTreeMap<ArchivePartition, SubmissionMode>,
}

impl AdmissionState {
    fn admit_raw(&mut self, partition: ArchivePartition) -> Result<(), UploadError> {
        match self
            .partitions
            .entry(partition.clone())
            .or_insert(SubmissionMode::Raw)
        {
            SubmissionMode::Journal => Err(UploadError::JournalPartitionClaimed(partition)),
            SubmissionMode::Raw => Ok(()),
        }
    }

    fn claim_journal(&mut self, partition: &ArchivePartition) -> Result<(), UploadError> {
        match self.partitions.entry(partition.clone()) {
            Entry::Occupied(entry) => match entry.get() {
                SubmissionMode::Journal => {
                    Err(UploadError::JournalPartitionClaimed(partition.clone()))
                }
                SubmissionMode::Raw => Err(UploadError::RawPartitionAlreadyUsed(partition.clone())),
            },
            Entry::Vacant(entry) => {
                entry.insert(SubmissionMode::Journal);
                Ok(())
            }
        }
    }
}

/// Observes uploader admission without keeping a producer alive.
#[derive(Clone)]
pub struct UploadAdmission {
    state: Arc<Mutex<AdmissionState>>,
    sender: mpsc::WeakSender<Request>,
}

impl UploadAdmission {
    /// Returns whether the queue admits work and at least one producer remains.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.state
            .lock()
            .is_ok_and(|state| !state.stopped && self.sender.strong_count() != 0)
    }
}

/// A queued frame's receipt. Dropping the receipt leaves the upload queued.
#[derive(Debug)]
pub struct UploadReceipt(oneshot::Receiver<Arc<UploadedSegment>>);

impl UploadReceipt {
    /// Waits until the frame's segment is in the contiguous landed sequence prefix.
    pub async fn wait(mut self) -> Result<Arc<UploadedSegment>, UploadError> {
        self.wait_ref().await
    }

    pub(crate) async fn wait_ref(&mut self) -> Result<Arc<UploadedSegment>, UploadError> {
        (&mut self.0).await.map_err(|_| UploadError::Stopped)
    }
}

/// Cloneable producer for one uploader. The same producer can serve many partitions.
#[derive(Clone)]
pub struct UploadHandle {
    pub(super) sender: mpsc::Sender<Request>,
    pub(super) byte_budget: Arc<Semaphore>,
    pub(super) state: Arc<Mutex<AdmissionState>>,
    pub(super) config: Arc<UploaderConfig>,
    pub(super) partition: Option<ArchivePartition>,
    pub(super) resumed: Option<Arc<ResumedUpload>>,
    pub(super) worker_env: Arc<dyn Any + Send + Sync>,
}

impl UploadHandle {
    fn includes_partition(&self, partition: &ArchivePartition) -> bool {
        self.partition.as_ref().map_or_else(
            || matches!(partition, ArchivePartition::Canonical(_)),
            |scope| scope == partition,
        )
    }

    pub(crate) fn claim_journal(
        self,
        partition: ArchivePartition,
    ) -> Result<Option<JournalUploadHandle>, UploadError> {
        if !self.includes_partition(&partition) {
            return Ok(None);
        }
        {
            let mut state = self.state.lock().map_err(|_| UploadError::Stopped)?;
            if state.stopped {
                return Err(UploadError::Stopped);
            }
            // Requests can outlive their producers. Keep the mode for the uploader's lifetime.
            state.claim_journal(&partition)?;
        }
        Ok(Some(JournalUploadHandle {
            handle: self,
            partition,
        }))
    }

    /// Returns an observer of this uploader's queue lifecycle.
    #[must_use]
    pub fn admission(&self) -> UploadAdmission {
        UploadAdmission {
            state: Arc::clone(&self.state),
            sender: self.sender.downgrade(),
        }
    }

    /// Validates an STLE frame and queues it for the next flush.
    ///
    /// The first successfully queued raw frame reserves its partition for raw uploads.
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
        self.submit(upload_epoch, frame, slot, budget, None)
    }

    /// Queues a raw STLE frame, waiting for both a queue slot and byte capacity.
    /// The first successfully queued raw frame reserves its partition for raw uploads.
    /// Cancelling the wait releases reserved capacity without submitting the frame.
    pub async fn queue(
        &self,
        upload_epoch: Epoch,
        frame: Bytes,
    ) -> Result<UploadReceipt, UploadError> {
        self.queue_frame(upload_epoch, frame, None).await
    }

    async fn queue_frame(
        &self,
        upload_epoch: Epoch,
        frame: Bytes,
        journal: Option<&ArchivePartition>,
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
        self.submit(upload_epoch, frame, slot, budget, journal)
    }

    fn submit(
        &self,
        upload_epoch: Epoch,
        frame: Bytes,
        slot: mpsc::Permit<'_, Request>,
        budget: OwnedSemaphorePermit,
        journal: Option<&ArchivePartition>,
    ) -> Result<UploadReceipt, UploadError> {
        let header = checked_frame_header(&frame, upload_epoch)?;
        if let Some(partition) = journal.or(self.partition.as_ref())
            && header.partition_id != partition.frame_id()
        {
            return Err(ArchiveError::Format("frame belongs to another archive partition").into());
        }
        // A frame slice can retain an entire segment. Release it before publishing the copy.
        let queued_frame = Bytes::copy_from_slice(&frame);
        drop(frame);
        let (done, receipt) = oneshot::channel();
        // Serialize publication with shutdown and journal claims, even for reserved permits.
        let mut state = self.state.lock().map_err(|_| UploadError::Stopped)?;
        if state.stopped {
            return Err(UploadError::Stopped);
        }
        if journal.is_none() {
            let partition = self
                .partition
                .clone()
                .unwrap_or(ArchivePartition::Canonical(header.partition_id));
            state.admit_raw(partition)?;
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

/// The sole producer authorized by a partition's journal claim.
pub(crate) struct JournalUploadHandle {
    pub(super) handle: UploadHandle,
    partition: ArchivePartition,
}

impl JournalUploadHandle {
    pub(crate) fn uses_primary_store<E: Env>(&self, env: &E) -> bool {
        self.handle
            .worker_env
            .downcast_ref::<E>()
            .is_some_and(|worker| std::ptr::eq(worker.primary_store(), env.primary_store()))
    }

    pub(crate) fn uses_log_device<E: Env>(&self, env: &E) -> bool {
        self.handle
            .worker_env
            .downcast_ref::<E>()
            .and_then(Env::log_device)
            .zip(env.log_device())
            .is_some_and(|(worker, local)| std::ptr::eq(worker, local))
    }

    pub(crate) fn matches_stream(
        &self,
        partition: &str,
        generation: u64,
        retention_class: RetentionClass,
        node_id: &str,
        boot: u64,
    ) -> bool {
        let config = self.config();
        config.generation == generation
            && config.retention_class == retention_class
            && config.node_id == node_id
            && config.node_epoch == boot
            && ArchivePartition::parse(partition).as_ref() == Some(self.partition())
    }

    pub(crate) fn config(&self) -> &UploaderConfig {
        &self.handle.config
    }

    pub(crate) fn partition(&self) -> &ArchivePartition {
        &self.partition
    }

    pub(crate) fn admission(&self) -> UploadAdmission {
        self.handle.admission()
    }

    pub(crate) fn resumed(&self) -> Option<&ResumedUpload> {
        self.handle.resumed.as_deref()
    }

    pub(crate) async fn closed(&self) {
        self.handle.sender.closed().await;
    }

    pub(crate) async fn queue(
        &self,
        upload_epoch: Epoch,
        frame: Bytes,
    ) -> Result<UploadReceipt, UploadError> {
        self.handle
            .queue_frame(upload_epoch, frame, Some(&self.partition))
            .await
    }
}

fn frame_size(frame: &Bytes) -> Result<u32, ArchiveError> {
    if frame.len() > MAX_LOG_RECORD_BYTES + STLE_HEADER_LEN + STLE_TRAILER_LEN {
        return Err(ArchiveError::Format("oversized STLE frame"));
    }
    u32::try_from(frame.len()).map_err(|_| ArchiveError::Format("oversized STLE frame"))
}

pub(super) type ReceiptSender = oneshot::Sender<Arc<UploadedSegment>>;

pub(super) struct Request {
    pub(super) frame: Bytes,
    pub(super) upload_epoch: Epoch,
    pub(super) header: StleHeader,
    pub(super) done: ReceiptSender,
    _budget: OwnedSemaphorePermit,
}
