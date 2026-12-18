//! Bounded producer queue and its admission state.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use strata_substrate::Epoch;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot};

use super::{UploadError, UploadedSegment};
use crate::archive::{ArchiveError, run::checked_frame_header};
use crate::repl::{MAX_LOG_RECORD_BYTES, STLE_HEADER_LEN, STLE_TRAILER_LEN, StleHeader};

/// Observes uploader admission without keeping a producer alive.
#[derive(Clone)]
pub struct UploadAdmission {
    stopped: Arc<Mutex<bool>>,
    sender: mpsc::WeakSender<Request>,
}

impl UploadAdmission {
    /// Returns whether the queue admits work and at least one producer remains.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.stopped
            .lock()
            .is_ok_and(|stopped| !*stopped && self.sender.strong_count() != 0)
    }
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
    pub(super) sender: mpsc::Sender<Request>,
    pub(super) byte_budget: Arc<Semaphore>,
    pub(super) stopped: Arc<Mutex<bool>>,
    pub(super) partition_id: Option<u64>,
}

impl UploadHandle {
    /// Returns an observer of this uploader's queue lifecycle.
    #[must_use]
    pub fn admission(&self) -> UploadAdmission {
        UploadAdmission {
            stopped: Arc::clone(&self.stopped),
            sender: self.sender.downgrade(),
        }
    }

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

pub(super) type ReceiptSender = oneshot::Sender<Arc<UploadedSegment>>;

pub(super) struct Request {
    pub(super) frame: Bytes,
    pub(super) upload_epoch: Epoch,
    pub(super) header: StleHeader,
    pub(super) done: ReceiptSender,
    _budget: OwnedSemaphorePermit,
}
