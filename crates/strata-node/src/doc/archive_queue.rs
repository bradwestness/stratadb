//! One partition's journal cursor and durable receipts on a shared segment uploader.

use std::num::NonZeroUsize;
use std::sync::Arc;

use strata_substrate::{Env, Epoch, LogDevice, LogPoint, LogPosition};
use thiserror::Error;
use tokio::sync::{mpsc, watch};

use super::{ArchiveJournal, ArchiveJournalFrame, ArchivePrefix, DocError};
use crate::archive::{
    ArchivePartition, JournalUploadHandle, UploadAdmission, UploadError, UploadHandle,
    UploadReceipt, UploadedSegment,
};
use crate::coord::PartitionHead;
use crate::repl::ReplicaState;

mod resumed;
use resumed::ResumedVerification;
pub(crate) use resumed::{ResumeRequest, ResumedCoverage};

/// Errors while preparing, queueing, or confirming a journal prefix.
#[derive(Debug, Error)]
pub enum JournalUploadError {
    #[error(transparent)]
    Journal(#[from] DocError),
    #[error(transparent)]
    Upload(#[from] UploadError),
    #[error("journal range belongs to a different archive stream")]
    StreamMismatch,
    #[error("journal uploader uses a different primary store")]
    StoreMismatch,
    #[error("resumed journal uploader uses a different log device")]
    LogDeviceMismatch,
    #[error("this uploader already has a journal cursor for the partition")]
    CursorAlreadyOpened,
    #[error("owner history is missing for staged upload epoch {0:?}")]
    StagedHistoryUnavailable(Epoch),
    #[error(
        "staged archive prefix through {0:?} must be published before appending applied frames"
    )]
    StagedPublicationPending(LogPoint),
    #[error("expected a staged journal range")]
    MissingStagedTarget,
    #[error("staged target {0:?} falls in the preceding archive prefix")]
    BeforeStream(LogPoint),
    #[error("journal cursor {0:?} lacks verified archive coverage")]
    UnverifiedStart(LogPoint),
    #[error("resumed archive frame at {0:?} disagrees with the local staged journal prefix")]
    ResumedFrameMismatch(LogPosition),
    #[error("staged journal upload stopped before reaching {0:?}")]
    TargetNotQueued(LogPoint),
}

struct PendingJournalReceipt {
    upload_epoch: Epoch,
    after: LogPoint,
    point: LogPoint,
    receipt: UploadReceipt,
}

// A successor can replace an unpublished suffix at lower positions. Order receipts
// by upload epoch first so predecessor receipts cannot satisfy successor waiters.
type LandedPoint = (Epoch, LogPosition);

/// Receipt for a frame in the durable segment sequence prefix.
pub struct JournalReceipt {
    /// The owner epoch used to upload this frame, including retransmitted journal entries.
    pub upload_epoch: Epoch,
    pub after: LogPoint,
    pub point: LogPoint,
    pub segment: Arc<UploadedSegment>,
}

/// Drains frame receipts in submission order. Drive this independently of the producer.
pub struct JournalReceiptCollector {
    pending: mpsc::Receiver<PendingJournalReceipt>,
    waiting: Option<PendingJournalReceipt>,
    landed: Option<watch::Sender<Option<LandedPoint>>>,
}

impl JournalReceiptCollector {
    /// Stops accepting new receipts while leaving submitted receipts available to drain.
    pub fn close(&mut self) {
        self.pending.close();
    }

    /// Waits for the next journal frame's segment to land in the contiguous prefix.
    /// Cancelling the wait retains the outstanding frame for the next call.
    pub async fn next(&mut self) -> Result<Option<JournalReceipt>, UploadError> {
        let Some(landed) = &self.landed else {
            return Ok(None);
        };
        if self.waiting.is_none() {
            self.waiting = self.pending.recv().await;
        }
        let Some(waiting) = &mut self.waiting else {
            self.landed = None;
            return Ok(None);
        };
        let result = waiting.receipt.wait_ref().await;
        let (upload_epoch, after, point) = (waiting.upload_epoch, waiting.after, waiting.point);
        self.waiting = None;
        let segment = match result {
            Ok(segment) => segment,
            Err(err) => {
                self.pending.close();
                self.landed = None;
                return Err(err);
            }
        };
        landed.send_replace(Some((upload_epoch, point.position)));
        Ok(Some(JournalReceipt {
            upload_epoch,
            after,
            point,
            segment,
        }))
    }
}

/// Holds a request's exact target after its frames have been queued.
/// It confirms physical durability, which precedes the owner's A5 head update.
pub struct StagedJournalUpload {
    target: LogPoint,
    landed: watch::Receiver<Option<LandedPoint>>,
}

impl StagedJournalUpload {
    /// Waits for the target to enter the contiguous landed journal prefix.
    /// Dropping the waiter leaves all submitted work and receipts intact.
    pub async fn wait(mut self) -> Result<(), UploadError> {
        loop {
            if self
                .landed
                .borrow_and_update()
                .is_some_and(|point| point >= (self.target.epoch, self.target.position))
            {
                return Ok(());
            }
            self.landed
                .changed()
                .await
                .map_err(|_| UploadError::Stopped)?;
        }
    }
}

#[derive(Clone, Copy)]
struct StagedCoverage {
    upload_epoch: Epoch,
    after: LogPoint,
}

impl StagedCoverage {
    fn resume(
        self,
        queued: LogPoint,
        journal: &ArchiveJournal<'_>,
    ) -> Result<(LogPoint, Option<Self>), JournalUploadError> {
        let publication = journal.staged_publication(self.upload_epoch);
        if publication.is_some_and(|position| position >= queued.position) {
            return Ok((queued, None));
        }
        if journal.upload_epoch() <= self.upload_epoch {
            return Ok((queued, Some(self)));
        }
        // The successor freezes the previous epoch's watermark. Re-emit only the
        // suffix which replay will withhold under the previous upload epoch.
        let position = publication.ok_or(JournalUploadError::StagedHistoryUnavailable(
            self.upload_epoch,
        ))?;
        let after = if position > self.after.position {
            LogPoint {
                epoch: self.upload_epoch,
                position,
            }
        } else {
            self.after
        };
        Ok((after, None))
    }
}

/// The exclusive journal cursor for one partition in a segment uploader's stream.
/// The same cursor must submit both applied and staged frames for that partition.
pub struct JournalUploadQueue {
    handle: JournalUploadHandle,
    start: LogPoint,
    queued: LogPoint,
    staged: Option<StagedCoverage>,
    resumed: ResumedVerification,
    receipts: mpsc::Sender<PendingJournalReceipt>,
    landed: watch::Receiver<Option<LandedPoint>>,
}

impl JournalUploadQueue {
    /// Starts after a verified archive point.
    /// A partition that has accepted raw uploads cannot open a journal cursor.
    /// The cursor reserves its partition for the uploader's lifetime.
    /// On a resumed stream with existing slots, the owner must verify the landed
    /// journal prefix through staged recovery before this queue can submit frames.
    pub fn new(
        handle: UploadHandle,
        partition: ArchivePartition,
        after: LogPoint,
        pending_limit: NonZeroUsize,
    ) -> Result<(Self, JournalReceiptCollector), JournalUploadError> {
        let (receipts, pending) = mpsc::channel(pending_limit.get());
        let (landed_tx, landed) = watch::channel(None);
        let handle = match handle.claim_journal(partition) {
            Ok(Some(handle)) => handle,
            Ok(None) => return Err(JournalUploadError::StreamMismatch),
            Err(UploadError::JournalPartitionClaimed(_)) => {
                return Err(JournalUploadError::CursorAlreadyOpened);
            }
            Err(err) => return Err(err.into()),
        };
        Ok((
            Self {
                handle,
                start: after,
                queued: after,
                staged: None,
                resumed: ResumedVerification::default(),
                receipts,
                landed,
            },
            JournalReceiptCollector {
                pending,
                waiting: None,
                landed: Some(landed_tx),
            },
        ))
    }

    /// Returns the current submission point. A successor may rewind unpublished staged coverage.
    #[must_use]
    pub fn queued(&self) -> LogPoint {
        self.queued
    }

    pub(crate) fn verify_bound_cut(
        &self,
        env: &impl Env,
        head: &PartitionHead,
        cut: LogPoint,
    ) -> Result<(), JournalUploadError> {
        self.verify_takeover_stream(env, head, &head.owner, head.owner_node_epoch)?;
        let landed = self
            .landed
            .borrow()
            .is_some_and(|(epoch, position)| epoch == cut.epoch && position >= cut.position);
        if self.queued.epoch == cut.epoch
            && self.queued.position >= cut.position
            && (self.handle.resumed().is_none() || self.resumed.ready_for_submission())
            && (landed || self.resumed.covers_cut(cut))
        {
            return Ok(());
        }
        Err(JournalUploadError::UnverifiedStart(cut))
    }

    /// Reports whether applied data or an epoch change needs another journal step.
    #[must_use]
    pub fn needs_applied_prefix(&self, prefix: &ArchivePrefix) -> bool {
        prefix.applied > self.queued.position
            || self
                .staged
                .is_some_and(|staged| staged.upload_epoch < prefix.epoch)
    }

    fn verify_staged_start(&self, journal: &ArchiveJournal<'_>) -> Result<(), JournalUploadError> {
        if !journal.matches_uploader(&self.handle) {
            return Err(JournalUploadError::StreamMismatch);
        }
        self.verify_takeover_target(journal.upload_epoch())
    }

    pub(crate) fn verify_takeover_target(&self, target: Epoch) -> Result<(), JournalUploadError> {
        self.require_admission()?;
        if self.start.epoch == target && self.handle.resumed().is_none() {
            return Err(JournalUploadError::UnverifiedStart(self.start));
        }
        Ok(())
    }

    /// Observes whether the shared uploader admits work.
    #[must_use]
    pub fn admission(&self) -> UploadAdmission {
        self.handle.admission()
    }

    pub(crate) fn verify_takeover_stream(
        &self,
        env: &impl Env,
        head: &PartitionHead,
        node_id: &str,
        boot: u64,
    ) -> Result<(), JournalUploadError> {
        if !self.handle.uses_primary_store(env) {
            return Err(JournalUploadError::StoreMismatch);
        }
        if self.handle.resumed().is_some() && !self.handle.uses_log_device(env) {
            return Err(JournalUploadError::LogDeviceMismatch);
        }
        if !self.handle.matches_stream(
            &head.partition_id,
            head.generation,
            head.retention_class,
            node_id,
            boot,
        ) {
            return Err(JournalUploadError::StreamMismatch);
        }
        self.require_admission()
    }

    fn require_admission(&self) -> Result<(), JournalUploadError> {
        if self.receipts.is_closed() || !self.admission().is_open() {
            return Err(UploadError::Stopped.into());
        }
        Ok(())
    }

    /// Reads and submits at most one bounded journal batch. Cancelling during backpressure
    /// preserves the cursor and receipts for frames already submitted.
    /// Returns [`JournalUploadError::UnverifiedStart`] while resumed coverage is unverified.
    pub async fn queue_batch<L: LogDevice>(
        &mut self,
        log: &L,
        replica: &ReplicaState,
        journal: &ArchiveJournal<'_>,
    ) -> Result<bool, JournalUploadError> {
        if !journal.matches_uploader(&self.handle) {
            return Err(JournalUploadError::StreamMismatch);
        }
        if self.receipts.is_closed() {
            return Err(UploadError::Stopped.into());
        }
        if self.handle.resumed().is_some() && !self.resumed.ready_for_submission() {
            return Err(JournalUploadError::UnverifiedStart(self.queued));
        }
        let (after, staged) = match self.staged {
            Some(coverage) => coverage.resume(self.queued, journal)?,
            None => (self.queued, None),
        };
        let frames = journal.read(log, replica, after).await?;
        let upload_epoch = journal.upload_epoch();
        let is_staged = journal.staged_target().is_some();
        if !is_staged && staged.is_some() && !frames.is_empty() {
            return Err(JournalUploadError::StagedPublicationPending(self.queued));
        }
        self.queued = after;
        self.staged = staged;
        let advanced = !frames.is_empty();
        for frame in frames {
            let (after, point) = (frame.after, frame.point);
            self.submit_frame(upload_epoch, frame).await?;
            if is_staged {
                self.staged.get_or_insert(StagedCoverage {
                    upload_epoch,
                    after,
                });
            }
            self.queued = point;
        }
        Ok(advanced)
    }

    async fn submit_frame(
        &self,
        upload_epoch: Epoch,
        frame: ArchiveJournalFrame,
    ) -> Result<(), UploadError> {
        let slot = tokio::select! {
            biased;
            () = self.handle.closed() => return Err(UploadError::Stopped),
            result = self.receipts.reserve() => result.map_err(|_| UploadError::Stopped)?,
        };
        let receipt = tokio::select! {
            biased;
            () = self.receipts.closed() => return Err(UploadError::Stopped),
            result = self.handle.queue(upload_epoch, frame.bytes) => result?,
        };
        slot.send(PendingJournalReceipt {
            upload_epoch,
            after: frame.after,
            point: frame.point,
            receipt,
        });
        // A reserved slot can send after the receiver closes.
        if self.receipts.is_closed() {
            return Err(UploadError::Stopped);
        }
        Ok(())
    }

    /// Submits the staged range and returns a waiter for its durable receipt. A retry after
    /// cancellation resumes from the queue cursor and reuses already submitted frames.
    pub async fn queue_staged<L: LogDevice>(
        &mut self,
        log: &L,
        replica: &ReplicaState,
        journal: &ArchiveJournal<'_>,
    ) -> Result<StagedJournalUpload, JournalUploadError> {
        let target = journal
            .staged_target()
            .ok_or(JournalUploadError::MissingStagedTarget)?;
        if target.position <= self.start.position && !self.resumed.initialized() {
            return Err(JournalUploadError::BeforeStream(target));
        }
        // Check the current journal even if the target was previously queued.
        while self.queue_batch(log, replica, journal).await? && self.queued != target {}
        if self.queued.position < target.position {
            return Err(JournalUploadError::TargetNotQueued(target));
        }
        Ok(StagedJournalUpload {
            target,
            landed: self.landed.clone(),
        })
    }
}
