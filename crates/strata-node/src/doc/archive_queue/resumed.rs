//! Rebuilds staged journal receipts from a quiesced uploader's physical prefix.

use std::sync::Arc;

use strata_substrate::{Env, Epoch, LogDevice, LogPoint, LogPosition, ObjectStore};
use tokio::task::JoinSet;

use super::{JournalUploadError, JournalUploadQueue, StagedCoverage};
use crate::archive::{ResumedStream, ResumedUpload, SegmentRun, UploadError};
use crate::coord::{OwnerHistoryEntry, PartitionHead, load_owner_history_entry};
use crate::doc::{ArchiveJournal, ArchiveJournalFrame, DocError};
use crate::repl::{
    ReplError, ReplicaState, STLE_FLAG_STAGED_A5, StleFrame, StleHeader, StleKind, decode_stle,
};

pub(crate) struct ResumeRequest {
    head: PartitionHead,
    key: ScanKey,
    start: LogPoint,
    partition: u64,
}

pub(crate) type ResumedCoverage = Result<VerifiedPrefix, JournalUploadError>;

#[derive(Clone)]
struct ScanKey {
    target: LogPoint,
    barrier: LogPosition,
    replica: Arc<ReplicaState>,
}

impl ScanKey {
    fn same_epoch(&self, other: &Self) -> bool {
        self.target.epoch == other.target.epoch
            && self.barrier == other.barrier
            && Arc::ptr_eq(&self.replica, &other.replica)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct VerifiedPrefix {
    through: LogPoint,
    staged_after: Option<LogPoint>,
    has_later_frames: bool,
}

#[derive(Default)]
pub(super) struct ResumedVerification {
    pending: Option<ScanKey>,
    tasks: JoinSet<ResumedCoverage>,
    verified: Option<(ScanKey, VerifiedPrefix)>,
}

impl ResumedVerification {
    pub(super) fn initialized(&self) -> bool {
        self.verified.is_some()
    }

    pub(super) fn ready_for_submission(&self) -> bool {
        // A scan can prove its staged target while leaving later landed frames unchecked.
        self.verified
            .as_ref()
            .is_some_and(|(_, prefix)| !prefix.has_later_frames)
    }

    pub(super) fn covers_cut(&self, cut: LogPoint) -> bool {
        self.verified.as_ref().is_some_and(|(key, prefix)| {
            key.target.epoch == cut.epoch
                && prefix.through.epoch == cut.epoch
                && prefix.through.position >= cut.position
        })
    }

    fn cached(&self, key: &ScanKey) -> Option<VerifiedPrefix> {
        let (old, prefix) = self.verified.as_ref()?;
        (old.same_epoch(key)
            && (old.target == key.target
                || old.target.position < key.target.position && !prefix.has_later_frames))
            .then_some(*prefix)
    }

    async fn wait(
        &mut self,
        upload: &ResumedUpload,
        key: &ScanKey,
        request: impl FnOnce() -> ResumeRequest + Send,
    ) -> ResumedCoverage {
        if !self
            .pending
            .as_ref()
            .is_some_and(|old| old.same_epoch(key) && old.target == key.target)
        {
            // Dropping the old JoinSet aborts a scan for a superseded target.
            self.tasks = JoinSet::new();
            upload.start(&mut self.tasks, request());
            self.pending = Some(key.clone());
        }
        // join_next retains the task when the owner's deadline cancels this wait.
        let result = self.tasks.join_next().await;
        self.pending = None;
        result
            .ok_or(UploadError::Stopped)?
            .map_err(UploadError::Task)?
    }
}

impl JournalUploadQueue {
    pub(crate) async fn verify_resumed_staged(
        &mut self,
        log: &impl LogDevice,
        replica: &Arc<ReplicaState>,
        head: &PartitionHead,
        barrier: LogPosition,
        journal: &ArchiveJournal<'_>,
    ) -> Result<bool, JournalUploadError> {
        self.verify_staged_start(journal)?;
        let target = journal
            .staged_target()
            .ok_or(JournalUploadError::MissingStagedTarget)?;
        let Some(upload) = self.handle.resumed() else {
            return Ok(false);
        };
        if target.position <= self.start.position
            && target.epoch <= self.start.epoch
            && target != self.start
        {
            return Ok(false);
        }

        let key = ScanKey {
            target,
            barrier,
            replica: Arc::clone(replica),
        };
        if let Some(prefix) = self.resumed.cached(&key) {
            // Check the promise, exact target and barrier against the current journal.
            journal.read(log, replica, target).await?;
            return Ok(prefix.through == target);
        }
        let prefix = self
            .resumed
            .wait(upload, &key, || ResumeRequest {
                head: head.clone(),
                key: key.clone(),
                start: self.start,
                partition: self.handle.partition().frame_id(),
            })
            .await?;
        self.adopt_resumed_prefix(key, prefix);
        Ok(prefix.through == target)
    }

    fn adopt_resumed_prefix(&mut self, key: ScanKey, prefix: VerifiedPrefix) {
        if !self.resumed.initialized() || prefix.through.position > self.queued.position {
            self.queued = prefix.through;
            self.staged = prefix.staged_after.map(|after| StagedCoverage {
                upload_epoch: key.target.epoch,
                after,
            });
        }
        self.resumed.verified = Some((key, prefix));
    }
}

impl ResumeRequest {
    pub(crate) async fn scan(self, env: &impl Env, stream: &ResumedStream) -> ResumedCoverage {
        let log = env
            .log_device()
            .ok_or(DocError::Repl(ReplError::MissingLogDevice))?;
        let target = self.key.target;
        let replica = &self.key.replica;
        let journal = ArchiveJournal::staged(&self.head, self.key.barrier, target)?;
        journal.read(log, replica, target).await?;
        let mut scan = PrefixScan::new(self.start);
        let mut predecessor = None;
        for sequence in 1..=stream.last_sequence {
            let slot = stream.segment(env.primary_store(), sequence).await?;
            for run in slot
                .runs()
                .iter()
                .filter(|run| run.index().partition_id == self.partition)
            {
                let epoch = run.index().upload_epoch;
                scan.anchor(replica, run.index().first_pos).await?;
                let bounds = self
                    .bounds(env.primary_store(), epoch, &mut predecessor)
                    .await
                    .map_err(DocError::from)?;
                scan.verify_run(log, replica, &journal, run, bounds).await?;
            }
            tokio::task::yield_now().await;
        }
        scan.finish(self.start, target, journal.staged_publication(target.epoch))
    }

    async fn bounds(
        &self,
        store: &impl ObjectStore,
        epoch: Epoch,
        predecessor: &mut Option<(Epoch, Option<OwnerHistoryEntry>)>,
    ) -> Result<RunBounds, ReplError> {
        if epoch == self.key.target.epoch {
            return Ok(RunBounds::Current);
        }
        if epoch > self.key.target.epoch {
            return Ok(RunBounds::Hidden);
        }
        if predecessor
            .as_ref()
            .is_none_or(|(previous, _)| *previous != epoch)
        {
            *predecessor = Some((
                epoch,
                load_owner_history_entry(store, &self.head, epoch).await?,
            ));
        }
        Ok(predecessor
            .as_ref()
            .and_then(|(_, entry)| entry.as_ref())
            .filter(|entry| entry.authorizes_upload(&self.head.owner, self.head.owner_node_epoch))
            .and_then(|entry| {
                Some(RunBounds::Predecessor {
                    epoch,
                    barrier: entry.first_position?,
                    published: entry.last_position,
                })
            })
            .unwrap_or(RunBounds::Hidden))
    }
}

#[derive(Clone, Copy)]
enum RunBounds {
    Current,
    Predecessor {
        epoch: Epoch,
        barrier: LogPosition,
        published: Option<LogPosition>,
    },
    Hidden,
}

impl RunBounds {
    fn includes(self, header: StleHeader) -> bool {
        match self {
            Self::Current => true,
            Self::Predecessor {
                epoch,
                barrier,
                published,
            } => {
                let copied = header.epoch < epoch;
                copied == (header.position < barrier)
                    && (header.position != barrier || header.kind == StleKind::Barrier)
                    && (header.flags & STLE_FLAG_STAGED_A5 == 0
                        || published >= Some(header.position))
            }
            Self::Hidden => false,
        }
    }
}

struct PrefixScan {
    anchor: Option<LogPoint>,
    prefix: VerifiedPrefix,
}

impl PrefixScan {
    fn new(start: LogPoint) -> Self {
        Self {
            anchor: None,
            prefix: VerifiedPrefix {
                through: start,
                staged_after: None,
                has_later_frames: false,
            },
        }
    }

    fn finish(
        self,
        start: LogPoint,
        target: LogPoint,
        published: Option<LogPosition>,
    ) -> ResumedCoverage {
        if self.prefix.through == start
            && start.epoch == target.epoch
            && self.anchor.is_none_or(|anchor| anchor == start)
            && published < Some(start.position)
        {
            return Err(JournalUploadError::UnverifiedStart(start));
        }
        if self.prefix.has_later_frames && self.prefix.through != target {
            return Err(JournalUploadError::ResumedFrameMismatch(target.position));
        }
        Ok(self.prefix)
    }

    async fn anchor(
        &mut self,
        replica: &ReplicaState,
        first: LogPosition,
    ) -> Result<(), JournalUploadError> {
        if self.anchor.is_none() {
            // The caller's verified prefix can start outside this stream. Recheck
            // everything from the first physical frame if it overlaps the cursor.
            let before = LogPosition(first.0.saturating_sub(1));
            if before < self.prefix.through.position {
                self.prefix.through = local_point(replica, before).await?;
            }
            self.anchor = Some(self.prefix.through);
        }
        Ok(())
    }

    async fn verify_run(
        &mut self,
        log: &impl LogDevice,
        replica: &ReplicaState,
        journal: &ArchiveJournal<'_>,
        run: &SegmentRun,
        bounds: RunBounds,
    ) -> Result<(), JournalUploadError> {
        let target = journal
            .staged_target()
            .ok_or(JournalUploadError::MissingStagedTarget)?;
        let mut expected = Vec::new().into_iter();
        for actual in run.frames() {
            let mut frame = decode_stle(&actual).map_err(DocError::from)?;
            let position = frame.header.position;
            let current = matches!(bounds, RunBounds::Current);
            if !bounds.includes(frame.header) {
                if self
                    .anchor
                    .is_some_and(|anchor| position <= anchor.position)
                {
                    return Err(JournalUploadError::ResumedFrameMismatch(position));
                }
                continue;
            }
            if position > target.position {
                self.prefix.has_later_frames |= current;
                continue;
            }
            frame.header.flags |= STLE_FLAG_STAGED_A5;
            self.verify_frame(log, replica, journal, frame, current, &mut expected)
                .await?;
        }
        Ok(())
    }

    async fn verify_frame(
        &mut self,
        log: &impl LogDevice,
        replica: &ReplicaState,
        journal: &ArchiveJournal<'_>,
        frame: StleFrame,
        current: bool,
        expected: &mut std::vec::IntoIter<ArchiveJournalFrame>,
    ) -> Result<(), JournalUploadError> {
        let position = frame.header.position;
        let through = self.prefix.through;
        let consecutive = through.position.0.checked_add(1) == Some(position.0);
        if !current && !consecutive {
            return Ok(());
        }
        if !consecutive {
            if position > through.position || position.0 == 0 {
                return Err(JournalUploadError::ResumedFrameMismatch(position));
            }
            // A newly visible copy must agree even when it overlaps older coverage.
            let after = local_point(replica, LogPosition(position.0 - 1)).await?;
            let frames = journal.read(log, replica, after).await?;
            return check_frame(frames.into_iter().next(), &frame).map(|_| ());
        }
        if expected.len() == 0 {
            *expected = journal.read(log, replica, through).await?.into_iter();
        }
        self.prefix.through = check_frame(expected.next(), &frame)?;
        if current {
            self.prefix.staged_after.get_or_insert(through);
        }
        Ok(())
    }
}

async fn local_point(
    replica: &ReplicaState,
    position: LogPosition,
) -> Result<LogPoint, JournalUploadError> {
    replica
        .point_at(position)
        .await
        .ok_or(JournalUploadError::ResumedFrameMismatch(position))
}

fn check_frame(
    expected: Option<ArchiveJournalFrame>,
    actual: &StleFrame,
) -> Result<LogPoint, JournalUploadError> {
    let position = actual.header.position;
    let expected = expected.ok_or(JournalUploadError::ResumedFrameMismatch(position))?;
    if decode_stle(&expected.bytes).map_err(DocError::from)? != *actual {
        return Err(JournalUploadError::ResumedFrameMismatch(position));
    }
    Ok(expected.point)
}
