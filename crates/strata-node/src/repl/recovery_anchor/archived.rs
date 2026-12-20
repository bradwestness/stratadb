//! Verifies an older checkpoint using archived bytes covered by the admitted journal cut.

use sha2::{Digest, Sha256};
use strata_substrate::{LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::archive::{
    CheckpointReadPlan, CheckpointRecovery, FencedReplayError, PlannedCheckpointReplay,
    RecoveryError, ReplayError, TakeoverSnapshot,
};
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::{FencedRestoreError, LogRecord, ReplError, ReplicaState};

use super::{digest_entries, hash_entry, matches_history, scoped_digest};

#[cfg(test)]
mod tests;

/// Streams the canonical archive while checking its full transcript at the reclaimed cut.
/// Entries are provisional until the cursor reaches and validates that cut.
pub(in crate::repl) struct ArchivedTranscript<'a, S> {
    recovery: TranscriptRecovery<'a, S>,
    cut: SealedRecoveryAnchor,
    digest: Sha256,
    complete: bool,
}

enum TranscriptRecovery<'a, S> {
    Discover(Box<CheckpointRecovery<'a, S>>),
    Planned(Box<PlannedCheckpointReplay<'a, S>>),
}

pub(super) async fn checkpoint_read_plan(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    cut: SealedRecoveryAnchor,
    remaining_slots: &mut u64,
) -> Result<(CheckpointReadPlan, Sha256), FencedRestoreError> {
    let mut recovery = discover_protected_cut(snapshot).await?;
    recovery.record_plan();
    let mut transcript = ArchivedTranscript {
        recovery: TranscriptRecovery::Discover(Box::new(recovery)),
        cut,
        digest: scoped_digest(snapshot.head()),
        complete: false,
    };
    transcript.finish(remaining_slots).await?;
    match transcript.recovery {
        TranscriptRecovery::Discover(mut recovery) => recovery
            .take_plan()
            .map(|plan| (plan, transcript.digest))
            .ok_or(FencedRestoreError::ReplayChanged),
        TranscriptRecovery::Planned(_) => Err(FencedRestoreError::ReplayChanged),
    }
}

async fn discover_protected_cut<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
) -> Result<CheckpointRecovery<'a, S>, FencedRestoreError> {
    let mut recovery = CheckpointRecovery::open(snapshot)
        .await
        .map_err(replay_error)?;
    // Startup and takeover planning are reconstructing an existing cut. New trim
    // proofs use catalog-backed discovery directly.
    if snapshot.checkpoint_retention.is_some() {
        recovery.allow_physical_fallback();
    }
    Ok(recovery)
}

impl<'a, S: ObjectStore> ArchivedTranscript<'a, S> {
    pub(in crate::repl) async fn open(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        cut: SealedRecoveryAnchor,
    ) -> Result<Self, FencedRestoreError> {
        let recovery = if let Some(plan) = &snapshot.checkpoint_plan {
            TranscriptRecovery::Planned(Box::new(PlannedCheckpointReplay::new(snapshot, plan)))
        } else {
            TranscriptRecovery::Discover(Box::new(
                CheckpointRecovery::open(snapshot)
                    .await
                    .map_err(replay_error)?,
            ))
        };
        Ok(Self::with_recovery(snapshot, cut, recovery))
    }

    async fn open_for_startup(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        cut: SealedRecoveryAnchor,
    ) -> Result<Self, FencedRestoreError> {
        let recovery = discover_protected_cut(snapshot).await?;
        Ok(Self::with_recovery(
            snapshot,
            cut,
            TranscriptRecovery::Discover(Box::new(recovery)),
        ))
    }

    fn with_recovery(
        snapshot: &TakeoverSnapshot<'_, S>,
        cut: SealedRecoveryAnchor,
        recovery: TranscriptRecovery<'a, S>,
    ) -> Self {
        Self {
            recovery,
            cut,
            digest: scoped_digest(snapshot.head()),
            complete: false,
        }
    }

    pub(in crate::repl) async fn next(
        &mut self,
        remaining_slots: Option<&mut u64>,
    ) -> Result<Option<LogEntry>, FencedRestoreError> {
        if self.complete {
            return Ok(None);
        }
        let entry = match &mut self.recovery {
            TranscriptRecovery::Discover(recovery) => recovery.next_entry(remaining_slots).await,
            TranscriptRecovery::Planned(recovery) => recovery.next_entry(remaining_slots).await,
        }
        .map_err(replay_error)?
        .ok_or(FencedRestoreError::Anchor(self.cut.point))?;
        hash_entry(&mut self.digest, &entry);
        if entry.position == self.cut.point.position {
            verify_digest(&self.cut, &entry, self.digest.clone().finalize().into())?;
            self.complete = true;
        }
        if entry.position.0.is_multiple_of(32) {
            tokio::task::yield_now().await;
        }
        Ok(Some(entry))
    }

    pub(in crate::repl) async fn finish(
        &mut self,
        remaining_slots: &mut u64,
    ) -> Result<(), FencedRestoreError> {
        while self.next(Some(remaining_slots)).await?.is_some() {}
        Ok(())
    }
}

pub(super) enum DigestTarget<'a> {
    Older(&'a SealedRecoveryAnchor),
    Retained {
        point: LogPoint,
        replay: &'a [LogEntry],
    },
}

pub(in crate::repl) async fn capture_reclaimed(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    base: LogPoint,
    point: LogPoint,
    remaining_slots: &mut u64,
) -> Result<SealedRecoveryAnchor, FencedRestoreError> {
    checkpoint_candidate(log, local, snapshot, base, point, remaining_slots)
        .await?
        .ok_or(FencedRestoreError::Anchor(point))
}

pub(super) async fn checkpoint_candidate(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    base: LogPoint,
    point: LogPoint,
    remaining_slots: &mut u64,
) -> Result<Option<SealedRecoveryAnchor>, FencedRestoreError> {
    if point.position < base.position
        || !matches_history(local, snapshot, point, base.position).await?
    {
        return Ok(None);
    }
    // Checkpoint replay starts at position 1 and validates each entry against
    // the pinned activation bounds, including barriers removed by the cut.
    Ok(reclaimed_digest(
        log,
        local,
        snapshot,
        base,
        DigestTarget::Retained { point, replay: &[] },
        Some(remaining_slots),
    )
    .await?
    .map(|digest| SealedRecoveryAnchor { point, digest }))
}

pub(super) async fn reclaimed_digest(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    base: LogPoint,
    target: DigestTarget<'_>,
    remaining_slots: Option<&mut u64>,
) -> Result<Option<[u8; 32]>, FencedRestoreError> {
    let cut = local
        .verified_reclaimed_checkpoint(log, snapshot.head(), base)
        .await;
    snapshot.verify_current().await?;
    let cut = cut?.ok_or(FencedRestoreError::Anchor(base))?;
    let digest = async {
        match target {
            DigestTarget::Older(older) => {
                scan_through_cut(snapshot, &cut, Some(older), remaining_slots).await?;
                Ok(Some(older.digest))
            }
            DigestTarget::Retained { point, replay } => {
                let prefix = scan_through_cut(snapshot, &cut, None, remaining_slots).await?;
                extend_retained(log, local, point, replay, prefix).await
            }
        }
    }
    .await;
    // A head handoff invalidates a proof or a failure from the old snapshot.
    snapshot.verify_current().await?;
    let digest = digest?;
    let current = local
        .verified_reclaimed_checkpoint(log, snapshot.head(), base)
        .await;
    snapshot.verify_current().await?;
    if current?.as_ref() != Some(&cut) {
        return Err(ReplError::ReplayAnchorChanged.into());
    }
    Ok(digest)
}

pub(super) async fn extend_retained(
    log: &impl LogDevice,
    local: &ReplicaState,
    point: LogPoint,
    replay: &[LogEntry],
    mut digest: Sha256,
) -> Result<Option<[u8; 32]>, FencedRestoreError> {
    if let Some(first) = replay
        .first()
        .filter(|first| first.position <= point.position)
    {
        let retained_position = LogPosition(first.position.0.saturating_sub(1));
        let retained = local
            .point_at(retained_position)
            .await
            .ok_or(FencedRestoreError::Anchor(point))?;
        local
            .visit_retained_replay_prefix(log, retained, |entry| hash_entry(&mut digest, entry))
            .await?;
        return Ok(digest_entries(digest, first.position, point, replay));
    }
    local
        .visit_retained_replay_prefix(log, point, |entry| hash_entry(&mut digest, entry))
        .await?;
    Ok(Some(digest.finalize().into()))
}

pub(super) async fn scan_through_cut<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    cut: &SealedRecoveryAnchor,
    older: Option<&SealedRecoveryAnchor>,
    remaining_slots: Option<&mut u64>,
) -> Result<Sha256, FencedRestoreError> {
    let transcript = ArchivedTranscript::open(snapshot, cut.clone()).await?;
    scan_cut(transcript, older, remaining_slots).await
}

pub(super) async fn scan_startup_claim_cut(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    cut: &SealedRecoveryAnchor,
    older: Option<&SealedRecoveryAnchor>,
    remaining_slots: &mut u64,
    physical_fallback: bool,
) -> Result<Sha256, FencedRestoreError> {
    let transcript = if physical_fallback {
        ArchivedTranscript::open_for_startup(snapshot, cut.clone()).await?
    } else {
        ArchivedTranscript::open(snapshot, cut.clone()).await?
    };
    scan_cut(transcript, older, Some(remaining_slots)).await
}

async fn scan_cut(
    mut transcript: ArchivedTranscript<'_, impl ObjectStore>,
    older: Option<&SealedRecoveryAnchor>,
    mut remaining_slots: Option<&mut u64>,
) -> Result<Sha256, FencedRestoreError> {
    if let Some(older) = older
        && (older.point.position.0 == 0 || older.point.position >= transcript.cut.point.position)
    {
        return Err(FencedRestoreError::Anchor(older.point));
    }
    while let Some(entry) = transcript.next(remaining_slots.as_deref_mut()).await? {
        if let Some(older) = older.filter(|older| entry.position == older.point.position) {
            verify_digest(older, &entry, transcript.digest.clone().finalize().into())?;
        }
    }
    Ok(transcript.digest)
}

pub(super) async fn scan_startup_cut(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    cut: &SealedRecoveryAnchor,
    barrier: Option<LogPoint>,
    remaining_slots: &mut u64,
) -> Result<Sha256, FencedRestoreError> {
    let mut transcript = ArchivedTranscript::open_for_startup(snapshot, cut.clone()).await?;
    if let Some(barrier) = barrier {
        verify_archived_barrier(&mut transcript, barrier, remaining_slots).await?;
    }
    transcript.finish(remaining_slots).await?;
    Ok(transcript.digest)
}

async fn verify_archived_barrier(
    transcript: &mut ArchivedTranscript<'_, impl ObjectStore>,
    barrier: LogPoint,
    remaining_slots: &mut u64,
) -> Result<(), FencedRestoreError> {
    while let Some(entry) = transcript.next(Some(remaining_slots)).await? {
        if entry.position < barrier.position {
            continue;
        }
        return verify_archived_barrier_entry(&entry, barrier);
    }
    Err(FencedRestoreError::Anchor(barrier))
}

pub(super) fn verify_archived_barrier_entry(
    entry: &LogEntry,
    barrier: LogPoint,
) -> Result<(), FencedRestoreError> {
    if entry.position != barrier.position
        || entry.epoch != barrier.epoch
        || LogRecord::decode(&entry.payload).ok()
            != Some(LogRecord::Barrier {
                epoch: barrier.epoch,
            })
    {
        return Err(FencedRestoreError::Anchor(barrier));
    }
    Ok(())
}

pub(super) fn verify_digest(
    expected: &SealedRecoveryAnchor,
    entry: &LogEntry,
    digest: [u8; 32],
) -> Result<(), FencedRestoreError> {
    if entry.epoch != expected.point.epoch || digest != expected.digest {
        return Err(FencedRestoreError::Anchor(expected.point));
    }
    Ok(())
}

pub(super) fn replay_error(error: RecoveryError) -> FencedRestoreError {
    match error {
        RecoveryError::History(error) => error.into(),
        RecoveryError::Catalog(error) => {
            FencedReplayError::Replay(ReplayError::Catalog(error)).into()
        }
        RecoveryError::Replay(error) => FencedReplayError::Replay(error).into(),
        RecoveryError::GenerationChanged => FencedReplayError::GenerationChanged.into(),
        RecoveryError::MissingSlot => FencedRestoreError::ReplayChanged,
    }
}
