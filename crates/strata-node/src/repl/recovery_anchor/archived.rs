//! Verifies an older checkpoint using archived bytes covered by the admitted journal cut.

use sha2::{Digest, Sha256};
use strata_substrate::{LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::archive::{
    CheckpointRecovery, FencedReplayError, RecoveryError, ReplayError, TakeoverSnapshot,
};
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::{FencedRestoreError, ReplError, ReplicaState};

use super::{digest_entries, hash_entry, scoped_digest};

#[cfg(test)]
mod tests;

pub(super) async fn reclaimed_digest(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    base: LogPoint,
    point: LogPoint,
    older: Option<&SealedRecoveryAnchor>,
    replay: &[LogEntry],
) -> Result<Option<[u8; 32]>, FencedRestoreError> {
    let cut = local
        .verified_reclaimed_checkpoint(log, snapshot.head(), base)
        .await?
        .ok_or(FencedRestoreError::Anchor(base))?;
    snapshot.verify_current().await?;
    let digest = async {
        let prefix = scan_through_cut(snapshot, &cut, older).await?;
        match older {
            Some(older) => Ok(Some(older.digest)),
            None => extend_retained(log, local, point, replay, prefix).await,
        }
    }
    .await;
    // A head handoff invalidates a proof or a failure from the old snapshot.
    snapshot.verify_current().await?;
    let digest = digest?;
    if local
        .verified_reclaimed_checkpoint(log, snapshot.head(), base)
        .await?
        .as_ref()
        != Some(&cut)
    {
        return Err(ReplError::ReplayAnchorChanged.into());
    }
    Ok(digest)
}

async fn extend_retained(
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

async fn scan_through_cut<S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'_, S>,
    cut: &SealedRecoveryAnchor,
    older: Option<&SealedRecoveryAnchor>,
) -> Result<Sha256, FencedRestoreError> {
    if let Some(older) = older
        && (older.point.position.0 == 0 || older.point.position >= cut.point.position)
    {
        return Err(FencedRestoreError::Anchor(older.point));
    }
    let mut recovery = CheckpointRecovery::open(snapshot)
        .await
        .map_err(replay_error)?;
    let mut digest = scoped_digest(snapshot.head());
    while let Some(entry) = recovery.next_entry().await.map_err(replay_error)? {
        hash_entry(&mut digest, &entry);
        if let Some(older) = older.filter(|older| entry.position == older.point.position) {
            verify_digest(older, &entry, digest.clone().finalize().into())?;
        }
        if entry.position == cut.point.position {
            verify_digest(cut, &entry, digest.clone().finalize().into())?;
            return Ok(digest);
        }
        if entry.position.0.is_multiple_of(32) {
            tokio::task::yield_now().await;
        }
    }
    Err(FencedRestoreError::Anchor(cut.point))
}

fn verify_digest(
    expected: &SealedRecoveryAnchor,
    entry: &LogEntry,
    digest: [u8; 32],
) -> Result<(), FencedRestoreError> {
    if entry.epoch != expected.point.epoch || digest != expected.digest {
        return Err(FencedRestoreError::Anchor(expected.point));
    }
    Ok(())
}

fn replay_error(error: RecoveryError) -> FencedRestoreError {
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
