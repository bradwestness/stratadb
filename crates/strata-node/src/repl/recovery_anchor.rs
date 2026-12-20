//! Verifies journal checkpoints across protected preparation, claim, and restart.

use sha2::{Digest, Sha256};
use strata_substrate::{LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::archive::TakeoverSnapshot;
use crate::coord::PartitionHead;
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::{FencedRestoreError, ReplError, ReplicaState};

mod archived;
mod selection;
mod trim;
pub(super) use archived::{ArchivedTranscript, capture_reclaimed};
pub(super) use selection::prepare_checkpoint;
pub(crate) use trim::verify_archived_trim_prefix;

/// Checks the authoritative claim pin before the replica's commit index is restored.
pub(crate) async fn verify_startup_claim_checkpoint(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    cut: &SealedRecoveryAnchor,
    pin: &SealedRecoveryAnchor,
) -> Result<(), FencedRestoreError> {
    if !matches_history(local, snapshot, pin.point, cut.point.position).await? {
        return Err(FencedRestoreError::Anchor(pin.point));
    }
    let mut remaining_slots = super::MAX_PLANNED_RESTORE_SLOTS;
    let prefix =
        archived::scan_through_cut(snapshot, cut, None, Some(&mut remaining_slots)).await?;
    if archived::extend_retained(log, local, pin.point, &[], prefix).await? != Some(pin.digest) {
        return Err(FencedRestoreError::Anchor(pin.point));
    }
    Ok(())
}

pub(super) async fn capture(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    point: LogPoint,
) -> Result<Option<SealedRecoveryAnchor>, FencedRestoreError> {
    if point == LogPoint::default() {
        return Ok(None);
    }
    if !matches_history(local, snapshot, point, LogPosition(0)).await? {
        return Err(FencedRestoreError::Anchor(point));
    }
    if let Some(pinned) = snapshot.head().sealed_recovery_anchor.as_deref()
        && pinned.point == point
    {
        return Ok(Some(pinned.clone()));
    }
    let digest = journal_digest(log, snapshot.head(), point, &[], Some(local))
        .await?
        .ok_or(FencedRestoreError::Anchor(point))?;
    Ok(Some(SealedRecoveryAnchor { point, digest }))
}

async fn matches_history(
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    point: LogPoint,
    reclaimed_through: LogPosition,
) -> Result<bool, FencedRestoreError> {
    let Some(barrier) = snapshot.recovery_anchor_barrier(point).await? else {
        return Ok(false);
    };
    Ok(local.point_at(point.position).await == Some(point)
        && (barrier.position <= reclaimed_through
            || local.barrier_position_for_epoch(barrier.epoch).await == Some(barrier.position)))
}

#[cfg(test)]
pub(super) async fn verify_durable(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    anchor: Option<&SealedRecoveryAnchor>,
) -> Result<(), FencedRestoreError> {
    verify_durable_with_budget(log, local, snapshot, anchor, None).await
}

pub(super) async fn verify_durable_with_budget(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    anchor: Option<&SealedRecoveryAnchor>,
    remaining_slots: Option<&mut u64>,
) -> Result<(), FencedRestoreError> {
    let Some(anchor) = anchor else {
        return Ok(());
    };
    let base = local.replay_base().await;
    let digest = if anchor.point.position < base.position {
        archived::reclaimed_digest(
            log,
            local,
            snapshot,
            base,
            archived::DigestTarget::Older(anchor),
            remaining_slots,
        )
        .await?
    } else {
        digest_at(log, local, snapshot, anchor.point, &[], remaining_slots).await?
    };
    if digest != Some(anchor.digest) {
        return Err(FencedRestoreError::Anchor(anchor.point));
    }
    Ok(())
}

/// Checks an existing claim against the durable prefix and the independently verified suffix.
pub(super) async fn verify_pinned(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    selected: Option<&SealedRecoveryAnchor>,
    through: LogPoint,
    replay: &[LogEntry],
    remaining_slots: Option<&mut u64>,
) -> Result<(), FencedRestoreError> {
    let head = snapshot.head();
    let Some(pinned) = head
        .sealed_recovery_anchor
        .as_deref()
        .filter(|pinned| Some(*pinned) != selected)
    else {
        return Ok(());
    };
    if pinned.point.position > through.position {
        return Err(FencedRestoreError::Anchor(pinned.point));
    }
    if pinned.point.position <= local.replay_base().await.position {
        return verify_durable_with_budget(log, local, snapshot, Some(pinned), remaining_slots)
            .await;
    }
    if digest_at(log, local, snapshot, pinned.point, replay, remaining_slots).await?
        != Some(pinned.digest)
    {
        return Err(FencedRestoreError::Anchor(pinned.point));
    }
    Ok(())
}

async fn digest_at(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    point: LogPoint,
    replay: &[LogEntry],
    remaining_slots: Option<&mut u64>,
) -> Result<Option<[u8; 32]>, FencedRestoreError> {
    let base = local.replay_base().await;
    if base.position.0 == 0 {
        return Ok(journal_digest(log, snapshot.head(), point, replay, None).await?);
    }
    if point.position == base.position {
        let cut = local
            .verified_reclaimed_checkpoint(log, snapshot.head(), point)
            .await;
        snapshot.verify_current().await?;
        return Ok(cut?.map(|cut| cut.digest));
    }
    if point.position < base.position {
        return Ok(None);
    }
    archived::reclaimed_digest(
        log,
        local,
        snapshot,
        base,
        archived::DigestTarget::Retained { point, replay },
        remaining_slots,
    )
    .await
}

pub(crate) async fn journal_digest(
    log: &impl LogDevice,
    head: &PartitionHead,
    anchor: LogPoint,
    replay: &[LogEntry],
    committed: Option<&ReplicaState>,
) -> Result<Option<[u8; 32]>, ReplError> {
    let mut digest = scoped_digest(head);
    let replay_start = replay.first().map(|entry| entry.position);
    let mut next = LogPosition(1);
    loop {
        if replay_start == Some(next) {
            return Ok(digest_entries(digest, next, anchor, replay));
        }
        let count = replay_start.map_or(32, |start| (start.0 - next.0).min(32));
        let entries = log.read(next, usize::try_from(count).unwrap_or(32)).await?;
        if entries.is_empty() {
            return Ok(None);
        }
        if let Some(replica) = committed {
            // A live replay anchor describes the boundary, but independent journals
            // can share it. Compare the exact bytes that will enter the digest.
            let through_cut = entries.partition_point(|entry| entry.position <= anchor.position);
            if replica.entries_from(next, through_cut).await != entries[..through_cut] {
                return Ok(None);
            }
        }
        for entry in entries {
            if entry.position != next {
                return Ok(None);
            }
            hash_entry(&mut digest, &entry);
            if next == anchor.position {
                return Ok((entry.epoch == anchor.epoch).then(|| digest.finalize().into()));
            }
            next = LogPosition(next.0 + 1);
        }
        tokio::task::yield_now().await;
    }
}

pub(super) fn scoped_digest(head: &PartitionHead) -> Sha256 {
    let mut digest = Sha256::new();
    digest.update(b"stratadb sealed recovery anchor v1");
    digest.update((head.partition_id.len() as u64).to_le_bytes());
    digest.update(head.partition_id.as_bytes());
    digest.update(head.generation.to_le_bytes());
    digest
}

fn digest_entries(
    mut digest: Sha256,
    mut next: LogPosition,
    anchor: LogPoint,
    entries: &[LogEntry],
) -> Option<[u8; 32]> {
    for entry in entries {
        if entry.position != next {
            return None;
        }
        hash_entry(&mut digest, entry);
        if next == anchor.position {
            return (entry.epoch == anchor.epoch).then(|| digest.finalize().into());
        }
        next = LogPosition(next.0 + 1);
    }
    None
}

pub(super) fn hash_entry(digest: &mut Sha256, entry: &LogEntry) {
    digest.update(entry.position.0.to_le_bytes());
    digest.update(entry.epoch.0.to_le_bytes());
    digest.update((entry.payload.len() as u64).to_le_bytes());
    digest.update(&entry.payload);
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use strata_substrate::Epoch;

    use bytes::Bytes;
    use strata_substrate::VersionToken;
    use strata_substrate::memory::{MemoryLogDevice, MemoryObjectStore};

    use super::*;

    #[tokio::test]
    async fn earlier_anchor_checks_the_pinned_digest_against_replayed_entries() {
        let mut head =
            PartitionHead::initial("partition", "node", BTreeSet::from(["node".into()]), 1)
                .unwrap();
        let log = MemoryLogDevice::default();
        let entries = [
            LogEntry {
                position: LogPosition(1),
                epoch: Epoch(1),
                payload: Bytes::from_static(b"barrier"),
            },
            LogEntry {
                position: LogPosition(2),
                epoch: Epoch(1),
                payload: Bytes::from_static(b"original payload"),
            },
        ];
        let point = LogPoint {
            position: LogPosition(2),
            epoch: Epoch(1),
        };
        log.append(None, &entries).await.unwrap();
        let digest = journal_digest(&log, &head, point, &[], None)
            .await
            .unwrap()
            .unwrap();
        head.sealed_recovery_anchor = Some(Box::new(SealedRecoveryAnchor { point, digest }));
        let divergent = [LogEntry {
            payload: Bytes::from_static(b"divergent payload"),
            ..entries[1].clone()
        }];
        log.append(Some(LogPosition(1)), &divergent).await.unwrap();
        let store = MemoryObjectStore::default();
        let local = ReplicaState::open(&head.partition_id, &log).await.unwrap();
        let snapshot = TakeoverSnapshot::from_claim(&store, head, VersionToken::new("test"));

        verify_pinned(&log, &local, &snapshot, None, point, &entries[1..], None)
            .await
            .unwrap();
        assert!(matches!(
            verify_pinned(&log, &local, &snapshot, None, point, &divergent, None).await,
            Err(FencedRestoreError::Anchor(anchor)) if anchor == point
        ));
    }
}
