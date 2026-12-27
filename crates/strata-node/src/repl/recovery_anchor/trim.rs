//! Verifies published archive coverage through a proposed journal cut.

use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};
use strata_substrate::{Epoch, LogDevice, LogPoint, ObjectPath, ObjectStore, VersionToken};

use crate::archive::{
    CheckpointRecovery, SealedPlanError, TakeoverSnapshot, verify_quorum_trim_replay_budget,
    verify_trim_replay_budget,
};
use crate::coord::head::SealedRecoveryAnchor;
use crate::coord::{PartitionHead, RetentionClass};
use crate::repl::fenced_restore::verify_trim_uploads;
use crate::repl::{FencedRestoreError, MAX_PLANNED_RESTORE_SLOTS, ReplicaState};

use super::{archived, hash_entry, scoped_digest, selection::reserved_reclaimed_reads};

pub(crate) struct VerifiedTrimPrefix {
    pub(crate) digest: [u8; 32],
    pub(crate) observed: (PartitionHead, VersionToken),
    pub(crate) live_gap: Option<ObjectPath>,
    pub(crate) quorum_tip: Option<LogPoint>,
}

pub(crate) struct ArchiveTrimRange {
    pub(crate) cut: LogPoint,
    pub(crate) restart_floor: LogPoint,
    pub(crate) staged_barrier: Option<LogPoint>,
}

impl ArchiveTrimRange {
    pub(crate) const fn new(cut: LogPoint, restart_floor: LogPoint) -> Self {
        Self {
            cut,
            restart_floor,
            staged_barrier: None,
        }
    }
}

pub(crate) async fn verify_archived_trim_prefix(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    previous: Option<&SealedRecoveryAnchor>,
    range: ArchiveTrimRange,
    historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<VerifiedTrimPrefix, FencedRestoreError> {
    if let Some(previous) = previous
        && local
            .verified_reclaimed_checkpoint(log, snapshot.head(), previous.point)
            .await?
            .as_ref()
            != Some(previous)
    {
        return Err(FencedRestoreError::Anchor(previous.point));
    }
    let through = range.cut;
    let (scan_reads, start, cut) = discover_trim(snapshot, previous, &range).await?;
    if archived::extend_retained(log, local, through, &[], start).await? != Some(cut.digest) {
        return Err(FencedRestoreError::Anchor(through));
    }
    if let Some(barrier) = snapshot
        .head()
        .quorum_journal_cut_barrier()
        .filter(|&barrier| through.position < barrier)
    {
        // A regrown shared owner restarts from the local suffix while in quorum.
        // After a shrink, its next protected boot must also fit the replay budget.
        let quorum_tip = if snapshot.head().shared_a5_since_epoch.is_some() {
            verify_trim_uploads(snapshot, through.position).await?;
            let tip = local.last_point().await;
            verify_quorum_trim_replay_budget(
                snapshot,
                barrier,
                tip,
                range.restart_floor,
                through.position,
                scan_reads,
                trim_replay_reservation(snapshot.head(), &cut, scan_reads),
            )
            .await?;
            Some(tip)
        } else {
            None
        };
        let observed = snapshot
            .observe_current()
            .await
            .map_err(SealedPlanError::from)?;
        return Ok(VerifiedTrimPrefix {
            digest: cut.digest,
            observed,
            live_gap: None,
            quorum_tip,
        });
    }
    verify_trim_replay_suffix(snapshot, local, &range, scan_reads, cut, historical_classes).await
}

async fn verify_trim_replay_suffix(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    local: &ReplicaState,
    range: &ArchiveTrimRange,
    scan_reads: u64,
    cut: SealedRecoveryAnchor,
    historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<VerifiedTrimPrefix, FencedRestoreError> {
    let through = cut.point;
    let reserved = trim_replay_reservation(snapshot.head(), &cut, scan_reads);
    let shared = snapshot.head().uses_shared_a5();
    if shared {
        // Select the exact shared watermark after checking historical uploads.
        verify_trim_uploads(snapshot, through.position).await?;
    }
    let replay = verify_trim_replay_budget(
        snapshot,
        range.restart_floor,
        through.position,
        scan_reads,
        reserved,
        historical_classes,
    )
    .await?;
    for entry in replay.suffix {
        if !local.matches_entry(&entry).await {
            return Err(FencedRestoreError::Anchor(LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            }));
        }
    }
    if !shared {
        verify_trim_uploads(snapshot, through.position).await?;
    }
    Ok(VerifiedTrimPrefix {
        digest: cut.digest,
        observed: replay.observed,
        live_gap: replay.live_gap,
        quorum_tip: None,
    })
}

fn trim_replay_reservation(
    head: &PartitionHead,
    cut: &SealedRecoveryAnchor,
    scan_reads: u64,
) -> u64 {
    // Startup commits at least through the retained witness, so the selected
    // checkpoint is beyond the cut. An independent head pin can add a scan.
    reserved_reclaimed_reads(
        cut.point.position,
        true,
        head.sealed_recovery_anchor.as_deref(),
        scan_reads,
        true,
    )
}

async fn discover_trim(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    previous: Option<&SealedRecoveryAnchor>,
    range: &ArchiveTrimRange,
) -> Result<(u64, Sha256, SealedRecoveryAnchor), FencedRestoreError> {
    let mut archive = CheckpointRecovery::open(snapshot)
        .await
        .map_err(archived::replay_error)?;
    // Protected takeover reconstructs the same prefix from the origin before it can
    // select a checkpoint. Charge physical reads, including slots with no new entries.
    let mut remaining_slots = MAX_PLANNED_RESTORE_SLOTS;
    let mut digest = scoped_digest(snapshot.head());
    let mut retained_start = previous.is_none().then(|| digest.clone());
    let mut staged_barrier = range.staged_barrier;
    let through = range.cut;
    while let Some(entry) = archive
        .next_entry(Some(&mut remaining_slots))
        .await
        .map_err(archived::replay_error)?
    {
        hash_entry(&mut digest, &entry);
        if let Some(barrier) = staged_barrier.take_if(|barrier| entry.position >= barrier.position)
        {
            archived::verify_archived_barrier_entry(&entry, barrier)?;
        }
        if let Some(cut) = previous.filter(|cut| cut.point.position == entry.position) {
            archived::verify_digest(cut, &entry, digest.clone().finalize().into())?;
            retained_start = Some(digest.clone());
        }
        if entry.position == through.position
            && entry.epoch == through.epoch
            && staged_barrier.is_none()
        {
            let start = retained_start.ok_or(FencedRestoreError::Anchor(through))?;
            let cut = SealedRecoveryAnchor {
                point: through,
                digest: digest.finalize().into(),
            };
            return Ok((MAX_PLANNED_RESTORE_SLOTS - remaining_slots, start, cut));
        }
        if entry.position >= through.position {
            break;
        }
        if entry.position.0.is_multiple_of(32) {
            tokio::task::yield_now().await;
        }
    }
    Err(FencedRestoreError::Anchor(through))
}
