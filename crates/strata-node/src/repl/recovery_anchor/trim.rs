//! Verifies published archive coverage through a proposed journal cut.

use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};
use strata_substrate::{Epoch, LogDevice, LogPoint, ObjectPath, ObjectStore, VersionToken};

use crate::archive::{
    CheckpointReadPlan, CheckpointRecovery, TakeoverSnapshot, verify_trim_replay_budget,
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
}

pub(crate) async fn verify_archived_trim_prefix(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    previous: Option<&SealedRecoveryAnchor>,
    through: LogPoint,
    restart_floor: LogPoint,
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
    let (plan, start, cut) = discover_trim(snapshot, previous, through).await?;
    if archived::extend_retained(log, local, through, &[], start).await? != Some(cut.digest) {
        return Err(FencedRestoreError::Anchor(through));
    }
    let scan_reads = plan.slot_reads();
    // Startup commits at least through the retained witness, so the selected
    // checkpoint is beyond the cut. An independent head pin can add a scan.
    let reserved = reserved_reclaimed_reads(
        through.position,
        true,
        snapshot.head().sealed_recovery_anchor.as_deref(),
        scan_reads,
        true,
    );
    let shared = snapshot.head().uses_shared_a5();
    if shared {
        // Select the exact shared watermark after checking historical uploads.
        verify_trim_uploads(snapshot, through.position).await?;
    }
    let replay = verify_trim_replay_budget(
        snapshot,
        restart_floor,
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
    })
}

async fn discover_trim(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    previous: Option<&SealedRecoveryAnchor>,
    through: LogPoint,
) -> Result<(CheckpointReadPlan, Sha256, SealedRecoveryAnchor), FencedRestoreError> {
    let mut archive = CheckpointRecovery::open(snapshot)
        .await
        .map_err(archived::replay_error)?;
    // Protected takeover reconstructs the same prefix from the origin before it can
    // select a checkpoint. Charge physical reads, including slots with no new entries.
    archive.record_plan();
    let mut remaining_slots = MAX_PLANNED_RESTORE_SLOTS;
    let mut digest = scoped_digest(snapshot.head());
    let mut retained_start = previous.is_none().then(|| digest.clone());
    while let Some(entry) = archive
        .next_entry(Some(&mut remaining_slots))
        .await
        .map_err(archived::replay_error)?
    {
        hash_entry(&mut digest, &entry);
        if let Some(cut) = previous.filter(|cut| cut.point.position == entry.position) {
            archived::verify_digest(cut, &entry, digest.clone().finalize().into())?;
            retained_start = Some(digest.clone());
        }
        if entry.position == through.position && entry.epoch == through.epoch {
            let start = retained_start.ok_or(FencedRestoreError::Anchor(through))?;
            let cut = SealedRecoveryAnchor {
                point: through,
                digest: digest.finalize().into(),
            };
            let plan = archive
                .take_plan()
                .ok_or(FencedRestoreError::ReplayChanged)?;
            return Ok((plan, start, cut));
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
