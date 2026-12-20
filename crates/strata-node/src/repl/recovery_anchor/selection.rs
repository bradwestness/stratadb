//! Selects and persists the checkpoint used to prepare protected archive seals.

use std::cmp::Reverse;
use std::sync::Arc;

use sha2::Sha256;
use strata_substrate::{
    Epoch, LogDevice, LogError, LogPoint, LogPosition, LogRecoveryCheckpoint, LogReplayAnchor,
    ObjectStore,
};

use crate::archive::{ArchiveTakeoverPreparation, CheckpointReadPlan, TakeoverSnapshot};
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::{
    FencedRestoreError, MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES, ReplError, ReplicaState,
};

use super::{archived, capture, journal_digest, matches_history, verify_durable_with_budget};

pub(in crate::repl) struct PreparedCheckpoint {
    pub(in crate::repl) anchor: Option<SealedRecoveryAnchor>,
    attachment: Option<LogReplayAnchor>,
    promised_epoch: Epoch,
    pub(in crate::repl) plan: Option<Arc<CheckpointReadPlan>>,
}

impl PreparedCheckpoint {
    pub(in crate::repl) fn reserved_reads(
        &self,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        before_claim: bool,
    ) -> u64 {
        let Some(attachment) = &self.attachment else {
            return 0;
        };
        self.plan.as_ref().map_or(0, |plan| {
            reserved_reclaimed_reads(
                attachment.base.point.position,
                self.anchor
                    .as_ref()
                    .is_some_and(|anchor| anchor.point.position > attachment.base.point.position),
                snapshot
                    .head()
                    .sealed_recovery_anchor
                    .as_deref()
                    .filter(|pin| Some(*pin) != self.anchor.as_ref()),
                plan.slot_reads(),
                before_claim,
            )
        })
    }

    pub(in crate::repl) fn reserve_reclaimed_overlap(
        &self,
        preparation: &mut ArchiveTakeoverPreparation<'_, impl ObjectStore>,
    ) {
        if let (Some(attachment), Some(plan)) = (&self.attachment, &self.plan) {
            preparation
                .reserve_reclaimed_overlap(attachment.base.point.position, plan.slot_reads());
        }
    }

    pub(in crate::repl) async fn verify_admission(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
    ) -> Result<(), ReplError> {
        let promised_epoch = local.sync_promised_epoch(log).await?;
        if promised_epoch != self.promised_epoch {
            return Err(ReplError::Fenced { promised_epoch });
        }
        self.verify_attachment(log, local).await?;
        // Reject a metadata write or attachment change in flight after the replica check.
        if let Some(expected) = &self.attachment
            && log.with_promised_replay_anchor(self.promised_epoch, |anchor| {
                anchor.as_ref() == Some(expected)
            })? != Some(true)
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(())
    }

    async fn verify_attachment(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
    ) -> Result<(), ReplError> {
        if self.attachment.is_some()
            && local.reclaimed_startup_anchor(log).await? != self.attachment
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(())
    }
}

pub(super) fn reserved_reclaimed_reads(
    cut: LogPosition,
    selected_beyond_cut: bool,
    pin: Option<&SealedRecoveryAnchor>,
    scan_reads: u64,
    before_claim: bool,
) -> u64 {
    let selected_scans = u64::from(selected_beyond_cut);
    let pin_scans = u64::from(pin.is_some_and(|pin| pin.point.position != cut));
    // Surviving legacy uploads can overlap the cut even after shared A5
    // cutover. Each ordered overlap check uses at most one transcript.
    let legacy_scans = 1;
    let passes = if before_claim {
        PLANNED_RESTORE_PASSES
    } else {
        1
    };
    scan_reads * (selected_scans + pin_scans + legacy_scans) * passes
}

pub(in crate::repl) async fn prepare_checkpoint(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    promised_epoch: Epoch,
) -> Result<PreparedCheckpoint, FencedRestoreError> {
    let attachment = local.reclaimed_startup_anchor(log).await;
    snapshot.verify_current().await?;
    let mut prepared = PreparedCheckpoint {
        anchor: None,
        attachment: attachment?,
        promised_epoch,
        plan: None,
    };
    let base = prepared.attachment.as_ref().map(|anchor| anchor.base.point);
    let mut remaining_slots = MAX_PLANNED_RESTORE_SLOTS;
    let reclaimed = if let Some(base) = base {
        let plan = plan_checkpoint(log, local, snapshot, base, &mut remaining_slots).await;
        snapshot.verify_current().await?;
        prepared.verify_attachment(log, local).await?;
        let (plan, prefix) = plan?;
        prepared.plan = Some(Arc::new(plan));
        Some(ReclaimedSelection { base, prefix })
    } else {
        None
    };
    let planned_snapshot = prepared
        .plan
        .as_ref()
        .map(|plan| snapshot.with_checkpoint_plan(Arc::clone(plan)));
    let proof = planned_snapshot.as_ref().unwrap_or(snapshot);
    let selected = select(log, local, proof, reclaimed.as_ref()).await;
    snapshot.verify_current().await?;
    prepared.verify_attachment(log, local).await?;
    prepared.anchor = selected?;
    verify_selection(log, local, proof, &prepared, &mut remaining_slots).await?;
    snapshot.verify_current().await?;
    prepared.verify_attachment(log, local).await?;
    // Stream retirement can succeed even if the successor head CAS never runs.
    persist(log, &prepared).await?;
    Ok(prepared)
}

async fn plan_checkpoint(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    base: LogPoint,
    remaining_slots: &mut u64,
) -> Result<(CheckpointReadPlan, Sha256), FencedRestoreError> {
    let cut = local
        .verified_reclaimed_checkpoint(log, snapshot.head(), base)
        .await?
        .ok_or(FencedRestoreError::Anchor(base))?;
    let verified = archived::checkpoint_read_plan(snapshot, cut.clone(), remaining_slots).await?;
    if local
        .verified_reclaimed_checkpoint(log, snapshot.head(), base)
        .await?
        .as_ref()
        != Some(&cut)
    {
        return Err(ReplError::ReplayAnchorChanged.into());
    }
    Ok(verified)
}

struct ReclaimedSelection {
    base: LogPoint,
    prefix: Sha256,
}

impl ReclaimedSelection {
    async fn candidate(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        point: LogPoint,
    ) -> Result<Option<SealedRecoveryAnchor>, FencedRestoreError> {
        if point.position < self.base.position
            || !matches_history(local, snapshot, point, self.base.position).await?
        {
            return Ok(None);
        }
        let digest = archived::extend_retained(log, local, point, &[], self.prefix.clone()).await?;
        Ok(digest.map(|digest| SealedRecoveryAnchor { point, digest }))
    }
}

async fn select(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    reclaimed: Option<&ReclaimedSelection>,
) -> Result<Option<SealedRecoveryAnchor>, FencedRestoreError> {
    let position = local.commit_index().await;
    let durable = log
        .load_recovery_checkpoint()
        .await
        .map_err(ReplError::from)?;
    let mut candidates = [
        snapshot.head().sealed_recovery_anchor.as_deref().cloned(),
        durable.map(|saved| SealedRecoveryAnchor {
            point: saved.point,
            digest: saved.digest,
        }),
    ];
    candidates.sort_by_key(|saved| Reverse(saved.as_ref().map(|saved| saved.point.position)));
    for saved in candidates
        .into_iter()
        .flatten()
        .filter(|saved| saved.point.position >= position)
    {
        if matches_candidate(log, local, snapshot, reclaimed, &saved).await? {
            return Ok(Some(saved));
        }
    }
    if position == LogPosition(0) {
        return Ok(None);
    }
    let point = local
        .point_at(position)
        .await
        .ok_or(FencedRestoreError::Anchor(LogPoint {
            position,
            epoch: Epoch(0),
        }))?;
    if let Some(reclaimed) = reclaimed {
        return reclaimed
            .candidate(log, local, snapshot, point)
            .await?
            .map(Some)
            .ok_or(FencedRestoreError::Anchor(point));
    }
    capture(log, local, snapshot, point).await
}

async fn matches_candidate(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    reclaimed: Option<&ReclaimedSelection>,
    saved: &SealedRecoveryAnchor,
) -> Result<bool, FencedRestoreError> {
    if let Some(reclaimed) = reclaimed {
        return Ok(reclaimed
            .candidate(log, local, snapshot, saved.point)
            .await?
            .as_ref()
            == Some(saved));
    }
    Ok(
        matches_history(local, snapshot, saved.point, LogPosition(0)).await?
            && journal_digest(log, snapshot.head(), saved.point, &[], None).await?
                == Some(saved.digest),
    )
}

async fn verify_selection(
    log: &impl LogDevice,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    prepared: &PreparedCheckpoint,
    remaining_slots: &mut u64,
) -> Result<(), FencedRestoreError> {
    let Some(selected) = &prepared.anchor else {
        return Ok(());
    };
    if prepared.attachment.is_none() {
        verify_durable_with_budget(log, local, snapshot, Some(selected), None).await?;
    }
    if let Some(pinned) = snapshot.head().sealed_recovery_anchor.as_deref()
        && pinned.point.position <= selected.point.position
        && pinned != selected
    {
        verify_durable_with_budget(log, local, snapshot, Some(pinned), Some(remaining_slots))
            .await?;
    }
    Ok(())
}

async fn persist(
    log: &impl LogDevice,
    prepared: &PreparedCheckpoint,
) -> Result<(), FencedRestoreError> {
    let Some(anchor) = &prepared.anchor else {
        return Ok(());
    };
    let checkpoint = LogRecoveryCheckpoint {
        point: anchor.point,
        digest: anchor.digest,
    };
    let result = if let Some(attachment) = &prepared.attachment {
        log.save_recovery_checkpoint_with_replay_anchor(
            attachment,
            prepared.promised_epoch,
            checkpoint,
        )
        .await
    } else {
        log.save_recovery_checkpoint(checkpoint).await
    };
    result.map_err(|error| match error {
        LogError::ReplayAnchorChanged => ReplError::ReplayAnchorChanged,
        error => error.into(),
    })?;
    Ok(())
}
