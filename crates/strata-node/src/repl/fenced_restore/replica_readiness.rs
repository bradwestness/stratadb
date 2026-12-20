//! Local epoch, witness, and journal checks for claim and restore.

use strata_substrate::{Epoch, LogDevice, LogPoint, LogPosition, ObjectStore};

use crate::archive::TakeoverSnapshot;
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::recovery_anchor;
use crate::repl::{ReplError, ReplicaState};

use super::{FencedRestoreError, VerifiedPrefix};

pub(super) async fn verify_claim_anchor(
    local: &ReplicaState,
    anchor: LogPoint,
) -> Result<(), FencedRestoreError> {
    if anchor.position < local.commit_index().await
        || local.point_at(anchor.position).await != Some(anchor)
    {
        return Err(FencedRestoreError::Anchor(anchor));
    }
    Ok(())
}

impl VerifiedPrefix {
    /// A claim is prepared against the committed boundary it observed before the transfer.
    /// Recheck it after fencing so a later commit requires a fresh claim preparation.
    pub(in crate::repl) async fn fence_claim_checkpoint(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        target: Epoch,
        anchor: Option<&SealedRecoveryAnchor>,
    ) -> Result<(), FencedRestoreError> {
        fence_replica_epoch(log, local, target).await?;
        self.verify_claim_replica(log, local, target).await?;
        self.verify_checkpoint(log, local, snapshot, anchor, true)
            .await?;
        verify_claim_anchor(local, self.anchor).await
    }

    pub(super) async fn verify_claim_replica(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        target: Epoch,
    ) -> Result<(), FencedRestoreError> {
        verify_replica_witness(log, target, self.through).await?;
        verify_claim_anchor(local, self.anchor).await
    }

    pub(super) async fn fence_replica(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        target: Epoch,
    ) -> Result<(), FencedRestoreError> {
        fence_replica_epoch(log, local, target).await?;
        verify_replica_witness(log, target, self.through).await?;
        local
            .verify_replay_committed_overlap(log, self.anchor, self.through, &self.entries)
            .await
    }

    pub(in crate::repl) async fn fence_checkpoint(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        target: Epoch,
        anchor: Option<&SealedRecoveryAnchor>,
    ) -> Result<(), FencedRestoreError> {
        self.fence_replica(log, local, target).await?;
        self.verify_checkpoint(log, local, snapshot, anchor, false)
            .await
    }

    async fn verify_checkpoint(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        anchor: Option<&SealedRecoveryAnchor>,
        reserve_recheck: bool,
    ) -> Result<(), FencedRestoreError> {
        local
            .verify_retained_replay_prefix(log, self.anchor)
            .await?;
        let mut budget = self.checkpoint_slots.lock().await;
        // The successor inherits the pin and rechecks it using this same budget.
        let allowance = budget.map(|slots| if reserve_recheck { slots / 2 } else { slots });
        let mut remaining = allowance;
        let result = async {
            recovery_anchor::verify_durable_with_budget(
                log,
                local,
                snapshot,
                anchor,
                remaining.as_mut(),
            )
            .await?;
            recovery_anchor::verify_pinned(
                log,
                local,
                snapshot,
                anchor,
                self.through,
                &self.entries,
                remaining.as_mut(),
            )
            .await
        }
        .await;
        if let (Some(budget), Some(allowance), Some(remaining)) =
            (budget.as_mut(), allowance, remaining)
        {
            *budget -= allowance - remaining;
        }
        result
    }

    pub(in crate::repl) async fn capture_reclaimed_checkpoint(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        base: LogPoint,
    ) -> Result<SealedRecoveryAnchor, FencedRestoreError> {
        let mut budget = self.checkpoint_slots.lock().await;
        let remaining_slots = budget.as_mut().ok_or(FencedRestoreError::InvalidTakeover)?;
        recovery_anchor::capture_reclaimed(log, local, snapshot, base, self.anchor, remaining_slots)
            .await
    }
}

async fn fence_replica_epoch(
    log: &impl LogDevice,
    local: &ReplicaState,
    target: Epoch,
) -> Result<(), FencedRestoreError> {
    let promised_epoch = local.fence_epoch(log, target).await?;
    if promised_epoch != target {
        return Err(ReplError::Fenced { promised_epoch }.into());
    }
    Ok(())
}

async fn verify_replica_witness(
    log: &impl LogDevice,
    target: Epoch,
    through: LogPoint,
) -> Result<(), FencedRestoreError> {
    let Some(meta) = log.load_meta().await.map_err(ReplError::from)? else {
        return Ok(());
    };
    if meta.promised_epoch > target {
        return Err(ReplError::Fenced {
            promised_epoch: meta.promised_epoch,
        }
        .into());
    }
    let required = meta.min_witness_point;
    // Replay ends in the last activated epoch. The pinned history proves
    // every intervening epoch abandoned, so a position-1 floor from any
    // of those epochs or the selected claim can only guard catch-up.
    let retry_floor = required.position == LogPosition(1)
        && through.epoch < required.epoch
        && required.epoch <= target;
    if !retry_floor && (through.position < required.position || through.epoch < required.epoch) {
        return Err(FencedRestoreError::Witness(required));
    }
    Ok(())
}
