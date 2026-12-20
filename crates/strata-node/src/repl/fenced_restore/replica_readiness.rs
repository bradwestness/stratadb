//! Local epoch, witness, and journal checks for claim and restore.

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::archive::TakeoverSnapshot;
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::recovery_anchor;
use crate::repl::replica_replay::confirmed_anchor;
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
    pub(in crate::repl) fn require_legacy_coverage(
        &self,
        uploaded: LogPosition,
    ) -> Result<(), FencedRestoreError> {
        if let Some(attachment) = &self.attachment
            && uploaded < attachment.base.point.position
        {
            return Err(FencedRestoreError::IncompleteLegacyCoverage(
                attachment.base.point.position,
            ));
        }
        Ok(())
    }

    pub(in crate::repl) fn verify_attachment(&self, log: &impl LogDevice) -> Result<(), ReplError> {
        if self.attachment.is_some() && confirmed_anchor(log)? != self.attachment {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(())
    }

    pub(in crate::repl) fn verify_activation_attachment(
        &self,
        log: &impl LogDevice,
        epoch: Epoch,
    ) -> Result<(), ReplError> {
        if let Some(expected) = &self.attachment
            && log.with_promised_replay_anchor(epoch, |anchor| anchor.as_ref() == Some(expected))?
                != Some(true)
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Ok(())
    }

    pub(in crate::repl) async fn verify_activation_barrier(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        barrier: &LogEntry,
    ) -> Result<(), FencedRestoreError> {
        self.verify_attachment(log)?;
        local
            .verify_sealed_replay_tip(log, barrier, self.attachment.as_ref())
            .await?;
        self.verify_activation_attachment(log, barrier.epoch)?;
        Ok(())
    }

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
        self.fence_epoch(log, local, target).await?;
        self.verify_claim_replica(log, local, target).await?;
        self.verify_checkpoint(log, local, snapshot, anchor, true)
            .await?;
        verify_claim_anchor(local, self.anchor).await?;
        self.verify_attachment(log).map_err(Into::into)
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
        self.fence_epoch(log, local, target).await?;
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
        let mut budget = self.canonical_reads.lock().await;
        // The successor inherits the pin and rechecks it using this same budget.
        let allowance = budget.checkpoint_allowance(reserve_recheck);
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
        if let (Some(allowance), Some(remaining)) = (allowance, remaining) {
            budget.charge_checkpoint(reserve_recheck, allowance - remaining);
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
        if let Some(pin) = snapshot.head().sealed_recovery_anchor.as_deref()
            && pin.point == self.anchor
        {
            self.verify_attachment(log)?;
            return Ok(pin.clone());
        }
        let mut budget = self.canonical_reads.lock().await;
        let remaining_slots = budget
            .remaining
            .as_mut()
            .ok_or(FencedRestoreError::InvalidTakeover)?;
        self.verify_attachment(log)?;
        let result = recovery_anchor::capture_reclaimed(
            log,
            local,
            snapshot,
            base,
            self.anchor,
            remaining_slots,
        )
        .await;
        self.verify_attachment(log)?;
        result
    }
    async fn fence_epoch(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        target: Epoch,
    ) -> Result<(), FencedRestoreError> {
        self.verify_attachment(log)?;
        let promised_epoch = local
            .fence_epoch_for_replay(log, target, self.attachment.as_ref())
            .await?;
        if promised_epoch != target {
            return Err(ReplError::Fenced { promised_epoch }.into());
        }
        self.verify_attachment(log).map_err(Into::into)
    }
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
