//! Local epoch, witness, and journal checks for claim and restore.

use strata_substrate::{Epoch, LogDevice, LogPoint, LogPosition};

use crate::coord::PartitionHead;
use crate::coord::head::SealedRecoveryAnchor;
use crate::repl::recovery_anchor;
use crate::repl::{ReplError, ReplicaState};

use super::{FencedRestoreError, VerifiedPrefix};

pub(super) async fn verify_restore_replica(
    log: &impl LogDevice,
    local: &ReplicaState,
    target: Epoch,
    anchor: LogPoint,
    through: LogPoint,
) -> Result<(), FencedRestoreError> {
    if let Some(meta) = log.load_meta().await.map_err(ReplError::from)? {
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
        if !retry_floor && (through.position < required.position || through.epoch < required.epoch)
        {
            return Err(FencedRestoreError::Witness(required));
        }
    }
    verify_local_anchor(local, anchor).await
}

pub(super) async fn verify_local_anchor(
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

#[derive(Clone, Copy)]
pub(in crate::repl) struct ReplicaReadiness {
    pub anchor: LogPoint,
    pub through: LogPoint,
}

impl VerifiedPrefix {
    pub(in crate::repl) async fn fence_checkpoint(
        &self,
        log: &impl LogDevice,
        local: &ReplicaState,
        head: &PartitionHead,
        target: Epoch,
        anchor: Option<&SealedRecoveryAnchor>,
    ) -> Result<(), FencedRestoreError> {
        self.readiness().fence(log, local, target).await?;
        recovery_anchor::verify_durable(log, local, head, anchor).await?;
        recovery_anchor::verify_pinned(log, head, anchor, self.through, &self.entries).await
    }
}

impl ReplicaReadiness {
    pub async fn fence(
        self,
        log: &impl LogDevice,
        local: &ReplicaState,
        target: Epoch,
    ) -> Result<(), FencedRestoreError> {
        fence_replica_epoch(log, local, target).await?;
        verify_restore_replica(log, local, target, self.anchor, self.through).await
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
