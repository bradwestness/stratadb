//! Local fencing and successor construction for owner recovery.

use std::num::NonZeroU64;

use strata_substrate::{Env, Epoch};

use crate::coord::{CoordError, PartitionHead};
use crate::repl::{PartitionOwner, ReplError, staged_authority};

use super::EpochHeadTransition;

impl PartitionOwner {
    pub(in crate::repl) async fn prepare_recovery_epoch<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<(), ReplError> {
        let restart_stamp = env.local_node_epoch(&self.node_id).filter(|epoch| {
            if self.head.activated {
                epoch.get() != self.head.owner_node_epoch
            } else {
                self.head.owner_node_epoch != 0
                    && epoch.get() > self.head.owner_node_epoch
                    && !self.head.sealed_recovery_required
            }
        });
        let target = match restart_stamp {
            Some(_) => Some(Epoch(self.head.epoch.0.saturating_add(1))),
            None => (!self.head.activated).then_some(self.head.epoch),
        };
        if restart_stamp.is_some() && self.head.requires_protected_a5_recovery() {
            return Err(CoordError::SealedRecoveryRequired {
                epoch: self.head.epoch,
            }
            .into());
        }
        if let Some(queue) = self.protected_staged_queue().filter(|_| self.head.degraded) {
            let boot =
                env.local_node_epoch(&self.node_id)
                    .ok_or(ReplError::ActivationIncarnation {
                        epoch: self.head.epoch,
                    })?;
            staged_authority::verify_admission(env, queue, &self.head, &self.node_id, boot, target)
                .await?;
        }
        self.fence_recovery_epoch(log).await?;
        let Some(node_epoch) = restart_stamp else {
            return if self.head.activated {
                self.require_restart_barrier().await
            } else {
                Ok(())
            };
        };
        let committed = self
            .try_epoch_reconfig_head(env, EpochHeadTransition::Restart(node_epoch), |_| async {})
            .await?;
        if !committed {
            return Err(CoordError::EpochConflict {
                current: self.head.epoch,
                current_owner: self.head.owner.clone(),
            }
            .into());
        }
        self.fence_recovery_epoch(log).await
    }

    async fn fence_recovery_epoch(
        &mut self,
        log: &impl strata_substrate::LogDevice,
    ) -> Result<(), ReplError> {
        let promised_epoch = self.local_replica.fence_epoch(log, self.head.epoch).await?;
        if promised_epoch > self.head.epoch {
            self.stepped_down = true;
            return Err(ReplError::Fenced { promised_epoch });
        }
        Ok(())
    }

    async fn require_restart_barrier(&self) -> Result<(), ReplError> {
        if !self
            .local_replica
            .has_intact_barrier_for_epoch(self.head.epoch)
            .await
        {
            return Err(ReplError::InvalidRequest(format!(
                "cannot resume already-activated epoch {} without activation barrier in log",
                self.head.epoch.0
            )));
        }
        Ok(())
    }

    pub(super) async fn build_restart_head<E: Env>(
        &self,
        env: &E,
        node_epoch: NonZeroU64,
        nonce: u64,
    ) -> Result<PartitionHead, ReplError> {
        if !self.head.activated {
            return Ok(self
                .head
                .next_restart_unactivated_owner(node_epoch, nonce)?);
        }
        let next = self.head.next_restart_owner(node_epoch, nonce)?;
        self.require_restart_barrier().await?;
        if self.head.degraded {
            self.verify_recovery_authority(env).await?;
        }
        Ok(next)
    }
}
