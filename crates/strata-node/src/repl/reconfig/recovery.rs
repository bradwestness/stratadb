//! Local fencing and successor construction for owner recovery.

use std::{collections::BTreeMap, num::NonZeroU64};

use strata_substrate::{Env, Epoch};

use crate::coord::{A5ArchiveMode, CoordError, PartitionHead};
use crate::repl::quorum_recovery::{
    local_reclaimed_quorum_witness, probe_current_peers, reconcile_prev_quorum_if_needed,
};
use crate::repl::{PartitionOwner, ReplError, staged_authority};

use super::EpochHeadTransition;

impl PartitionOwner {
    async fn verify_restart_witness<E: Env>(
        &self,
        env: &E,
        proposed: &PartitionHead,
    ) -> Result<(), ReplError> {
        if !self.local_replica.has_reclaimed_owner_startup().await {
            if self.head.degraded && self.local_replica.replay_base().await.position.0 != 0 {
                return Err(ReplError::InvalidRequest(
                    "legacy A5 restart requires a verified reclaimed journal prefix".into(),
                ));
            }
            return if self.head.activated {
                self.require_restart_barrier().await
            } else {
                Ok(())
            };
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        if self.head.degraded {
            self.local_replica
                .verified_owner_replay_cut(log, env.clock(), &self.head)
                .await?;
        }
        let prior = proposed.prev_quorum.as_ref();
        let Some(epoch) = self
            .head
            .activated
            .then_some(self.head.epoch)
            .or_else(|| prior.map(|prior| prior.epoch))
        else {
            return Ok(());
        };
        if prior.is_none_or(|prior| prior.replicas.contains(&self.node_id))
            && local_reclaimed_quorum_witness(env, log, &self.head, &self.local_replica, epoch)
                .await?
        {
            return Ok(());
        }
        if !self.head.activated {
            // Fence peers at the already-published epoch to recover a prior
            // witness. A failed probe leaves the pending claim in place.
            return Box::pin(self.recover_pending_quorum(env, log)).await;
        }
        Err(ReplError::InvalidRequest(format!(
            "reclaimed owner cannot witness prior quorum epoch {} before restart",
            epoch.0
        )))
    }

    async fn recover_pending_quorum<E: Env>(&self, env: &E, log: &E::Log) -> Result<(), ReplError> {
        let probed = probe_current_peers(
            env,
            log,
            &self.head,
            &self.local_replica,
            &self.peer_ids(),
            self.commit_index,
            &mut BTreeMap::new(),
        )
        .await?;
        reconcile_prev_quorum_if_needed(
            env,
            log,
            &self.node_id,
            &self.head,
            &self.local_replica,
            &probed,
        )
        .await?;
        Ok(())
    }

    pub(in crate::repl) async fn prepare_recovery_epoch<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<(), ReplError> {
        let restart_stamp = self.restart_boot(env);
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
                self.require_same_boot_barrier(env, log).await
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

    pub(in crate::repl) fn restart_boot<E: Env>(&self, env: &E) -> Option<NonZeroU64> {
        env.local_node_epoch(&self.node_id).filter(|epoch| {
            if self.head.activated {
                epoch.get() != self.head.owner_node_epoch
            } else {
                self.head.owner_node_epoch != 0
                    && epoch.get() > self.head.owner_node_epoch
                    && !self.head.sealed_recovery_required
            }
        })
    }

    async fn fence_recovery_epoch(
        &mut self,
        log: &impl strata_substrate::LogDevice,
    ) -> Result<(), ReplError> {
        let promised_epoch = self.local_replica.fence_epoch(log, self.head.epoch).await?;
        if promised_epoch > self.head.epoch {
            self.step_down();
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

    async fn require_same_boot_barrier<E: Env>(
        &self,
        env: &E,
        log: &E::Log,
    ) -> Result<(), ReplError> {
        let retained = self.require_restart_barrier().await;
        if retained.is_ok() {
            return retained;
        }
        let base = self.local_replica.replay_base().await;
        if let Some(barrier) = self.head.covered_staged_activation_barrier(base) {
            let archive = self
                .staged_archive
                .as_ref()
                .ok_or(ReplError::StagedArchiveRequired {
                    epoch: self.head.epoch,
                })?;
            return self
                .protect_reclaimed_staged_archive(env, archive, barrier, base)
                .await;
        }
        if self.head.degraded
            && self.head.a5_archive_mode() == A5ArchiveMode::Legacy
            && !self.head.sealed_recovery_required
            && self.head.shared_a5_since_epoch.is_none()
            && local_reclaimed_quorum_witness(
                env,
                log,
                &self.head,
                &self.local_replica,
                self.head.epoch,
            )
            .await?
        {
            return Ok(());
        }
        retained
    }

    pub(super) async fn build_restart_head<E: Env>(
        &self,
        env: &E,
        node_epoch: NonZeroU64,
        nonce: u64,
    ) -> Result<PartitionHead, ReplError> {
        let next = if self.head.activated {
            self.head.next_restart_owner(node_epoch, nonce)?
        } else {
            self.head
                .next_restart_unactivated_owner(node_epoch, nonce)?
        };
        self.verify_restart_witness(env, &next).await?;
        if self.head.activated && self.head.degraded {
            self.verify_recovery_authority(env).await?;
        }
        Ok(next)
    }
}
