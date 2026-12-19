//! Prepares an activation barrier and publishes it after durability checks.

use strata_substrate::{Env, LogPoint, LogPosition, VersionToken};

use crate::coord::takeover::confirm_takeover_fence;
use crate::coord::{PartitionHead, load_head};

use super::super::degraded_recovery::recover_degraded_segments;
use super::super::quorum_recovery::{
    activate_head_record, ensure_epoch_barrier, reconcile_prev_quorum_if_needed,
    require_activation_incarnation,
};
use super::{PartitionOwner, ReplError};

pub(super) struct PreparedActivation {
    head_token: VersionToken,
    barrier: LogPoint,
    recovered_commit: LogPosition,
}

impl PartitionOwner {
    /// Returns whether this controller staged the barrier for this exact
    /// activation head before its CAS outcome became ambiguous.
    #[must_use]
    pub fn attempted_staged_activation(&self, head: &PartitionHead) -> bool {
        self.ambiguous_activation
            .as_ref()
            .is_some_and(|proposal| &proposal.head == head)
    }

    pub(super) fn discard_unconfirmed_activation_uploads(&mut self) {
        if (self.prepared_activation.is_some() || self.ambiguous_activation.is_some())
            && !self.attempted_staged_activation(&self.head)
        {
            self.prepared_activation = None;
            self.ambiguous_activation = None;
            self.degraded_uploaded_pos = self.degraded_committed_uploaded_pos;
        }
    }

    /// Checks the recovered head and local promise after document replay.
    pub(crate) async fn verify_recovered_authority<E: Env>(
        &mut self,
        env: &E,
    ) -> Result<(), ReplError> {
        let (head, token) = load_head(env.primary_store(), &self.head.partition_id).await?;
        if head != self.head || token != self.head_token {
            return self.map_fenced(Err(ReplError::Fenced {
                promised_epoch: head.epoch.max(self.head.epoch),
            }));
        }
        self.require_ready_not_fenced(env).await
    }

    pub(super) async fn activate_unactivated<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<Option<LogPosition>, ReplError> {
        require_activation_incarnation(env, &self.node_id, &self.head)?;
        if self.head.is_pending_shared_regrow_fallback() {
            self.verify_pending_shared_regrow_prefix(env, log).await?;
        }
        let prepared = self.prepared_activation(env, log).await?;
        let barrier_pos = prepared.barrier.position;
        let recovered_commit = prepared.recovered_commit;
        // Keep the verified recovery state while staging can time out or retry.
        if self.head.degraded && self.staged_archive.is_some() {
            self.prepared_activation = Some(prepared);
        }
        let stage_scope = self.stage_activation(env, barrier_pos).await?;
        let cas_res = activate_head_record(
            env,
            &self.node_id,
            &mut self.head,
            &mut self.head_token,
            barrier_pos,
            stage_scope,
            &mut self.ambiguous_activation,
        )
        .await;
        self.map_fenced(cas_res)?;
        self.require_staged_archive_mode()?;
        self.prepared_activation = None;
        self.ambiguous_activation = None;
        // An activation conflict can adopt a head whose durable A5 prefix extends
        // past this attempt's barrier. Recovery must verify that prefix before serving.
        if stage_scope.is_some() && self.head.acknowledged_a5_position() > Some(barrier_pos) {
            return Ok(None);
        }
        self.finish_activation(barrier_pos, recovered_commit).await;
        Ok(Some(barrier_pos))
    }

    async fn prepared_activation<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<PreparedActivation, ReplError> {
        if let Some(prepared) = self.prepared_activation.take() {
            // Recovery has reloaded the head and synchronized the durable promise.
            // I4 prevents replacement of this barrier or its prefix in the same epoch.
            if prepared.head_token == self.head_token
                && self.local_replica.last_point().await == prepared.barrier
            {
                return Ok(prepared);
            }
            self.degraded_uploaded_pos = self.degraded_committed_uploaded_pos;
        }

        let peers = self.peer_ids();
        let recovered_commit = self.recover_activation_prefix(env, log, &peers).await?;
        let barrier_res =
            ensure_epoch_barrier(env.primary_store(), log, &self.head, &self.local_replica).await;
        let barrier_pos = self.map_fenced(barrier_res)?;
        self.replicate_all_peers(env, &peers, barrier_pos).await?;
        Ok(PreparedActivation {
            head_token: self.head_token.clone(),
            barrier: LogPoint {
                epoch: self.head.epoch,
                position: barrier_pos,
            },
            recovered_commit,
        })
    }

    async fn recover_activation_prefix<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        peers: &[String],
    ) -> Result<LogPosition, ReplError> {
        let probed = self.probe_and_reconcile_peers(env, log, peers).await?;
        let probed_tip = self.local_replica.last_point().await;
        let mut recovered_commit = probed.commit_index;

        if self.head.degraded {
            let res = self.verify_recovery_authority(env).await;
            self.map_fenced(res)?;
        }
        confirm_takeover_fence(env.primary_store(), &self.head).await?;
        if self.head.shared_a5_since_epoch.is_none() {
            let res = recover_degraded_segments(
                env,
                log,
                &self.head,
                &self.local_replica,
                self.store_check(),
            )
            .await;
            let degraded_res = self.map_fenced(res)?;
            recovered_commit = recovered_commit.max(degraded_res.recovered_pos);
            self.degraded_uploaded_pos = self
                .degraded_uploaded_pos
                .max(degraded_res.verified_uploaded_pos);
        }

        let prev_res = reconcile_prev_quorum_if_needed(
            env,
            log,
            &self.node_id,
            &self.head,
            &self.local_replica,
            &probed,
        )
        .await;
        let prev_commit = self.map_fenced(prev_res)?;
        recovered_commit = recovered_commit.max(prev_commit);

        if !probed.skipped_peers.is_empty() && self.local_replica.last_point().await != probed_tip {
            let retried = self
                .probe_and_reconcile_peers(env, log, &probed.skipped_peers)
                .await?;
            recovered_commit = recovered_commit.max(retried.commit_index);
        }

        Ok(recovered_commit)
    }
}
