//! Pre-boot evidence for reclaimed shared A5 nodes entering protected recovery.

use strata_substrate::{LogEntry, LogPoint, SharedPrimaryStore, VersionToken};

use crate::archive::CheckpointRetentionPolicy;
use crate::coord::PartitionHead;
use crate::doc::DocError;
use crate::repl::{LogRecord, ReplicaState};

use super::archived::{ArchivedCutEvidence, verify_archived_cut};
use super::{
    DocumentReplayContext, ReclaimedJournalStartup, ReclaimedReplayError, StartupTarget, entry_at,
    protected_successor_promise,
};

impl ReclaimedJournalStartup {
    /// Verifies a shared A5 owner's earlier cut and retained quorum barrier for an ordinary restart.
    /// The caller must provide the configured protected retention policy.
    pub async fn prepare_shared_quorum_owner_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner != node_id || !retention.protects(head.retention_class) {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed shared quorum startup requires a local owner with protected retention",
            )
            .into());
        }
        let Some(mut proof) = Self::prepare_at_head(env, replica, Some(node_id), record).await?
        else {
            return Ok(None);
        };
        let base = proof.anchor.base.point;
        let missing = || {
            ReclaimedReplayError::Invalid(
                "reclaimed shared quorum startup requires its retained activation barrier",
            )
        };
        let epoch = proof
            .head
            .shared_quorum_replay_epoch(base)
            .ok_or_else(missing)?;
        let barrier = proof
            .published_barrier(env, epoch)
            .await?
            .filter(|point| point.position > base.position)
            .ok_or_else(missing)?;
        let entry = entry_at(replica, barrier).await.ok_or_else(missing)?;
        if !LogRecord::decode(&entry.payload)
            .is_ok_and(|record| record == LogRecord::Barrier { epoch })
        {
            return Err(missing().into());
        }
        proof
            .verify_shared_quorum_cut(env, replica, retention)
            .await?;
        proof.verified_shared_quorum_barrier = Some(barrier);
        Ok(Some(proof))
    }

    /// Verifies a shared A5 quorum replica's cut and independent local commit evidence.
    pub async fn prepare_shared_quorum_replica_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        record: (PartitionHead, VersionToken),
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.degraded
            || head.sealed_recovery_required
            || head.shared_a5_since_epoch.is_none()
            || !retention.protects(head.retention_class)
        {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed shared quorum replica startup requires a protected shared quorum",
            )
            .into());
        }
        let Some(proof) = Self::prepare_at_head(env, replica, None, record).await? else {
            return Ok(None);
        };
        proof
            .verify_shared_quorum_cut(env, replica, retention)
            .await?;
        Ok(Some(proof))
    }

    async fn verify_shared_quorum_cut<E: SharedPrimaryStore>(
        &self,
        env: &E,
        replica: &ReplicaState,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<(), DocError> {
        let scope = super::startup_scope(&self.head)?;
        let context = DocumentReplayContext::from_base(&self.anchor.base, &scope)?;
        verify_archived_cut(
            env,
            replica,
            &self.head,
            &self.token,
            &context,
            Some(retention),
            ArchivedCutEvidence::Standby,
        )
        .await
    }

    /// Verifies the archived cut before restarting an ordinary owner for shared A5 cutover.
    /// The caller must configure continuous archive protection and hold the journal exclusively.
    pub async fn prepare_shared_cutover_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner != node_id
            || !head.degraded
            || head.shared_a5_since_epoch.is_some()
            || head.sealed_recovery_required
            || head.prev_quorum.is_some()
        {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed cutover requires a local degraded owner with ordinary recovery",
            )
            .into());
        }
        let Some(mut proof) = Self::prepare_at_head(env, replica, Some(node_id), record).await?
        else {
            return Ok(None);
        };
        let scope = super::startup_scope(&proof.head)?;
        let context = DocumentReplayContext::from_base(&proof.anchor.base, &scope)?;
        let archived_barrier = proof
            .head
            .covered_staged_activation_barrier(context.cut_point());
        if proof.head.activated && archived_barrier.is_none() {
            local_barrier_witness(replica, &proof.head, &context).await?;
        }
        verify_archived_cut(
            env,
            replica,
            &proof.head,
            &proof.token,
            &context,
            Some(retention),
            ArchivedCutEvidence::Owner(archived_barrier),
        )
        .await?;
        proof.verified_staged_barrier = archived_barrier;
        Ok(Some(proof))
    }

    /// Verifies the protected cut and retained activation barrier of an active shared A5 owner.
    /// The caller must hold the journal exclusively and enter protected takeover after boot.
    pub async fn prepare_active_shared_owner_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner != node_id || !head.activated || !head.uses_shared_a5() {
            return Err(ReclaimedReplayError::Invalid(
                "startup requires a local activated shared A5 owner",
            )
            .into());
        }
        let successor = protected_successor_promise(head)?;
        Self::prepare_target_at_head(
            env,
            replica,
            StartupTarget::ActivatedSharedA5(successor, retention),
            record,
        )
        .await
    }

    /// Verifies a shared A5 standby's archived cut and independent local commit evidence.
    /// The caller must hold the journal exclusively and configure protected takeover.
    pub async fn prepare_shared_standby_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
    ) -> Result<Option<Self>, DocError> {
        Self::prepare_shared_standby(env, replica, node_id, record, None).await
    }

    /// Verifies a shared A5 standby using the retention policy of its protected takeover.
    pub async fn prepare_shared_standby_with_retention<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        Self::prepare_shared_standby(env, replica, node_id, record, Some(retention)).await
    }

    async fn prepare_shared_standby<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        retention: Option<&CheckpointRetentionPolicy>,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner == node_id || !head.uses_shared_a5() || !head.requires_protected_a5_recovery()
        {
            return Err(ReclaimedReplayError::Invalid(
                "startup requires a standby for a protected shared A5 head",
            )
            .into());
        }
        let successor = protected_successor_promise(head)?;
        Self::prepare_target_at_head(
            env,
            replica,
            StartupTarget::SharedA5Standby(successor, retention),
            record,
        )
        .await
    }
}

pub(super) async fn barrier_witness<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
    retention: &CheckpointRetentionPolicy,
) -> Result<LogEntry, DocError> {
    let barrier = local_barrier_witness(replica, head, context).await?;
    verify_archived_cut(
        env,
        replica,
        head,
        token,
        context,
        Some(retention),
        ArchivedCutEvidence::Owner(None),
    )
    .await?;
    Ok(barrier)
}

async fn local_barrier_witness(
    replica: &ReplicaState,
    head: &PartitionHead,
    context: &DocumentReplayContext,
) -> Result<LogEntry, DocError> {
    let absent = || ReclaimedReplayError::StartupCommitProof(context.expiration_entry);
    let position = head
        .owner_history
        .get(&head.epoch.0)
        .and_then(|entry| entry.first_position)
        .filter(|position| *position > context.cut_point().position)
        .ok_or_else(absent)?;
    if position < context.expiration_entry.position && context.expiration_fold.is_none() {
        return Err(absent().into());
    }
    let point = LogPoint {
        position,
        epoch: head.epoch,
    };
    Ok(entry_at(replica, point)
        .await
        .filter(|entry| {
            LogRecord::decode(&entry.payload)
                .is_ok_and(|record| record == LogRecord::Barrier { epoch: point.epoch })
        })
        .ok_or_else(absent)?)
}
