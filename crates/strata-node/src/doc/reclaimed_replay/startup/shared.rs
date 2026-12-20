//! Pre-boot evidence for reclaimed shared A5 nodes entering protected recovery.

use strata_substrate::{LogEntry, LogPoint, SharedPrimaryStore, VersionToken};

use crate::archive::{CheckpointRetentionPolicy, TakeoverSnapshot};
use crate::coord::PartitionHead;
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{LogRecord, ReplError, ReplicaState, verify_startup_claim_checkpoint};

use super::{
    DocumentReplayContext, METADATA_READ_TIMEOUT, ReclaimedJournalStartup, ReclaimedReplayError,
    StartupTarget, entry_at, protected_successor_promise, verify_head,
};

impl ReclaimedJournalStartup {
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
        let Some(proof) = Self::prepare_at_head(env, replica, Some(node_id), record).await? else {
            return Ok(None);
        };
        let scope = super::startup_scope(&proof.head)?;
        let context = DocumentReplayContext::from_base(&proof.anchor.base, &scope)?;
        if proof.head.activated {
            local_barrier_witness(replica, &proof.head, &context).await?;
        }
        verify_archived_cut(
            env,
            replica,
            &proof.head,
            &proof.token,
            &context,
            Some(retention),
        )
        .await?;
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
    verify_archived_cut(env, replica, head, token, context, Some(retention)).await?;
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

pub(super) async fn verify_archived_cut<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
    retention: Option<&CheckpointRetentionPolicy>,
) -> Result<(), DocError> {
    let cut = context
        .sealed_recovery_anchor()
        .ok_or(ReclaimedReplayError::Invalid(
            "shared A5 startup requires a reclaimed journal checkpoint",
        ))?;
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let readback = ArchiveReadback::new(env.primary_store(), env.clock(), METADATA_READ_TIMEOUT);
    let snapshot = TakeoverSnapshot::from_claim(&readback, head.clone(), token.clone())
        .with_checkpoint_retention(retention);
    let verified = verify_startup_claim_checkpoint(log, replica, &snapshot, &cut, &cut).await;
    verify_head(env, head, token).await?;
    Ok(verified.map_err(ReclaimedReplayError::StartupSealedCheckpoint)?)
}
