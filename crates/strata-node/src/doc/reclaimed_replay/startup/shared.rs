//! Pre-boot evidence for reclaimed shared A5 nodes entering protected recovery.

use strata_substrate::{LogEntry, LogPoint, SharedPrimaryStore, VersionToken};

use crate::archive::TakeoverSnapshot;
use crate::coord::PartitionHead;
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{LogRecord, ReplError, ReplicaState, verify_startup_claim_checkpoint};

use super::{
    DocumentReplayContext, METADATA_READ_TIMEOUT, ReclaimedJournalStartup, ReclaimedReplayError,
    StartupTarget, entry_at, protected_successor_promise, verify_head,
};

impl ReclaimedJournalStartup {
    /// Verifies the protected cut and retained activation barrier of an active shared A5 owner.
    /// The caller must hold the journal exclusively and enter protected takeover after boot.
    pub async fn prepare_active_shared_owner_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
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
            StartupTarget::ActivatedSharedA5(successor),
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
            StartupTarget::SharedA5Standby(successor),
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
    let barrier = entry_at(replica, point)
        .await
        .filter(|entry| {
            LogRecord::decode(&entry.payload)
                .is_ok_and(|record| record == LogRecord::Barrier { epoch: point.epoch })
        })
        .ok_or_else(absent)?;
    verify_archived_cut(env, replica, head, token, context).await?;
    Ok(barrier)
}

pub(super) async fn verify_archived_cut<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
) -> Result<(), DocError> {
    let cut = context
        .sealed_recovery_anchor()
        .ok_or(ReclaimedReplayError::Invalid(
            "shared A5 startup requires a reclaimed journal checkpoint",
        ))?;
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let readback = ArchiveReadback::new(env.primary_store(), env.clock(), METADATA_READ_TIMEOUT);
    let snapshot = TakeoverSnapshot::from_claim(&readback, head.clone(), token.clone());
    let verified = verify_startup_claim_checkpoint(log, replica, &snapshot, &cut, &cut).await;
    verify_head(env, head, token).await?;
    Ok(verified.map_err(ReclaimedReplayError::StartupSealedCheckpoint)?)
}
