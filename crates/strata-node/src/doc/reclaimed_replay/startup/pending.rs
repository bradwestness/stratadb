//! Admission for the next boot of an interrupted sealed claimant.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{Epoch, LogEntry, LogPoint, SharedPrimaryStore, VersionToken};

use crate::archive::TakeoverSnapshot;
use crate::coord::{PartitionHead, RetentionClass};
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{
    ReplError, ReplicaState, inspect_startup_claim_checkpoint, verify_startup_claim_checkpoint,
};

use super::{
    DocumentReplayContext, METADATA_READ_TIMEOUT, ReclaimedJournalStartup, ReclaimedReplayError,
    StartupTarget, activation_witness, entry_at, protected_successor_promise, verify_head,
    verify_pinned_fold, witness,
};

impl ReclaimedJournalStartup {
    /// Prepares proof for a local sealed claimant whose new boot must abandon the pending epoch.
    /// The caller must hold the journal exclusively and configure protected takeover.
    pub async fn prepare_pending_sealed_owner_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
    ) -> Result<Option<Self>, DocError> {
        Self::prepare_pending_sealed_owner_with_classes(
            env,
            replica,
            node_id,
            record,
            &BTreeMap::new(),
        )
        .await
    }

    /// Prepares an interrupted sealed claimant using configured historical stream classes.
    pub async fn prepare_pending_sealed_owner_with_classes<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        historical_classes: &BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner != node_id || !head.sealed_recovery_required {
            return Err(
                ReclaimedReplayError::Invalid("startup requires a local sealed claim").into(),
            );
        }
        let successor = protected_successor_promise(head)?;
        Self::prepare_target_at_head(
            env,
            replica,
            StartupTarget::PendingSealedOwner(successor, historical_classes),
            record,
        )
        .await
    }
}

pub(super) async fn startup_witness<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
    expiration: &LogEntry,
    historical_classes: &BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<(LogEntry, bool), DocError> {
    let witness = match checkpoint_witness(env, replica, head, token, context, historical_classes)
        .await?
    {
        Some(entry) => entry,
        None if head.uses_shared_a5() => expiration_witness(env, replica, head, context).await?,
        None => {
            return witness::startup_witness(env, replica, head, token, context, expiration, None)
                .await;
        }
    };
    Ok((witness, false))
}

async fn checkpoint_witness<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
    historical_classes: &BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<Option<LogEntry>, DocError> {
    let cut = context
        .sealed_recovery_anchor()
        .ok_or(ReclaimedReplayError::Invalid(
            "pending sealed owner requires a reclaimed journal checkpoint",
        ))?;
    let Some(pin) = head.sealed_recovery_anchor.as_deref().filter(|pin| {
        head.uses_shared_a5() || pin.point.position >= context.expiration_entry.position
    }) else {
        if head.uses_shared_a5() {
            return Err(ReclaimedReplayError::StartupCommitProof(context.expiration_entry).into());
        }
        return Ok(None);
    };
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let readback = ArchiveReadback::new(env.primary_store(), env.clock(), METADATA_READ_TIMEOUT);
    let snapshot = TakeoverSnapshot::from_claim(&readback, head.clone(), token.clone());
    let verified =
        async {
            if head.uses_shared_a5() {
                let replay = inspect_startup_claim_checkpoint(log, replica, &snapshot, &cut, pin)
                    .await
                    .map_err(ReclaimedReplayError::StartupSealedCheckpoint)?;
                if let Some(replay) = replay {
                    let witness = expiration_witness(env, replica, head, context).await?;
                    let floor = LogPoint {
                        position: witness.position,
                        epoch: witness.epoch,
                    };
                    replay
                        .verify(log, replica, &snapshot, pin, floor, historical_classes)
                        .await
                        .map_err(ReclaimedReplayError::StartupSealedCheckpoint)?;
                    return Ok(Some(witness));
                }
            } else {
                verify_startup_claim_checkpoint(log, replica, &snapshot, &cut, pin)
                    .await
                    .map_err(ReclaimedReplayError::StartupSealedCheckpoint)?;
            }
            if pin.point.position < context.expiration_entry.position {
                return Ok(None);
            }
            let entry = entry_at(replica, pin.point).await.ok_or(
                ReclaimedReplayError::StartupCommitProof(context.expiration_entry),
            )?;
            witness::with_pinned_fold(env, replica, head, context, entry)
                .await
                .map(Some)
        }
        .await;
    // A concurrent head update invalidates both a verified result and an error
    // from the old archive streams. The installer rechecks again under the replica lock.
    verify_head(env, head, token).await?;
    verified
}

async fn expiration_witness<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    context: &DocumentReplayContext,
) -> Result<LogEntry, DocError> {
    // The inherited checkpoint may provide no local proof of the expiration commit.
    if let Some(fold) = context.expiration_fold {
        return verify_pinned_fold(env, replica, head, context, fold).await;
    }
    activation_witness(env, replica, head, context.expiration_entry)
        .await?
        .ok_or_else(|| ReclaimedReplayError::StartupCommitProof(context.expiration_entry).into())
}
