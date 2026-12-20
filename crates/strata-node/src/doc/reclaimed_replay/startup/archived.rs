//! Checks that the protected archive reproduces the exact local replay base.

use strata_substrate::{LogPoint, SharedPrimaryStore, VersionToken};

use crate::archive::{CheckpointRetentionPolicy, TakeoverSnapshot};
use crate::coord::PartitionHead;
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{
    ReplError, ReplicaState, verify_startup_claim_checkpoint, verify_startup_protected_cut,
};

use super::{DocumentReplayContext, METADATA_READ_TIMEOUT, ReclaimedReplayError, verify_head};

pub(super) enum ArchivedCutEvidence {
    Owner(Option<LogPoint>),
    Standby,
}

pub(super) async fn verify_archived_cut<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
    retention: Option<&CheckpointRetentionPolicy>,
    evidence: ArchivedCutEvidence,
) -> Result<(), DocError> {
    let cut = context
        .sealed_recovery_anchor()
        .ok_or(ReclaimedReplayError::Invalid(
            "protected A5 startup requires a reclaimed journal checkpoint",
        ))?;
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let readback = ArchiveReadback::new(env.primary_store(), env.clock(), METADATA_READ_TIMEOUT);
    let snapshot = TakeoverSnapshot::from_claim(&readback, head.clone(), token.clone())
        .with_checkpoint_retention(retention);
    let verified = match (evidence, retention) {
        (ArchivedCutEvidence::Owner(barrier), _) => {
            verify_startup_protected_cut(log, replica, &snapshot, &cut, barrier).await
        }
        (ArchivedCutEvidence::Standby, Some(_)) => {
            verify_startup_protected_cut(log, replica, &snapshot, &cut, None).await
        }
        (ArchivedCutEvidence::Standby, None) => {
            verify_startup_claim_checkpoint(log, replica, &snapshot, &cut, &cut).await
        }
    };
    verify_head(env, head, token).await?;
    Ok(verified.map_err(ReclaimedReplayError::StartupSealedCheckpoint)?)
}
