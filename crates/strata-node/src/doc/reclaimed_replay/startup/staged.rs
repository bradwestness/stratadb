//! Verifies an active staged A5 owner's reclaimed activation barrier before boot.

use strata_substrate::{SharedPrimaryStore, VersionToken};

use crate::archive::CheckpointRetentionPolicy;
use crate::coord::PartitionHead;
use crate::doc::DocError;
use crate::repl::ReplicaState;

use super::archived::{ArchivedCutEvidence, verify_archived_cut};
use super::{DocumentReplayContext, ReclaimedJournalStartup, ReclaimedReplayError, startup_scope};

impl ReclaimedJournalStartup {
    /// Verifies the protected archive when the local replay base covers an active staged barrier.
    /// The caller must configure continuous archive protection and hold the journal exclusively.
    pub async fn prepare_staged_owner_with_archived_barrier<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner != node_id || !retention.protects(head.retention_class) {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed staged startup requires a local owner with a protected archive",
            )
            .into());
        }
        let Some(mut proof) = Self::prepare_at_head(env, replica, Some(node_id), record).await?
        else {
            return Ok(None);
        };
        let Some(barrier) = proof
            .head
            .covered_staged_activation_barrier(proof.anchor.base.point)
        else {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed staged startup requires its archived activation barrier",
            )
            .into());
        };
        let context =
            DocumentReplayContext::from_base(&proof.anchor.base, &startup_scope(&proof.head)?)?;
        verify_archived_cut(
            env,
            replica,
            &proof.head,
            &proof.token,
            &context,
            Some(retention),
            ArchivedCutEvidence::Owner(Some(barrier)),
        )
        .await?;
        proof.verified_staged_barrier = Some(barrier);
        Ok(Some(proof))
    }
}
