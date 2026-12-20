//! Verifies reclaimed cuts for staged A5 owners before boot.

use strata_substrate::{LogPoint, SharedPrimaryStore, VersionToken};

use crate::archive::CheckpointRetentionPolicy;
use crate::coord::{A5ArchiveMode, PartitionHead};
use crate::doc::DocError;
use crate::repl::ReplicaState;

use super::archived::{ArchivedCutEvidence, verify_archived_cut};
use super::{DocumentReplayContext, ReclaimedJournalStartup, ReclaimedReplayError, startup_scope};

impl ReclaimedJournalStartup {
    /// Verifies a staged startup cut using protected retention or legacy coverage for older cuts.
    /// Ordinary owner installation checks the serving fold and retained barrier.
    pub async fn prepare_staged_owner_with_local_suffix<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner != node_id
            || (head.degraded && head.activated && head.a5_archive_mode() != A5ArchiveMode::Staged)
            || !retention.protects(head.retention_class)
        {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed staged startup requires a local quorum, pending RF1, or staged RF1 owner with protected retention",
            )
            .into());
        }
        let Some(proof) = Self::prepare_at_head(env, replica, Some(node_id), record).await? else {
            return Ok(None);
        };
        proof
            .verify_staged_owner_prefix(env, replica, retention, None)
            .await?;
        Ok(Some(proof))
    }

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
        proof
            .verify_staged_owner_prefix(env, replica, retention, Some(barrier))
            .await?;
        proof.verified_staged_barrier = Some(barrier);
        Ok(Some(proof))
    }

    pub(super) async fn verify_staged_owner_prefix<E: SharedPrimaryStore>(
        &self,
        env: &E,
        replica: &ReplicaState,
        retention: &CheckpointRetentionPolicy,
        barrier: Option<LogPoint>,
    ) -> Result<(), DocError> {
        let context =
            DocumentReplayContext::from_base(&self.anchor.base, &startup_scope(&self.head)?)?;
        if barrier.is_some() || context.sealed_prefix_digest.is_some() {
            verify_archived_cut(
                env,
                replica,
                &self.head,
                &self.token,
                &context,
                Some(retention),
                ArchivedCutEvidence::Owner(barrier),
            )
            .await?;
        }
        // RF1 installation and covered regrow barriers already check legacy coverage.
        // Quorum startup with a retained barrier checks it here before resuming uploads.
        if barrier.is_none() && !self.head.degraded {
            super::owner::verify_legacy_archive(env, &self.head, &context, None).await?;
        }
        Ok(())
    }
}
