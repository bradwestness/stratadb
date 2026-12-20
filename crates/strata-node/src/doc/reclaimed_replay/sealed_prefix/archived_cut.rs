//! Verifies the protected archive and serving fold before local journal reclamation.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{Epoch, LogPoint, LogReplayAnchor, SharedPrimaryStore};

use crate::archive::{CheckpointRetentionPolicy, TakeoverSnapshot};
use crate::coord::{ArchivedJournalCutBoundary, RetentionClass};
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{
    JournalCutOwner, PartitionOwner, verify_archived_trim_prefix, verify_legacy_archive_startup,
};

use super::{
    DocumentReplayContext, ReclaimedReplayError, SEALED_DIGEST_BYTES, SealedRecoveryCut,
    TrimWitness, startup,
};

enum ArchivedCutPolicy<'a> {
    Legacy(BTreeMap<Epoch, BTreeSet<RetentionClass>>),
    Shared(&'a CheckpointRetentionPolicy),
}

impl DocumentReplayContext {
    /// Verifies the exact-cut fold, restart evidence for retry expiration, and published archive bytes.
    /// A reclaimed journal must still carry a verified digest for its previous cut.
    /// Its retained entries must match the complete published transcript through the new cut.
    /// The cut must fit protected replay's read budget. A retained published barrier or a
    /// pinned immutable fold proves the expiration commit after the serving fold advances.
    /// Supply the historical retention classes used by protected takeover.
    /// The caller also checks deployment-specific owner startup admission before reclamation.
    /// Publication must still recheck head authority and the live journal attachment.
    /// Quorum owners must keep the full journal available for automatic shrink.
    /// Owners with a staged archive queue or a published receipt requirement must keep
    /// their current activation barrier in the journal.
    /// The local replica retains evidence for the exact context so it can adopt a live trim.
    pub async fn capture_archived_recovery_prefix<E: SharedPrimaryStore>(
        self,
        owner: &PartitionOwner,
        env: &E,
        historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    ) -> Result<SealedRecoveryCut, DocError> {
        self.capture_archived_cut(&owner.capture_journal_cut_owner(), env, historical_classes)
            .await
    }

    /// Verifies an archive-backed cut using a captured owner and committed prefix.
    /// The publisher rechecks the current head and live journal before publication.
    pub async fn capture_archived_cut<E: SharedPrimaryStore>(
        self,
        owner: &JournalCutOwner,
        env: &E,
        historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    ) -> Result<SealedRecoveryCut, DocError> {
        self.capture_cut_with_policy(owner, env, ArchivedCutPolicy::Legacy(historical_classes))
            .await
    }

    /// Verifies a shared A5 journal cut that retains the current activation barrier.
    /// The caller must keep the exact owner authority and live journal attachment through publication.
    pub async fn capture_shared_archived_cut<E: SharedPrimaryStore>(
        self,
        owner: &JournalCutOwner,
        env: &E,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<SealedRecoveryCut, DocError> {
        self.capture_cut_with_policy(owner, env, ArchivedCutPolicy::Shared(retention))
            .await
    }

    async fn capture_cut_with_policy<E: SharedPrimaryStore>(
        self,
        owner: &JournalCutOwner,
        env: &E,
        policy: ArchivedCutPolicy<'_>,
    ) -> Result<SealedRecoveryCut, DocError> {
        let log = self.capture_log(owner, env)?;
        owner.replica.sync_promised_epoch(log).await?;
        let anchor = self.observe_prefix(owner, env, log).await?;
        let digest = self.archived_digest(owner, env, log, &anchor, policy).await;
        self.finish_prefix(
            owner,
            env,
            log,
            anchor,
            digest.map(|(digest, witness)| (digest, Some(witness))),
        )
        .await
    }

    async fn archived_digest<E: SharedPrimaryStore>(
        &self,
        owner: &JournalCutOwner,
        env: &E,
        log: &E::Log,
        anchor: &LogReplayAnchor,
        policy: ArchivedCutPolicy<'_>,
    ) -> Result<([u8; SEALED_DIGEST_BYTES], TrimWitness), DocError> {
        let head = owner.head();
        let token = &owner.token;
        let replica = &owner.replica;
        let (historical_classes, retention, barrier) = match policy {
            ArchivedCutPolicy::Legacy(classes) => {
                startup::owner::verify_reclaimed_owner_mode(head)?;
                (classes, None, None)
            }
            ArchivedCutPolicy::Shared(retention) => {
                let barrier = self.verify_shared_cut_barrier(owner, retention).await?;
                (
                    retention.historical_classes().clone(),
                    Some(retention),
                    Some(barrier),
                )
            }
        };
        if !head.degraded {
            return Err(ReclaimedReplayError::TrimQuorumOwner.into());
        }
        let previous = self.previous_cut(anchor)?;
        self.verify_expiration(log, replica, head.epoch, owner.committed)
            .await?;
        startup::verify_cut_tables(env, self).await?;
        let exact_token = (!owner.allow_acknowledgement_advance).then_some(token);
        let serving =
            startup::owner::verify_serving_fold(env, replica, head, exact_token, self).await?;
        let witness = self.verify_trim_witness(owner, env, log, serving).await?;
        let store = ArchiveReadback::new(
            env.primary_store(),
            env.clock(),
            startup::METADATA_READ_TIMEOUT,
        );
        let snapshot = TakeoverSnapshot::from_claim(&store, head.clone(), token.clone())
            .with_checkpoint_retention(retention)
            .with_acknowledgement_advance(owner.allow_acknowledgement_advance);
        let digest = verify_archived_trim_prefix(
            log,
            replica,
            &snapshot,
            previous.as_ref(),
            self.base,
            barrier.map_or(witness.point, |barrier| {
                std::cmp::max_by_key(barrier, witness.point, |point| point.position)
            }),
            historical_classes,
        )
        .await
        .map_err(ReclaimedReplayError::TrimArchive)?;
        if retention.is_none() {
            verify_legacy_archive_startup(
                env,
                head,
                self.base,
                None,
                Some(digest),
                startup::METADATA_READ_TIMEOUT,
            )
            .await?;
        }
        Ok((digest, witness))
    }

    async fn verify_shared_cut_barrier(
        &self,
        owner: &JournalCutOwner,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<LogPoint, ReclaimedReplayError> {
        let head = owner.head();
        if let Some(ArchivedJournalCutBoundary::BeforeBarrier(barrier)) =
            head.local_journal_cut_boundary()
            && head.uses_shared_a5()
            && retention.protects(head.retention_class)
            && self.base.position < barrier
            && owner.replica.barrier_position_for_epoch(head.epoch).await == Some(barrier)
        {
            return Ok(LogPoint {
                position: barrier,
                epoch: head.epoch,
            });
        }
        Err(ReclaimedReplayError::Invalid(
            "shared A5 journal cut requires a protected owner and its retained activation barrier",
        ))
    }
}
