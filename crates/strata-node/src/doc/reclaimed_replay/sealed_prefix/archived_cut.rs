//! Verifies the protected archive and serving fold before local journal reclamation.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{Env, Epoch, LogPoint, LogReplayAnchor, ObjectPath, SharedPrimaryStore};

use crate::archive::{CheckpointRetentionPolicy, TakeoverSnapshot};
use crate::coord::{ArchivedJournalCutBoundary, RetentionClass};
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{
    ArchiveTrimRange, JournalCutOwner, PartitionOwner, verify_archived_trim_prefix,
    verify_legacy_archive_startup,
};

use super::{
    DocumentReplayContext, ReclaimedReplayError, SEALED_DIGEST_BYTES, SealedRecoveryCut,
    TrimWitness, startup,
};

enum ArchivedCutPolicy<'a> {
    Legacy(BTreeMap<Epoch, BTreeSet<RetentionClass>>),
    Quorum(Option<&'a CheckpointRetentionPolicy>),
    Staged(&'a CheckpointRetentionPolicy),
    Shared(&'a CheckpointRetentionPolicy),
}

struct CutArchiveCoverage<'a> {
    historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    retention: Option<&'a CheckpointRetentionPolicy>,
    retained_barrier: Option<LogPoint>,
    staged_barrier: Option<LogPoint>,
}

impl CutArchiveCoverage<'_> {
    fn legacy(historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>) -> Self {
        Self {
            historical_classes,
            retention: None,
            retained_barrier: None,
            staged_barrier: None,
        }
    }
}

impl<'a> ArchivedCutPolicy<'a> {
    async fn coverage(
        self,
        context: &DocumentReplayContext,
        owner: &JournalCutOwner,
    ) -> Result<CutArchiveCoverage<'a>, DocError> {
        match self {
            Self::Legacy(historical_classes) => {
                startup::owner::verify_reclaimed_owner_mode(owner.head())?;
                Ok(CutArchiveCoverage::legacy(historical_classes))
            }
            Self::Quorum(retention) => {
                context.verify_quorum_cut_barrier(owner).await?;
                let head = owner.head();
                if !retention.map_or(head.shared_a5_since_epoch.is_none(), |policy| {
                    policy.protects(head.retention_class)
                }) {
                    return Err(ReclaimedReplayError::Invalid(
                        "quorum journal cut requires protection for the head retention class",
                    )
                    .into());
                }
                Ok(CutArchiveCoverage {
                    retention,
                    ..CutArchiveCoverage::legacy(BTreeMap::new())
                })
            }
            Self::Staged(retention) => {
                let barrier = context.verify_staged_cut_barrier(owner, retention)?;
                Ok(CutArchiveCoverage {
                    historical_classes: retention.historical_classes().clone(),
                    retention: Some(retention),
                    retained_barrier: None,
                    staged_barrier: Some(barrier),
                })
            }
            Self::Shared(retention) => {
                let barrier = context.verify_shared_cut_barrier(owner, retention).await?;
                Ok(CutArchiveCoverage {
                    historical_classes: retention.historical_classes().clone(),
                    retention: Some(retention),
                    retained_barrier: Some(barrier),
                    staged_barrier: None,
                })
            }
        }
    }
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
        self.capture_cut_with_policy(
            &mut owner.clone(),
            env,
            ArchivedCutPolicy::Legacy(historical_classes),
        )
        .await
        .map(|(cut, _)| cut)
    }

    /// Verifies an earlier cut for a quorum owner whose current barrier remains committed.
    /// The removed prefix must match the existing legacy uploads used by degraded recovery.
    /// The publisher must hold the exact owner authority and object versions through the local cut.
    pub async fn capture_quorum_archived_cut<E: SharedPrimaryStore>(
        self,
        owner: &mut JournalCutOwner,
        env: &E,
    ) -> Result<SealedRecoveryCut, DocError> {
        self.capture_quorum_archived_cut_with_retention(owner, env, None)
            .await
    }

    /// Verifies a quorum cut against the configured protected archive classes when supplied.
    /// Legacy and staged quorum owners still require published legacy A5 bytes for an offline-peer
    /// shrink; shared-only quorum owners rely on the protected archive and check surviving legacy
    /// uploads without requiring legacy coverage through the cut.
    /// When the proof binds a quorum tip, publication must check that tip in journal writer order.
    pub async fn capture_quorum_archived_cut_with_retention<E: SharedPrimaryStore>(
        self,
        owner: &mut JournalCutOwner,
        env: &E,
        retention: Option<&CheckpointRetentionPolicy>,
    ) -> Result<SealedRecoveryCut, DocError> {
        let mut candidate = owner.clone();
        candidate.allow_acknowledgement_advance = false;
        let (cut, _) = self
            .capture_cut_with_policy(&mut candidate, env, ArchivedCutPolicy::Quorum(retention))
            .await?;
        candidate.bind_verified_pin(&cut.context, &cut.journal_anchor);
        *owner = candidate;
        Ok(cut)
    }

    /// Verifies a shared A5 journal cut that retains the current activation barrier.
    /// The caller must keep the exact owner authority and live journal attachment through publication.
    pub async fn capture_shared_archived_cut<E: SharedPrimaryStore>(
        self,
        owner: &JournalCutOwner,
        env: &E,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<SealedRecoveryCut, DocError> {
        self.capture_cut_with_policy(
            &mut owner.clone(),
            env,
            ArchivedCutPolicy::Shared(retention),
        )
        .await
        .map(|(cut, _)| cut)
    }

    /// Verifies a cut through the current staged A5 activation barrier.
    /// The protected archive must contain the exact barrier and cut, and the
    /// attached uploader must already cover the cut. Publication requires the
    /// exact captured head, queue and journal attachment.
    /// Use the uploader's environment for admission and a readback view of that
    /// environment's journal and primary store for the proof.
    pub async fn capture_staged_archived_cut<E: SharedPrimaryStore>(
        self,
        owner: &mut JournalCutOwner,
        uploader_env: &impl Env,
        readback: &E,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<SealedRecoveryCut, DocError> {
        let mut candidate = owner.clone();
        candidate.allow_acknowledgement_advance = false;
        candidate
            .verify_staged_cut_queue(uploader_env, self.base)
            .await?;
        let (cut, _) = self
            .capture_cut_with_policy(
                &mut candidate,
                readback,
                ArchivedCutPolicy::Staged(retention),
            )
            .await?;
        candidate.bind_verified_pin(&cut.context, &cut.journal_anchor);
        *owner = candidate;
        Ok(cut)
    }

    /// Verifies a shared A5 cut while accepting acknowledgement-only head advances during the scan.
    /// On success, the capture is rebound to the exact head covered by the verified suffix.
    /// The optional live gap marks where the active uploader can append after the pin.
    pub async fn capture_shared_cut_following_acknowledgements<E: SharedPrimaryStore>(
        self,
        owner: &mut JournalCutOwner,
        env: &E,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<(SealedRecoveryCut, Option<ObjectPath>), DocError> {
        let mut candidate = owner.clone();
        candidate.allow_acknowledgement_advance = true;
        let result = self
            .capture_cut_with_policy(&mut candidate, env, ArchivedCutPolicy::Shared(retention))
            .await?;
        *owner = candidate;
        Ok(result)
    }

    async fn capture_cut_with_policy<E: SharedPrimaryStore>(
        self,
        owner: &mut JournalCutOwner,
        env: &E,
        policy: ArchivedCutPolicy<'_>,
    ) -> Result<(SealedRecoveryCut, Option<ObjectPath>), DocError> {
        let log = self.capture_log(owner, env)?;
        owner.replica.sync_promised_epoch(log).await?;
        let anchor = self.observe_prefix(owner, env, log).await?;
        let (digest, live_gap) = match self.archived_digest(owner, env, log, &anchor, policy).await
        {
            Ok((digest, witness, gap)) => (Ok((digest, Some(witness))), gap),
            Err(error) => (Err(error), None),
        };
        let cut = self.finish_prefix(owner, env, log, anchor, digest).await?;
        Ok((cut, live_gap))
    }

    async fn archived_digest<E: SharedPrimaryStore>(
        &self,
        owner: &mut JournalCutOwner,
        env: &E,
        log: &E::Log,
        anchor: &LogReplayAnchor,
        policy: ArchivedCutPolicy<'_>,
    ) -> Result<([u8; SEALED_DIGEST_BYTES], TrimWitness, Option<ObjectPath>), DocError> {
        let head = owner.head();
        let token = &owner.token;
        let replica = &owner.replica;
        let quorum = matches!(policy, ArchivedCutPolicy::Quorum(_));
        let coverage = policy.coverage(self, owner).await?;
        if !head.degraded && !quorum {
            return Err(ReclaimedReplayError::TrimQuorumOwner.into());
        }
        let previous = self.previous_cut(anchor)?;
        self.verify_expiration(log, replica, head.epoch, owner.committed)
            .await?;
        startup::verify_cut_tables(env, self).await?;
        let exact_token = (!owner.allow_acknowledgement_advance).then_some(token);
        let serving =
            startup::owner::verify_serving_fold(env, replica, head, exact_token, self).await?;
        let mut witness = self.verify_trim_witness(owner, env, log, serving).await?;
        let store = ArchiveReadback::new(
            env.primary_store(),
            env.clock(),
            startup::METADATA_READ_TIMEOUT,
        );
        let snapshot = TakeoverSnapshot::from_claim(&store, head.clone(), token.clone())
            .with_checkpoint_retention(coverage.retention)
            .with_acknowledgement_advance(owner.allow_acknowledgement_advance);
        let verified = verify_archived_trim_prefix(
            log,
            replica,
            &snapshot,
            previous.as_ref(),
            ArchiveTrimRange {
                staged_barrier: coverage.staged_barrier,
                ..ArchiveTrimRange::new(
                    self.base,
                    coverage.retained_barrier.map_or(witness.point, |barrier| {
                        std::cmp::max_by_key(barrier, witness.point, |point| point.position)
                    }),
                )
            },
            coverage.historical_classes,
        )
        .await
        .map_err(ReclaimedReplayError::TrimArchive)?;
        if coverage.retained_barrier.is_none() && head.shared_a5_since_epoch.is_none() {
            verify_legacy_archive_startup(
                env,
                head,
                self.base,
                None,
                Some(verified.digest),
                startup::METADATA_READ_TIMEOUT,
            )
            .await?;
        } else if coverage.retained_barrier.is_some() {
            owner.bind_shared_cut_head(verified.observed.0, verified.observed.1)?;
        }
        owner.verified_quorum_tip = verified.quorum_tip;
        witness.staged_barrier = coverage.staged_barrier;
        Ok((verified.digest, witness, verified.live_gap))
    }

    async fn verify_quorum_cut_barrier(&self, owner: &JournalCutOwner) -> Result<(), DocError> {
        let head = owner.head();
        let retained = head
            .quorum_journal_cut_barrier()
            .filter(|&barrier| self.base.position < barrier && barrier <= owner.committed);
        if retained.is_some()
            && owner.replica.barrier_position_for_epoch(head.epoch).await == retained
            && owner.replica.has_intact_barrier_for_epoch(head.epoch).await
        {
            return Ok(());
        }
        Err(ReclaimedReplayError::Invalid(
            "quorum journal reclamation requires its retained activation barrier",
        )
        .into())
    }

    fn verify_staged_cut_barrier(
        &self,
        owner: &JournalCutOwner,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<LogPoint, DocError> {
        let head = owner.head();
        startup::owner::verify_reclaimed_owner_mode(head)?;
        let barrier = head
            .covered_staged_activation_barrier(self.base)
            .filter(|_| retention.protects(head.retention_class))
            .ok_or(ReclaimedReplayError::Invalid(
                "staged A5 journal cut requires a protected current activation barrier",
            ))?;
        Ok(barrier)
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
