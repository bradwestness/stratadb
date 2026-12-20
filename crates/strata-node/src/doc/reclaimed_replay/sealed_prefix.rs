//! Captures a sealed recovery digest before the journal discards its prefix.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{
    Env, Epoch, LogDevice, LogPoint, LogReplayAnchor, SharedPrimaryStore, VersionToken,
};

use crate::archive::TakeoverSnapshot;
use crate::coord::{CoordError, RetentionClass, head::SealedRecoveryAnchor};
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::replica::ArchiveBarrierGuard;
use crate::repl::{
    ArchiveCommitProof, JournalCutOwner, PartitionOwner, ReplError, VerifiedLiveCut,
    journal_digest, verify_archived_trim_prefix, verify_legacy_archive_startup,
};

use super::startup::owner::VerifiedServingFold;
use super::{
    ArchivedJournalCut, DocumentReplayContext, ExpirationFold, HEADER_BYTES, ReclaimedReplayError,
    SEALED_DIGEST_BYTES, scope_at_head, startup,
};

/// Provisional digest evidence bound to an observed head and journal incarnation.
#[derive(Debug)]
pub struct SealedRecoveryCut {
    context: DocumentReplayContext,
    head_token: VersionToken,
    journal_anchor: LogReplayAnchor,
    barrier_guard: Option<ArchiveBarrierGuard>,
}

struct TrimWitness {
    point: LogPoint,
    expiration_fold: Option<ExpirationFold>,
}

impl JournalCutOwner {
    /// Loads the exact replay context of a cut already pinned by this owner and boot.
    /// The caller still verifies the archive and retained journal before reclaiming it.
    pub async fn pinned_replay_for_cut(
        &self,
        env: &impl Env,
        cut: LogPoint,
    ) -> Result<Option<DocumentReplayContext>, DocError> {
        let head = self.head();
        let Some(reference) = head.archived_journal_cut() else {
            return Ok(None);
        };
        let scope = scope_at_head(head)?;
        let pinned = ArchivedJournalCut::load(env.primary_store(), &scope, reference)
            .await
            .map_err(CoordError::from)
            .map_err(ReplError::from)?;
        let (owner, boot, epoch) = pinned.owner();
        if owner != head.owner || boot.get() != head.owner_node_epoch || epoch != head.epoch {
            return Ok(None);
        }
        let context = pinned
            .replay_context(&scope)
            .map_err(CoordError::from)
            .map_err(ReplError::from)?;
        Ok((context.base == cut).then_some(context))
    }
}

impl SealedRecoveryCut {
    /// Returns the context when the planner supplies the current head token and
    /// a live anchor from the journal that owns its trim plan.
    ///
    /// The planner supplies archive and retention evidence for checks outside the capture
    /// and ensures head authority and journal history stay valid through publication.
    /// This comparison cannot establish freshness of a supplied observation or
    /// reserve authority to publish a cut.
    ///
    /// # Errors
    /// Returns an error if the head or anchor differs, or the cut now covers a staged barrier.
    pub fn into_context(
        self,
        head_token: &VersionToken,
        journal_anchor: &LogReplayAnchor,
    ) -> Result<DocumentReplayContext, ReclaimedReplayError> {
        if &self.head_token != head_token || &self.journal_anchor != journal_anchor {
            return Err(ReclaimedReplayError::Invalid(
                "sealed recovery capture does not match the trim authority",
            ));
        }
        if self.barrier_guard.is_some_and(|guard| !guard.release_cut()) {
            return Err(ReclaimedReplayError::Invalid(
                "journal cut must retain the staged A5 activation barrier",
            ));
        }
        Ok(self.context)
    }

    /// Releases a live cut and clears its attempt's evidence if the attachment changed.
    pub fn into_live_context(
        self,
        owner: &JournalCutOwner,
        journal_anchor: &LogReplayAnchor,
    ) -> Result<DocumentReplayContext, ReclaimedReplayError> {
        let released = self.into_context(owner.head_token(), journal_anchor);
        if released.is_err() {
            owner.discard_unpublished_cut();
        }
        released
    }
}

impl DocumentReplayContext {
    /// Captures the committed journal bytes used by sealed recovery.
    ///
    /// The capture is read-only. The journal must still expose its complete
    /// prefix, be bound to the partition, and provide a guarded replay anchor.
    ///
    /// # Errors
    /// Returns an error if the committed prefix, journal scope, or guarded
    /// replay anchor fails verification, or head readback differs from the owner.
    pub async fn capture_sealed_recovery_prefix<E: Env>(
        self,
        owner: &PartitionOwner,
        env: &E,
    ) -> Result<SealedRecoveryCut, DocError> {
        let owner = owner.capture_journal_cut_owner();
        let log = self.capture_log(&owner, env)?;
        let anchor = self.observe_prefix(&owner, env, log).await?;
        let digest = self.complete_digest(&owner, log, &anchor).await;
        self.finish_prefix(
            &owner,
            env,
            log,
            anchor,
            digest.map(|digest| (digest, None)),
        )
        .await
    }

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
        let log = self.capture_log(owner, env)?;
        owner.replica.sync_promised_epoch(log).await?;
        let anchor = self.observe_prefix(owner, env, log).await?;
        let digest = self
            .archived_digest(owner, env, log, &anchor, historical_classes)
            .await;
        self.finish_prefix(
            owner,
            env,
            log,
            anchor,
            digest.map(|(digest, witness)| (digest, Some(witness))),
        )
        .await
    }

    async fn complete_digest(
        &self,
        owner: &JournalCutOwner,
        log: &impl LogDevice,
        anchor: &LogReplayAnchor,
    ) -> Result<[u8; SEALED_DIGEST_BYTES], DocError> {
        if anchor.base.point != LogPoint::default() {
            return Err(ReclaimedReplayError::Invalid(
                "sealed recovery capture requires the complete journal prefix",
            )
            .into());
        }
        journal_digest(log, owner.head(), self.base, &[], Some(&owner.replica))
            .await?
            .ok_or_else(|| {
                ReclaimedReplayError::Invalid(
                    "sealed recovery prefix does not match the committed journal",
                )
                .into()
            })
    }

    async fn archived_digest<E: SharedPrimaryStore>(
        &self,
        owner: &JournalCutOwner,
        env: &E,
        log: &E::Log,
        anchor: &LogReplayAnchor,
        historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    ) -> Result<([u8; SEALED_DIGEST_BYTES], TrimWitness), DocError> {
        let head = owner.head();
        let token = &owner.token;
        let replica = &owner.replica;
        startup::owner::verify_reclaimed_owner_mode(head)?;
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
            .with_acknowledgement_advance(owner.allow_acknowledgement_advance);
        let digest = verify_archived_trim_prefix(
            log,
            replica,
            &snapshot,
            previous.as_ref(),
            self.base,
            witness.point,
            historical_classes,
        )
        .await
        .map_err(ReclaimedReplayError::TrimArchive)?;
        verify_legacy_archive_startup(
            env,
            head,
            self.base,
            None,
            Some(digest),
            startup::METADATA_READ_TIMEOUT,
        )
        .await?;
        Ok((digest, witness))
    }

    async fn verify_trim_witness(
        &self,
        owner: &JournalCutOwner,
        env: &impl SharedPrimaryStore,
        log: &impl LogDevice,
        serving: VerifiedServingFold,
    ) -> Result<TrimWitness, DocError> {
        let missing = || ReclaimedReplayError::TrimExpirationBarrier(self.expiration_entry);
        let (entry, expiration_fold) = if let Some(fold) = self.expiration_fold {
            (
                startup::verify_pinned_fold(env, &owner.replica, owner.head(), self, fold).await?,
                Some(fold),
            )
        } else {
            self.select_trim_witness(owner, env, serving).await?
        };
        if entry.position > owner.committed
            || log
                .read(entry.position, 1)
                .await
                .map_err(ReplError::from)?
                .first()
                != Some(&entry)
        {
            return Err(missing().into());
        }
        Ok(TrimWitness {
            point: LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            },
            expiration_fold,
        })
    }

    async fn select_trim_witness(
        &self,
        owner: &JournalCutOwner,
        env: &impl SharedPrimaryStore,
        serving: VerifiedServingFold,
    ) -> Result<(strata_substrate::LogEntry, Option<ExpirationFold>), DocError> {
        let missing = || ReclaimedReplayError::TrimExpirationBarrier(self.expiration_entry);
        let barrier =
            startup::activation_witness(env, &owner.replica, owner.head(), self.expiration_entry)
                .await?;
        if let Some(barrier) = barrier {
            Ok((barrier, None))
        } else {
            let applied = serving
                .applied
                .filter(|suffix| {
                    suffix.entry.position >= self.expiration_entry.position
                        && suffix.entry.epoch >= self.expiration_entry.epoch
                })
                .ok_or_else(missing)?;
            let fold = ExpirationFold {
                checkpoint: serving.checkpoint.ok_or_else(missing)?,
                suffix_digest: applied.digest,
            };
            Ok((applied.entry, Some(fold)))
        }
    }

    fn previous_cut(
        &self,
        anchor: &LogReplayAnchor,
    ) -> Result<Option<SealedRecoveryAnchor>, ReclaimedReplayError> {
        if anchor.base.point == LogPoint::default() {
            return Ok(None);
        }
        if self.base.position <= anchor.base.point.position {
            return Err(ReclaimedReplayError::Invalid(
                "new cut must advance the journal base",
            ));
        }
        Self::from_base(&anchor.base, &self.scope)?
            .sealed_recovery_anchor()
            .map(Some)
            .ok_or(ReclaimedReplayError::Invalid(
                "previous cut requires a sealed checkpoint",
            ))
    }

    async fn observe_prefix<E: Env>(
        &self,
        owner: &JournalCutOwner,
        env: &E,
        log: &E::Log,
    ) -> Result<LogReplayAnchor, DocError> {
        let anchor = with_confirmed_prefix(owner, log, self.base, std::convert::identity).await?;
        verify_cut_head(env, owner).await?;
        Ok(anchor)
    }

    async fn finish_prefix<E: Env>(
        mut self,
        owner: &JournalCutOwner,
        env: &E,
        log: &E::Log,
        anchor: LogReplayAnchor,
        digest: Result<([u8; SEALED_DIGEST_BYTES], Option<TrimWitness>), DocError>,
    ) -> Result<SealedRecoveryCut, DocError> {
        // Observe the head again after the digest scan. The consumer still
        // validates this token when choosing where to publish the cut.
        verify_cut_head(env, owner).await?;
        // A concurrent reclaim can cause the scan itself to fail.
        let (digest, witness) = with_confirmed_prefix(owner, log, self.base, |current| {
            (current.as_ref() == Some(&anchor)).then_some(digest)
        })
        .await??;
        if self
            .sealed_prefix_digest
            .is_some_and(|pinned| pinned != digest)
        {
            return Err(ReclaimedReplayError::Invalid(
                "pinned cut differs from the archived prefix",
            )
            .into());
        }
        self.sealed_prefix_digest = Some(digest);
        self.expiration_fold = None;
        let barrier_guard = if let Some(witness) = witness {
            if let Some(fold) = witness.expiration_fold {
                self.pin_expiration_fold(fold)?;
            }
            owner
                .stage_verified_live_cut(
                    log,
                    &anchor,
                    VerifiedLiveCut {
                        cut: SealedRecoveryAnchor {
                            point: self.base,
                            digest,
                        },
                        context: self.encode(),
                        witness: witness.point,
                        attempt: None,
                    },
                )
                .await?
        } else {
            None
        };
        Ok(SealedRecoveryCut {
            context: self,
            head_token: owner.token.clone(),
            journal_anchor: anchor,
            barrier_guard,
        })
    }

    fn capture_log<'a, E: Env>(
        &self,
        owner: &JournalCutOwner,
        env: &'a E,
    ) -> Result<&'a E::Log, DocError> {
        if self.scope != scope_at_head(owner.head())?
            || self.scope.partition_id().len() + HEADER_BYTES + SEALED_DIGEST_BYTES
                > strata_substrate::MAX_LOG_REPLAY_CONTEXT_BYTES
        {
            return Err(ReclaimedReplayError::Invalid("invalid sealed recovery scope").into());
        }
        let log = env
            .log_device_for_partition(self.scope.partition_id())
            .ok_or(ReplError::MissingLogDevice)?;
        if !owner.ready || owner.committed < self.base.position {
            return Err(ReclaimedReplayError::Invalid(
                "sealed recovery cut is not committed by a ready owner",
            )
            .into());
        }
        Ok(log)
    }

    /// Returns the sealed recovery checkpoint encoded alongside this cut.
    #[must_use]
    pub fn sealed_recovery_anchor(&self) -> Option<SealedRecoveryAnchor> {
        self.sealed_prefix_digest
            .map(|digest| SealedRecoveryAnchor {
                point: self.base,
                digest,
            })
    }
}

async fn verify_cut_head<E: Env>(env: &E, owner: &JournalCutOwner) -> Result<(), DocError> {
    startup::with_metadata_deadline(env, async {
        let (head, token) = startup::read_head(env, &owner.head().partition_id).await?;
        owner.require_same_head(&head, &token)?;
        Ok(())
    })
    .await
}

async fn with_confirmed_prefix<T>(
    owner: &JournalCutOwner,
    log: &impl LogDevice,
    cut: LogPoint,
    inspect: impl FnOnce(Option<LogReplayAnchor>) -> Option<T>,
) -> Result<T, ReplError> {
    match owner
        .replica
        .try_with_archive_commit(log, owner.head().epoch, cut, inspect)
        .await?
    {
        ArchiveCommitProof::Verified(value) => Ok(value),
        _ => Err(ReplError::ReplayAnchorChanged),
    }
}
