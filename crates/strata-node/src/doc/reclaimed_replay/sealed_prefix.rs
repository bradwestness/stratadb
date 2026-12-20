//! Captures a sealed recovery digest before the journal discards its prefix.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{
    Env, Epoch, LogDevice, LogPoint, LogReplayAnchor, SharedPrimaryStore, VersionToken,
};

use crate::archive::TakeoverSnapshot;
use crate::coord::{RetentionClass, head::SealedRecoveryAnchor};
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{
    ArchiveCommitProof, PartitionOwner, ReplError, VerifiedLiveCut, journal_digest,
    verify_archived_trim_prefix, verify_legacy_archive_startup,
};

use super::{
    DocumentReplayContext, ReclaimedReplayError, SEALED_DIGEST_BYTES, context_header_bytes, scope,
    startup,
};

/// Provisional digest evidence bound to an observed head and journal incarnation.
#[derive(Debug)]
pub struct SealedRecoveryCut {
    context: DocumentReplayContext,
    head_token: VersionToken,
    journal_anchor: LogReplayAnchor,
}

enum CaptureSource {
    CompleteJournal,
    PublishedArchive,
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
    /// Returns an error if the head or journal anchor differs from the capture.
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
        Ok(self.context)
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
        self.capture_prefix(
            owner,
            env,
            CaptureSource::CompleteJournal,
            async |context, log, anchor| {
                if anchor.base.point != LogPoint::default() {
                    return Err(ReclaimedReplayError::Invalid(
                        "sealed recovery capture requires the complete journal prefix",
                    )
                    .into());
                }
                journal_digest(
                    log,
                    owner.head(),
                    context.base,
                    &[],
                    Some(owner.local_replica()),
                )
                .await?
                .map(|digest| (digest, None))
                .ok_or_else(|| {
                    ReclaimedReplayError::Invalid(
                        "sealed recovery prefix does not match the committed journal",
                    )
                    .into()
                })
            },
        )
        .await
    }

    /// Verifies the exact-cut fold, restart evidence for retry expiration, and published archive bytes.
    /// A reclaimed journal must still carry a verified digest for its previous cut.
    /// Its retained entries must match the complete published transcript through the new cut.
    /// The cut must fit protected replay's read budget and retain a published barrier
    /// through expiration so a replica can restart after the serving fold advances.
    /// Supply the historical retention classes used by protected takeover.
    /// The caller also checks deployment-specific owner startup admission before reclamation.
    /// Publication must still recheck head authority and the live journal attachment.
    /// Quorum owners must keep the full journal available for automatic shrink.
    /// The local replica retains evidence for the exact context so it can adopt a live trim.
    pub async fn capture_archived_recovery_prefix<E: SharedPrimaryStore>(
        self,
        owner: &PartitionOwner,
        env: &E,
        historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    ) -> Result<SealedRecoveryCut, DocError> {
        self.capture_prefix(
            owner,
            env,
            CaptureSource::PublishedArchive,
            async |context, log, anchor| {
                let head = owner.head();
                let token = owner.head_token();
                let replica = owner.local_replica();
                startup::owner::verify_reclaimed_owner_mode(head)?;
                if !head.degraded {
                    return Err(ReclaimedReplayError::TrimQuorumOwner.into());
                }
                let previous = context.previous_cut(anchor)?;
                context.verify_expiration(owner, log).await?;
                startup::verify_cut_tables(env, context).await?;
                startup::owner::verify_serving_fold(env, replica, head, token, context).await?;
                let restart_floor = context.verify_retained_barrier(owner, env, log).await?;
                let store = ArchiveReadback::new(
                    env.primary_store(),
                    env.clock(),
                    startup::METADATA_READ_TIMEOUT,
                );
                let snapshot = TakeoverSnapshot::from_claim(&store, head.clone(), token.clone());
                let digest = verify_archived_trim_prefix(
                    log,
                    replica,
                    &snapshot,
                    previous.as_ref(),
                    context.base,
                    restart_floor,
                    historical_classes,
                )
                .await
                .map_err(ReclaimedReplayError::TrimArchive)?;
                verify_legacy_archive_startup(
                    env,
                    head,
                    context.base,
                    None,
                    Some(digest),
                    startup::METADATA_READ_TIMEOUT,
                )
                .await?;
                Ok((digest, Some(restart_floor)))
            },
        )
        .await
    }

    async fn verify_retained_barrier(
        &self,
        owner: &PartitionOwner,
        env: &impl SharedPrimaryStore,
        log: &impl LogDevice,
    ) -> Result<LogPoint, DocError> {
        let missing = || ReclaimedReplayError::TrimExpirationBarrier(self.expiration_entry);
        let barrier = startup::activation_witness(
            env,
            owner.local_replica(),
            owner.head(),
            self.expiration_entry,
        )
        .await?
        .ok_or_else(missing)?;
        if barrier.position > owner.commit_index()
            || log
                .read(barrier.position, 1)
                .await
                .map_err(ReplError::from)?
                .first()
                != Some(&barrier)
        {
            return Err(missing().into());
        }
        Ok(LogPoint {
            position: barrier.position,
            epoch: barrier.epoch,
        })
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

    async fn capture_prefix<E: Env>(
        mut self,
        owner: &PartitionOwner,
        env: &E,
        source: CaptureSource,
        read_digest: impl AsyncFnOnce(
            &Self,
            &E::Log,
            &LogReplayAnchor,
        )
            -> Result<([u8; SEALED_DIGEST_BYTES], Option<LogPoint>), DocError>,
    ) -> Result<SealedRecoveryCut, DocError> {
        let log = self.capture_log(owner, env)?;
        if matches!(source, CaptureSource::PublishedArchive) {
            owner.local_replica().sync_promised_epoch(log).await?;
        }
        let anchor = with_confirmed_prefix(owner, log, self.base, std::convert::identity).await?;
        startup::verify_head(env, owner.head(), owner.head_token()).await?;
        let digest = read_digest(&self, log, &anchor).await;
        // Observe the head again after the digest scan. The consumer still
        // validates this token when choosing where to publish the cut.
        startup::verify_head(env, owner.head(), owner.head_token()).await?;
        // A concurrent reclaim can cause the scan itself to fail.
        let (digest, barrier) = with_confirmed_prefix(owner, log, self.base, |current| {
            (current.as_ref() == Some(&anchor)).then_some(digest)
        })
        .await??;
        self.sealed_prefix_digest = Some(digest);
        if let Some(barrier) = barrier {
            owner
                .local_replica()
                .stage_verified_live_cut(
                    log,
                    owner.head(),
                    &anchor,
                    VerifiedLiveCut {
                        cut: SealedRecoveryAnchor {
                            point: self.base,
                            digest,
                        },
                        context: self.encode(),
                        barrier,
                    },
                )
                .await?;
        }
        Ok(SealedRecoveryCut {
            context: self,
            head_token: owner.head_token().clone(),
            journal_anchor: anchor,
        })
    }

    fn capture_log<'a, E: Env>(
        &self,
        owner: &PartitionOwner,
        env: &'a E,
    ) -> Result<&'a E::Log, DocError> {
        if self.scope != scope(owner)?
            || self.scope.partition_id().len() + context_header_bytes(true)
                > strata_substrate::MAX_LOG_REPLAY_CONTEXT_BYTES
        {
            return Err(ReclaimedReplayError::Invalid("invalid sealed recovery scope").into());
        }
        let log = env
            .log_device_for_partition(self.scope.partition_id())
            .ok_or(ReplError::MissingLogDevice)?;
        if !owner.is_ready() || owner.commit_index() < self.base.position {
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

async fn with_confirmed_prefix<T>(
    owner: &PartitionOwner,
    log: &impl LogDevice,
    cut: LogPoint,
    inspect: impl FnOnce(Option<LogReplayAnchor>) -> Option<T>,
) -> Result<T, ReplError> {
    match owner
        .local_replica()
        .try_with_archive_commit(log, owner.head().epoch, cut, inspect)
        .await?
    {
        ArchiveCommitProof::Verified(value) => Ok(value),
        _ => Err(ReplError::ReplayAnchorChanged),
    }
}
