//! Captures a sealed recovery digest before the journal discards its prefix.

use strata_substrate::{Env, LogDevice, LogPoint, LogReplayAnchor, VersionToken};

use crate::coord::head::SealedRecoveryAnchor;
use crate::doc::DocError;
use crate::repl::{ArchiveCommitProof, PartitionOwner, ReplError, journal_digest};

use super::{DocumentReplayContext, ReclaimedReplayError, context_header_bytes, scope, startup};

/// Provisional digest evidence bound to an observed head and journal incarnation.
#[derive(Debug)]
pub struct SealedRecoveryCut {
    context: DocumentReplayContext,
    head_token: VersionToken,
    journal_anchor: LogReplayAnchor,
}

impl SealedRecoveryCut {
    /// Returns the context when the planner supplies the current head token and
    /// a live anchor from the journal that owns its trim plan.
    ///
    /// The planner must independently verify the archive and retention frontiers
    /// and ensure head authority and journal history stay valid through publication.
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
        mut self,
        owner: &PartitionOwner,
        env: &E,
    ) -> Result<SealedRecoveryCut, DocError> {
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
        let anchor = with_confirmed_prefix(owner, log, self.base, std::convert::identity).await?;
        if anchor.base.point != LogPoint::default() {
            return Err(ReclaimedReplayError::Invalid(
                "sealed recovery capture requires the complete journal prefix",
            )
            .into());
        }
        startup::verify_head(env, owner.head(), owner.head_token()).await?;
        let digest = journal_digest(
            log,
            owner.head(),
            self.base,
            &[],
            Some(owner.local_replica()),
        )
        .await?
        .ok_or(ReclaimedReplayError::Invalid(
            "sealed recovery prefix does not match the committed journal",
        ))?;
        // Observe the head again after the digest scan. The consumer still
        // validates this token when choosing where to publish the cut.
        startup::verify_head(env, owner.head(), owner.head_token()).await?;
        Ok(with_confirmed_prefix(owner, log, self.base, |current| {
            if current.as_ref() != Some(&anchor) {
                return None;
            }
            self.sealed_prefix_digest = Some(digest);
            Some(SealedRecoveryCut {
                context: self,
                head_token: owner.head_token().clone(),
                journal_anchor: anchor,
            })
        })
        .await?)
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
