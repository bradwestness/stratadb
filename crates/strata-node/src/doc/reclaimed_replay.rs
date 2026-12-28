//! Verifies document metadata that remains after a committed journal cut.

mod archive_cut_record;
mod fold_cut;
mod format;
mod sealed_prefix;
mod startup;

use std::num::NonZeroU64;

use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayBase,
    MAX_LOG_REPLAY_CONTEXT_BYTES, ObjectStore,
};
use thiserror::Error;

use crate::repl::{LogRecord, PartitionOwner, ReplError, ReplicaState};
use crate::sst::{
    SstStoreError,
    manifest::{
        ManifestPrefix, ManifestScope, ManifestSnapshot, PublishedCutCheckpoint, SstManifest,
        read_manifest_checkpoint,
    },
};

use super::base_recovery::{RecoveredFold, scope, scope_at_head};
use super::idempotency::idempotency_cutoff;
use super::{DocError, DocLogRecord};

pub use archive_cut_record::{ArchivedJournalCut, ArchivedJournalCutError, ArchivedJournalCutRef};
pub use sealed_prefix::SealedRecoveryCut;
pub use startup::ReclaimedJournalStartup;

use format::{HEADER_BYTES, SEALED_DIGEST_BYTES};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FoldCheckpoint {
    version: NonZeroU64,
    checksum: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExpirationFold {
    checkpoint: FoldCheckpoint,
    suffix_digest: [u8; SEALED_DIGEST_BYTES],
}

/// Failure to reconstruct document metadata at a reclaimed log boundary.
#[derive(Debug, Error)]
pub enum ReclaimedReplayError {
    #[error("invalid document replay context: {0}")]
    Invalid(&'static str),
    #[error("journal base {0:?} has no document replay context")]
    MissingContext(LogPoint),
    #[error("verified SST manifest does not cover document replay base {0:?}")]
    BaseCoverage(LogPoint),
    #[error("retained committed entry at {0:?} does not prove retry-key expiration")]
    ExpiryProof(LogPoint),
    #[error("no authoritative commit evidence covers the retained expiration entry at {0:?}")]
    StartupCommitProof(LogPoint),
    #[error(
        "archive-backed trim requires a published activation barrier or serving fold through expiration at {0:?}"
    )]
    TrimExpirationBarrier(LogPoint),
    #[error("archive-backed trim requires a legacy degraded owner to preserve automatic shrink")]
    TrimQuorumOwner,
    #[error("pending sealed claim checkpoint: {0}")]
    StartupSealedCheckpoint(crate::repl::FencedRestoreError),
    #[error("published archive cannot verify the journal cut: {0}")]
    TrimArchive(#[source] crate::repl::FencedRestoreError),
}

/// Document metadata captured at a journal cut whose records have been folded and archived.
/// The retained expiration entry must prove that every removed retry response has expired.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DocumentReplayContext {
    scope: ManifestScope,
    pub(super) base: LogPoint,
    pub(super) last_mutation_position: LogPosition,
    pub(super) committed_hlc_us: i64,
    expiration_entry: LogPoint,
    checkpoint: FoldCheckpoint,
    expiration_fold: Option<ExpirationFold>,
    sealed_prefix_digest: Option<[u8; SEALED_DIGEST_BYTES]>,
}

impl DocumentReplayContext {
    /// The exact journal point whose replay metadata is captured here.
    #[must_use]
    pub const fn cut_point(&self) -> LogPoint {
        self.base
    }

    /// Returns every immutable manifest `(version, crc32c)` pinned by this replay context.
    #[must_use]
    pub fn pinned_manifests(&self) -> Vec<(NonZeroU64, u32)> {
        let mut pinned = vec![(self.checkpoint.version, self.checkpoint.checksum)];
        if let Some(fold) = self.expiration_fold {
            pinned.push((fold.checkpoint.version, fold.checkpoint.checksum));
        }
        pinned
    }

    pub(crate) const fn manifest_scope(&self) -> &ManifestScope {
        &self.scope
    }

    /// The retained document entry that proves expiry for retry responses through this cut.
    #[must_use]
    pub const fn expiration_point(&self) -> LogPoint {
        self.expiration_entry
    }

    /// Describes a verified cut and its retained expiration proof point.
    /// Callers verify that the removed records are committed, folded, and archived before trimming.
    /// Keep the published exact-cut manifest object while any confirmed cut references it.
    pub fn new(
        scope: ManifestScope,
        base: LogPoint,
        expiration_entry: LogPoint,
        snapshot: &ManifestSnapshot,
    ) -> Result<Self, ReclaimedReplayError> {
        let manifest = snapshot
            .manifest
            .as_ref()
            .ok_or(ReclaimedReplayError::BaseCoverage(base))?;
        let current = &snapshot.current;
        let checksum = current
            .manifest_crc32c
            .ok_or(ReclaimedReplayError::BaseCoverage(base))?;
        if current.generation != manifest.generation
            || current.partition_id != manifest.partition_id
            || current.manifest_version != manifest.manifest_version.get()
            || current.applied_position != base.position
            || current.writer_epoch < manifest.writer_epoch
        {
            return Err(ReclaimedReplayError::BaseCoverage(base));
        }
        Self::from_cut_manifest(scope, base, expiration_entry, manifest, checksum)
    }

    /// Describes a cut with a published exact fold checkpoint.
    /// Archive coverage and the retained expiry evidence still need verification before trimming.
    pub fn from_published_cut(
        scope: ManifestScope,
        expiration_entry: LogPoint,
        checkpoint: &PublishedCutCheckpoint,
    ) -> Result<Self, ReclaimedReplayError> {
        Self::from_cut_manifest(
            scope,
            checkpoint.point(),
            expiration_entry,
            checkpoint.manifest(),
            checkpoint.checksum(),
        )
    }

    fn from_cut_manifest(
        scope: ManifestScope,
        base: LogPoint,
        expiration_entry: LogPoint,
        manifest: &SstManifest,
        checksum: u32,
    ) -> Result<Self, ReclaimedReplayError> {
        let replay = manifest
            .folded_replay
            .ok_or(ReclaimedReplayError::BaseCoverage(base))?;
        if manifest.generation != scope.generation()
            || manifest.partition_id != scope.partition_id()
            || manifest.applied_position != base.position
            || replay.applied_epoch != base.epoch
            || !manifest.is_content_bound()
        {
            return Err(ReclaimedReplayError::BaseCoverage(base));
        }
        let committed_hlc_us = i64::try_from(manifest.applied_hlc_us)
            .map_err(|_| ReclaimedReplayError::Invalid("cut HLC exceeds signed range"))?;
        Self::from_cut(
            scope,
            base,
            replay.last_mutation_position,
            committed_hlc_us,
            expiration_entry,
            FoldCheckpoint {
                version: manifest.manifest_version,
                checksum,
            },
        )
    }

    fn from_cut(
        scope: ManifestScope,
        base: LogPoint,
        last_mutation_position: LogPosition,
        committed_hlc_us: i64,
        expiration_entry: LogPoint,
        checkpoint: FoldCheckpoint,
    ) -> Result<Self, ReclaimedReplayError> {
        if base.position.0 == 0 || base.epoch.0 == 0 || last_mutation_position > base.position {
            return Err(ReclaimedReplayError::Invalid(
                "invalid cut point or last mutation",
            ));
        }
        if committed_hlc_us < 0 || (last_mutation_position.0 == 0 && committed_hlc_us != 0) {
            return Err(ReclaimedReplayError::Invalid("invalid committed HLC"));
        }
        if expiration_entry.position <= base.position || expiration_entry.epoch < base.epoch {
            return Err(ReclaimedReplayError::Invalid(
                "expiration proof must follow the cut",
            ));
        }
        if scope.partition_id().len() > MAX_LOG_REPLAY_CONTEXT_BYTES - HEADER_BYTES {
            return Err(ReclaimedReplayError::Invalid(
                "partition ID exceeds context size",
            ));
        }
        Ok(Self {
            scope,
            base,
            last_mutation_position,
            committed_hlc_us,
            expiration_entry,
            checkpoint,
            expiration_fold: None,
            sealed_prefix_digest: None,
        })
    }

    pub(super) async fn verify<E: Env>(
        base: &LogReplayBase,
        fold: RecoveredFold,
        owner: &PartitionOwner,
        env: &E,
    ) -> Result<Self, DocError> {
        let context =
            Self::verify_coverage(base, &scope(owner)?, fold, env.primary_store()).await?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        context
            .verify_expiration(
                log,
                owner.local_replica(),
                owner.head().epoch,
                owner.commit_index(),
            )
            .await?;
        Ok(context)
    }

    pub(super) async fn verify_coverage(
        base: &LogReplayBase,
        scope: &ManifestScope,
        fold: RecoveredFold,
        store: &impl ObjectStore,
    ) -> Result<Self, DocError> {
        let context = Self::from_base(base, scope)?;
        context.verify_folded_coverage(fold.prefix)?;
        context.verify_checkpoint(fold, store).await?;
        Ok(context)
    }

    pub fn from_base(
        base: &LogReplayBase,
        scope: &ManifestScope,
    ) -> Result<Self, ReclaimedReplayError> {
        let bytes = base
            .context
            .as_deref()
            .ok_or(ReclaimedReplayError::MissingContext(base.point))?;
        let context = Self::decode(bytes, scope)?;
        if context.base != base.point {
            return Err(ReclaimedReplayError::Invalid(
                "context does not match the recovered partition and cut",
            ));
        }
        Ok(context)
    }

    fn verify_folded_coverage(&self, folded: ManifestPrefix) -> Result<(), ReclaimedReplayError> {
        let Some(replay) = folded.folded_replay else {
            return Err(ReclaimedReplayError::BaseCoverage(self.base));
        };
        if folded.applied_position < self.base.position
            || replay.applied_epoch < self.base.epoch
            || replay.last_mutation_position < self.last_mutation_position
            || i64::try_from(folded.applied_hlc_us).map_or(true, |hlc| hlc < self.committed_hlc_us)
        {
            return Err(ReclaimedReplayError::BaseCoverage(self.base));
        }
        Ok(())
    }

    fn verify_exact_cut(&self, prefix: ManifestPrefix) -> Result<(), ReclaimedReplayError> {
        let matches = prefix.applied_position == self.base.position
            && i64::try_from(prefix.applied_hlc_us) == Ok(self.committed_hlc_us)
            && prefix.folded_replay.is_some_and(|replay| {
                replay.applied_epoch == self.base.epoch
                    && replay.last_mutation_position == self.last_mutation_position
            });
        if !matches {
            return Err(ReclaimedReplayError::BaseCoverage(self.base));
        }
        Ok(())
    }

    async fn verify_checkpoint(
        &self,
        fold: RecoveredFold,
        store: &impl ObjectStore,
    ) -> Result<(), DocError> {
        self.verify_checkpoint_order(fold)?;
        self.load_checkpoint(store).await?;
        Ok(())
    }

    fn verify_checkpoint_order(&self, fold: RecoveredFold) -> Result<(), ReclaimedReplayError> {
        let at_cut = fold.prefix.applied_position == self.base.position;
        if at_cut {
            self.verify_exact_cut(fold.prefix)?;
        }
        let checkpoint = self.checkpoint;
        if checkpoint.version > fold.version || (!at_cut && checkpoint.version == fold.version) {
            return Err(ReclaimedReplayError::BaseCoverage(self.base));
        }
        Ok(())
    }

    pub(super) async fn load_checkpoint(
        &self,
        store: &impl ObjectStore,
    ) -> Result<SstManifest, DocError> {
        let checkpoint = self.checkpoint;
        let manifest =
            read_manifest_checkpoint(store, &self.scope, checkpoint.version, checkpoint.checksum)
                .await
                .map_err(SstStoreError::from)?;
        if !manifest.is_content_bound() {
            return Err(ReclaimedReplayError::BaseCoverage(self.base).into());
        }
        self.verify_exact_cut(manifest.prefix())?;
        Ok(manifest)
    }

    async fn verify_expiration(
        &self,
        log: &impl LogDevice,
        replica: &ReplicaState,
        epoch: Epoch,
        committed: LogPosition,
    ) -> Result<(), DocError> {
        let point = self.expiration_entry;
        let entry = replica
            .committed_document_entry(log, epoch, point)
            .await?
            .filter(|_| committed >= point.position)
            .ok_or(ReclaimedReplayError::ExpiryProof(point))?;
        self.verify_expiration_entry(&entry)
    }

    fn verify_expiration_entry(&self, entry: &LogEntry) -> Result<(), DocError> {
        let point = self.expiration_entry;
        if entry.position != point.position || entry.epoch != point.epoch {
            return Err(ReclaimedReplayError::ExpiryProof(point).into());
        }
        let timestamp =
            expiration_timestamp(entry)?.ok_or(ReclaimedReplayError::ExpiryProof(point))?;
        if !self.proves_expiration(timestamp) {
            return Err(ReclaimedReplayError::ExpiryProof(point).into());
        }
        Ok(())
    }

    fn proves_expiration(&self, timestamp: i64) -> bool {
        self.committed_hlc_us < idempotency_cutoff(timestamp)
    }
}

fn expiration_timestamp(entry: &LogEntry) -> Result<Option<i64>, DocError> {
    LogRecord::data_payload(&entry.payload)?
        .map(|payload| DocLogRecord::decode_covered(payload).map(|(timestamp, _)| timestamp))
        .transpose()
}

#[cfg(test)]
mod tests;
