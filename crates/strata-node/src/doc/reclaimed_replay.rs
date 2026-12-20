//! Verifies document metadata that remains after a committed journal cut.

mod sealed_prefix;
mod startup;

use std::num::NonZeroU64;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayBase,
    MAX_LOG_REPLAY_CONTEXT_BYTES, ObjectStore,
};
use thiserror::Error;

use crate::repl::{LogRecord, PartitionOwner, ReplError};
use crate::sst::{
    SstStoreError,
    manifest::{
        ManifestPrefix, ManifestScope, ManifestSnapshot, SstManifest, read_manifest_checkpoint,
    },
};

use super::base_recovery::{RecoveredFold, scope};
use super::idempotency::idempotency_cutoff;
use super::{DocError, DocLogRecord};

pub use sealed_prefix::SealedRecoveryCut;
pub use startup::ReclaimedJournalStartup;

const MAGIC: &[u8; 8] = b"STNJDOC1";
const SEALED_MAGIC: &[u8; 8] = b"STNJDOC2";
const HEADER_BYTES: usize = 76;
const SEALED_DIGEST_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FoldCheckpoint {
    version: NonZeroU64,
    checksum: u32,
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
        "archive-backed trim requires a retained published barrier through expiration at {0:?}"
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
    sealed_prefix_digest: Option<[u8; SEALED_DIGEST_BYTES]>,
}

impl DocumentReplayContext {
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
        let replay = manifest
            .folded_replay
            .ok_or(ReclaimedReplayError::BaseCoverage(base))?;
        if manifest.generation != scope.generation()
            || manifest.partition_id != scope.partition_id()
            || current.generation != manifest.generation
            || current.partition_id != manifest.partition_id
            || current.manifest_version != manifest.manifest_version.get()
            || current.applied_position != base.position
            || manifest.applied_position != base.position
            || replay.applied_epoch != base.epoch
            || current.writer_epoch < manifest.writer_epoch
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
            sealed_prefix_digest: None,
        })
    }

    /// Encodes the context for atomic storage alongside its journal replay point.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let partition = self.scope.partition_id().as_bytes();
        let sealed = self.sealed_prefix_digest.is_some();
        let mut bytes = BytesMut::with_capacity(context_header_bytes(sealed) + partition.len());
        bytes.extend_from_slice(if sealed { SEALED_MAGIC } else { MAGIC });
        bytes.put_u64_le(self.scope.generation().get());
        put_point(&mut bytes, self.base);
        bytes.put_u64_le(self.last_mutation_position.0);
        bytes.put_i64_le(self.committed_hlc_us);
        put_point(&mut bytes, self.expiration_entry);
        bytes.put_u64_le(self.checkpoint.version.get());
        bytes.put_u32_le(self.checkpoint.checksum);
        if let Some(digest) = self.sealed_prefix_digest {
            bytes.extend_from_slice(&digest);
        }
        bytes.extend_from_slice(partition);
        bytes.freeze()
    }

    fn decode(mut bytes: &[u8]) -> Result<Self, ReclaimedReplayError> {
        let sealed = match bytes.get(..MAGIC.len()) {
            Some(magic) if magic == MAGIC => false,
            Some(magic) if magic == SEALED_MAGIC => true,
            _ => return Err(ReclaimedReplayError::Invalid("invalid encoding or version")),
        };
        if !(context_header_bytes(sealed) + 1..=MAX_LOG_REPLAY_CONTEXT_BYTES).contains(&bytes.len())
        {
            return Err(ReclaimedReplayError::Invalid("invalid context length"));
        }
        bytes.advance(MAGIC.len());
        let generation = NonZeroU64::new(bytes.get_u64_le())
            .ok_or(ReclaimedReplayError::Invalid("zero generation"))?;
        let base = read_point(&mut bytes);
        let last_mutation_position = LogPosition(bytes.get_u64_le());
        let committed_hlc_us = bytes.get_i64_le();
        let expiration_entry = read_point(&mut bytes);
        let checkpoint = FoldCheckpoint {
            version: NonZeroU64::new(bytes.get_u64_le())
                .ok_or(ReclaimedReplayError::Invalid("zero checkpoint version"))?,
            checksum: bytes.get_u32_le(),
        };
        let sealed_prefix_digest = sealed.then(|| {
            let mut digest = [0; SEALED_DIGEST_BYTES];
            bytes.copy_to_slice(&mut digest);
            digest
        });
        let partition = std::str::from_utf8(bytes)
            .map_err(|_| ReclaimedReplayError::Invalid("invalid partition ID"))?;
        let scope = ManifestScope::new(generation, partition)
            .map_err(|_| ReclaimedReplayError::Invalid("invalid partition ID"))?;
        let mut context = Self::from_cut(
            scope,
            base,
            last_mutation_position,
            committed_hlc_us,
            expiration_entry,
            checkpoint,
        )?;
        context.sealed_prefix_digest = sealed_prefix_digest;
        Ok(context)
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
        context.verify_expiration(owner, log).await?;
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

    pub(super) fn from_base(
        base: &LogReplayBase,
        scope: &ManifestScope,
    ) -> Result<Self, ReclaimedReplayError> {
        let bytes = base
            .context
            .as_deref()
            .ok_or(ReclaimedReplayError::MissingContext(base.point))?;
        let context = Self::decode(bytes)?;
        if context.base != base.point || &context.scope != scope {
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

    pub(super) const fn checkpoint_version(&self) -> NonZeroU64 {
        self.checkpoint.version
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
        owner: &PartitionOwner,
        log: &impl LogDevice,
    ) -> Result<(), DocError> {
        let point = self.expiration_entry;
        let entry = owner
            .local_replica()
            .committed_document_entry(log, owner.head().epoch, point)
            .await?
            .filter(|_| owner.commit_index() >= point.position)
            .ok_or(ReclaimedReplayError::ExpiryProof(point))?;
        self.verify_expiration_entry(&entry)
    }

    fn verify_expiration_entry(&self, entry: &LogEntry) -> Result<(), DocError> {
        let point = self.expiration_entry;
        if entry.position != point.position || entry.epoch != point.epoch {
            return Err(ReclaimedReplayError::ExpiryProof(point).into());
        }
        let payload = LogRecord::data_payload(&entry.payload)?
            .ok_or(ReclaimedReplayError::ExpiryProof(point))?;
        let (timestamp, _) = DocLogRecord::decode_covered(payload)?;
        if self.committed_hlc_us >= idempotency_cutoff(timestamp) {
            return Err(ReclaimedReplayError::ExpiryProof(point).into());
        }
        Ok(())
    }
}

const fn context_header_bytes(sealed: bool) -> usize {
    HEADER_BYTES + if sealed { SEALED_DIGEST_BYTES } else { 0 }
}

fn put_point(bytes: &mut BytesMut, point: LogPoint) {
    bytes.put_u64_le(point.position.0);
    bytes.put_u64_le(point.epoch.0);
}

fn read_point(bytes: &mut &[u8]) -> LogPoint {
    LogPoint {
        position: LogPosition(bytes.get_u64_le()),
        epoch: Epoch(bytes.get_u64_le()),
    }
}

#[cfg(test)]
mod tests;
