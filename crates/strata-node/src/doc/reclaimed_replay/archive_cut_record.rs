//! Immutable replay evidence for a proposed journal cut.

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use strata_substrate::{Epoch, ObjectPath, ObjectStore, PutMode, StoreError};
use thiserror::Error;

use crate::coord::error::validate_segment_id;
use crate::coord::{CoordError, PartitionHead};
use crate::sst::manifest::ManifestScope;

use super::{DocumentReplayContext, ReclaimedReplayError};

const VERSION: u8 = 1;
const MAX_RECORD_BYTES: u64 = 4096;

/// The content-bound reference to an immutable cut record in a partition namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedJournalCutRef {
    head_revision: NonZeroU64,
    digest: [u8; 32],
}

impl ArchivedJournalCutRef {
    /// Returns the revision of the partition head used to prepare the cut.
    #[must_use]
    pub const fn head_revision(&self) -> NonZeroU64 {
        self.head_revision
    }

    /// Returns the canonical name of the immutable evidence object.
    pub fn object_path(
        &self,
        scope: &ManifestScope,
    ) -> Result<ObjectPath, ArchivedJournalCutError> {
        let digest = Bytes::copy_from_slice(&self.digest);
        ObjectPath::parse(format!(
            "gen-{}/partitions/{}/journal-cuts/r-{:020}-{digest:x}.json",
            scope.generation(),
            scope.partition_id(),
            self.head_revision,
        ))
        .map_err(|_| ArchivedJournalCutError::Invalid("invalid object path"))
    }

    fn for_bytes(head_revision: NonZeroU64, bytes: &[u8]) -> Self {
        Self {
            head_revision,
            digest: Sha256::digest(bytes).into(),
        }
    }
}

/// Failure to persist or read exact immutable replay evidence.
#[derive(Debug, Error)]
pub enum ArchivedJournalCutError {
    #[error("invalid archived journal cut: {0}")]
    Invalid(&'static str),
    #[error("archived journal cut JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Replay(#[from] ReclaimedReplayError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// The exact replay context, owner, and predecessor for a proposed journal cut.
/// Publishing this evidence does not grant authority to reclaim the local journal.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedJournalCut {
    version: u8,
    generation: NonZeroU64,
    partition_id: String,
    owner: String,
    owner_boot: NonZeroU64,
    owner_epoch: NonZeroU64,
    head_revision: NonZeroU64,
    previous: Option<ArchivedJournalCutRef>,
    context: Vec<u8>,
}

impl ArchivedJournalCut {
    /// Binds an archive-backed replay context to the observed owner and prior cut reference.
    pub fn new(
        head: &PartitionHead,
        replay: &DocumentReplayContext,
        previous: Option<ArchivedJournalCutRef>,
    ) -> Result<Self, ArchivedJournalCutError> {
        let record = Self {
            version: VERSION,
            generation: nonzero(head.generation, "zero generation")?,
            partition_id: head.partition_id.clone(),
            owner: head.owner.clone(),
            owner_boot: nonzero(head.owner_node_epoch, "zero owner boot")?,
            owner_epoch: nonzero(head.epoch.0, "zero owner epoch")?,
            head_revision: nonzero(head.revision, "zero head revision")?,
            previous,
            context: replay.encode().to_vec(),
        };
        record.validate(&replay.scope, replay)?;
        Ok(record)
    }

    /// Returns the preceding cut reference from the same partition, if present.
    #[must_use]
    pub const fn previous(&self) -> Option<ArchivedJournalCutRef> {
        self.previous
    }

    /// Returns the node, boot, and partition epoch associated with the prepared cut.
    #[must_use]
    pub fn owner(&self) -> (&str, NonZeroU64, Epoch) {
        (&self.owner, self.owner_boot, Epoch(self.owner_epoch.get()))
    }

    /// Decodes the exact cut, manifest references, and retry expiration evidence.
    pub fn replay_context(
        &self,
        scope: &ManifestScope,
    ) -> Result<DocumentReplayContext, ArchivedJournalCutError> {
        let replay = DocumentReplayContext::decode(&self.context, scope)?;
        self.validate(scope, &replay)?;
        Ok(replay)
    }

    /// Confirms any preceding record and creates this immutable record.
    /// Resolves duplicate or ambiguous writes by exact readback.
    pub async fn publish(
        &self,
        store: &impl ObjectStore,
        scope: &ManifestScope,
    ) -> Result<ArchivedJournalCutRef, ArchivedJournalCutError> {
        let replay = self.replay_context(scope)?;
        self.verify_previous(store, scope, &replay).await?;
        let bytes = Bytes::from(serde_json::to_vec(self)?);
        check_size(&bytes)?;
        let reference = ArchivedJournalCutRef::for_bytes(self.head_revision, &bytes);
        let path = reference.object_path(scope)?;
        match store
            .put_background(&path, bytes.clone(), PutMode::Create)
            .await
        {
            Ok(_) => {}
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                confirm_bytes(store, &path, &bytes).await?;
            }
            Err(error @ StoreError::Indeterminate(_)) => {
                match confirm_bytes(store, &path, &bytes).await {
                    Err(ArchivedJournalCutError::Store(_)) => return Err(error.into()),
                    other => other?,
                }
            }
            Err(error) => return Err(error.into()),
        }
        Ok(reference)
    }

    /// Reads bounded bytes and verifies the digest, scope, and version of the exact record.
    pub async fn load(
        store: &impl ObjectStore,
        scope: &ManifestScope,
        reference: ArchivedJournalCutRef,
    ) -> Result<Self, ArchivedJournalCutError> {
        let path = reference.object_path(scope)?;
        let bytes = read_bytes(store, &path).await?;
        if ArchivedJournalCutRef::for_bytes(reference.head_revision, &bytes) != reference {
            return Err(ArchivedJournalCutError::Invalid("record digest mismatch"));
        }
        let record: Self = serde_json::from_slice(&bytes)?;
        if record.head_revision != reference.head_revision {
            return Err(ArchivedJournalCutError::Invalid("record revision mismatch"));
        }
        record.replay_context(scope)?;
        Ok(record)
    }

    pub(crate) async fn verify_previous(
        &self,
        store: &impl ObjectStore,
        scope: &ManifestScope,
        replay: &DocumentReplayContext,
    ) -> Result<(), ArchivedJournalCutError> {
        let Some(previous) = self.previous else {
            return Ok(());
        };
        let previous = Self::load(store, scope, previous).await?;
        if previous.head_revision == self.head_revision
            && (previous.owner() != self.owner()
                || previous.replay_context(scope)?.base.position >= replay.base.position)
        {
            return Err(ArchivedJournalCutError::Invalid(
                "a cut in the same head revision must advance its owner's prior cut",
            ));
        }
        Ok(())
    }

    fn validate(
        &self,
        scope: &ManifestScope,
        replay: &DocumentReplayContext,
    ) -> Result<(), ArchivedJournalCutError> {
        validate_segment_id(&self.owner)?;
        if self.version != VERSION
            || self.generation != scope.generation()
            || self.partition_id != scope.partition_id()
        {
            return Err(ArchivedJournalCutError::Invalid(
                "record scope or version mismatch",
            ));
        }
        if self
            .previous
            .is_some_and(|prior| prior.head_revision > self.head_revision)
        {
            return Err(ArchivedJournalCutError::Invalid(
                "predecessor revision cannot follow the cut revision",
            ));
        }
        if replay.sealed_prefix_digest.is_none()
            || replay.expiration_entry.epoch.0 > self.owner_epoch.get()
        {
            return Err(ArchivedJournalCutError::Invalid(
                "replay context requires an archived cut within owner epoch",
            ));
        }
        Ok(())
    }
}

fn nonzero(value: u64, reason: &'static str) -> Result<NonZeroU64, ArchivedJournalCutError> {
    NonZeroU64::new(value).ok_or(ArchivedJournalCutError::Invalid(reason))
}

fn check_size(bytes: &[u8]) -> Result<(), ArchivedJournalCutError> {
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err(ArchivedJournalCutError::Invalid(
            "oversized replay evidence",
        ));
    }
    Ok(())
}

async fn read_bytes(
    store: &impl ObjectStore,
    path: &ObjectPath,
) -> Result<Bytes, ArchivedJournalCutError> {
    let object = store
        .get_for_readback(path, Some(0..MAX_RECORD_BYTES + 1))
        .await?;
    check_size(&object.bytes)?;
    Ok(object.bytes)
}

async fn confirm_bytes(
    store: &impl ObjectStore,
    path: &ObjectPath,
    expected: &[u8],
) -> Result<(), ArchivedJournalCutError> {
    if read_bytes(store, path).await? != expected {
        return Err(ArchivedJournalCutError::Invalid(
            "immutable replay evidence differs",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
