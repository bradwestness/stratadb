//! Request-local cold before-image reads and captured point lookups over an immutable SST base.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use strata_substrate::LogPosition;

use crate::sst::FillAdmission;

use super::{DocError, DocumentBase, PartitionDocumentStore, StoredDocument};

/// Request-local before-images resolved while the caller is outside the owner lock.
#[derive(Default)]
pub struct MutationReads {
    base_identity: Option<Arc<()>>,
    documents: BTreeMap<Bytes, Option<StoredDocument>>,
}

impl MutationReads {
    /// Discards reads whose base changed or whose key is now masked by the overlay.
    pub fn retain_current(&mut self, store: &PartitionDocumentStore) {
        let state = &store.state;
        if !self
            .base_identity
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, &state.base_identity))
        {
            *self = Self::default();
            return;
        }
        self.documents
            .retain(|key, _| !state.live.contains_key(key) && !state.deleted.contains_key(key));
    }

    /// Resolves the entire before-image before reacquiring the owner lock.
    pub async fn resolve(&mut self, read: ColdMutationRead) -> Result<(), DocError> {
        let ColdMutationRead {
            base,
            base_identity,
            key,
        } = read;
        let document = base.lookup(&key, FillAdmission::Wait).await?;
        if self
            .base_identity
            .as_ref()
            .is_none_or(|old| !Arc::ptr_eq(old, &base_identity))
        {
            self.documents.clear();
            self.base_identity = Some(base_identity);
        }
        self.documents.insert(key, document);
        Ok(())
    }

    pub(super) fn before_image(
        &self,
        base_identity: &Arc<()>,
        base: &Arc<dyn DocumentBase>,
        key: &[u8],
    ) -> Result<Option<StoredDocument>, DocError> {
        if self
            .base_identity
            .as_ref()
            .is_some_and(|old| Arc::ptr_eq(old, base_identity))
            && let Some(document) = self.documents.get(key)
        {
            return Ok(document.clone());
        }
        Err(DocError::MutationReadRequired(ColdMutationRead {
            base: Arc::clone(base),
            base_identity: Arc::clone(base_identity),
            key: Bytes::copy_from_slice(key),
        }))
    }
}

/// A before-image lookup pinned to the immutable base used during staging.
pub struct ColdMutationRead {
    base: Arc<dyn DocumentBase>,
    base_identity: Arc<()>,
    key: Bytes,
}

impl std::fmt::Debug for ColdMutationRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColdMutationRead").finish_non_exhaustive()
    }
}

pub(super) enum ReadSource {
    Applied(Option<StoredDocument>),
    Base {
        key: Bytes,
        base: Arc<dyn DocumentBase>,
    },
}

/// A point lookup captured from an applied document view.
///
/// The capture keeps the resolved overlay value or its immutable base alive so
/// the caller can release the document-store lock before reading table objects.
pub struct PointRead {
    pub(super) state: ReadSource,
    pub(in crate::doc) position: LogPosition,
    pub(in crate::doc) effective_now_us: u64,
}

/// A point lookup captured after owner read-index confirmation.
pub type OwnerRead = PointRead;

impl PointRead {
    pub(in crate::doc) const fn applied(
        document: Option<StoredDocument>,
        position: LogPosition,
        effective_now_us: u64,
    ) -> Self {
        Self {
            state: ReadSource::Applied(document),
            position,
            effective_now_us,
        }
    }

    /// Applied position represented by this point read, including misses.
    #[must_use]
    pub const fn position(&self) -> LogPosition {
        self.position
    }

    /// Resolves the captured value at its applied committed prefix, hiding expired documents (`T1`).
    pub async fn resolve(self) -> Result<Option<StoredDocument>, DocError> {
        let doc = match self.state {
            ReadSource::Applied(document) => document,
            ReadSource::Base { key, base } => base.lookup(&key, FillAdmission::Wait).await?,
        };
        Ok(doc.filter(|d| !d.is_expired(self.effective_now_us)))
    }
}
