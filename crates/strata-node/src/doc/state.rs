//! Committed document state layered over an optional immutable base.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::Arc,
};

use bytes::Bytes;
use strata_substrate::ObjectStore;

use crate::sst::{BaseSnapshot, FillAdmission};

use super::{DocError, DocumentVersion, StoredDocument};

type BaseLookup<'a> =
    Pin<Box<dyn Future<Output = Result<Option<StoredDocument>, DocError>> + Send + 'a>>;

trait DocumentBase: Send + Sync {
    fn lookup<'a>(&'a self, key: &'a [u8], admission: FillAdmission) -> BaseLookup<'a>;
}

impl<S: ObjectStore + 'static> DocumentBase for BaseSnapshot<'static, S> {
    fn lookup<'a>(&'a self, key: &'a [u8], admission: FillAdmission) -> BaseLookup<'a> {
        Box::pin(async move {
            Ok(self.lookup(key, admission).await?.and_then(|record| {
                // Before-images and returned documents can outlive the block cache.
                record.value.map(|json| StoredDocument {
                    key: Bytes::copy_from_slice(&record.key),
                    json: Bytes::copy_from_slice(&json),
                    version: record.version,
                    updated_at_micros: record.updated_at_micros,
                })
            }))
        })
    }
}

#[derive(Default)]
pub(super) struct DocumentState {
    live: BTreeMap<Bytes, StoredDocument>,
    deleted: BTreeSet<Bytes>,
    base: Option<Arc<dyn DocumentBase>>,
}

impl DocumentState {
    pub(super) fn install_base<S: ObjectStore + 'static>(
        &mut self,
        base: BaseSnapshot<'static, S>,
    ) {
        self.base = Some(Arc::new(base));
    }

    pub(super) fn load_documents(&mut self, live: BTreeMap<Bytes, StoredDocument>) {
        self.live = live;
    }

    pub(super) fn resident_document_count(&self) -> usize {
        self.live.len()
    }

    pub(super) const fn has_base(&self) -> bool {
        self.base.is_some()
    }

    pub(super) fn apply(
        &mut self,
        key: &Bytes,
        value: Option<&Bytes>,
        version: DocumentVersion,
        updated_at_micros: i64,
    ) {
        if let Some(json) = value {
            self.deleted.remove(key);
            self.live.insert(
                key.clone(),
                StoredDocument {
                    key: key.clone(),
                    json: json.clone(),
                    version,
                    updated_at_micros,
                },
            );
        } else {
            self.live.remove(key);
            if self.base.is_some() {
                self.deleted.insert(key.clone());
            }
        }
    }

    fn base_for_key(&self, key: &[u8]) -> Option<&Arc<dyn DocumentBase>> {
        self.base.as_ref().filter(|_| !self.deleted.contains(key))
    }

    pub(super) async fn mutation_before_image(
        &self,
        key: &[u8],
    ) -> Result<Option<StoredDocument>, DocError> {
        if let Some(document) = self.live.get(key) {
            return Ok(Some(document.clone()));
        }
        if let Some(base) = self.base_for_key(key) {
            // A cold read already in flight must not stall the owner lock.
            return base.lookup(key, FillAdmission::Immediate).await;
        }
        Ok(None)
    }

    pub(super) fn capture(&self, key: &[u8]) -> OwnerRead {
        let state = if let Some(document) = self.live.get(key) {
            ReadSource::Applied(Some(document.clone()))
        } else if let Some(base) = self.base_for_key(key) {
            ReadSource::Base {
                key: Bytes::copy_from_slice(key),
                base: Arc::clone(base),
            }
        } else {
            ReadSource::Applied(None)
        };
        OwnerRead(state)
    }
}

enum ReadSource {
    Applied(Option<StoredDocument>),
    Base {
        key: Bytes,
        base: Arc<dyn DocumentBase>,
    },
}

/// A point lookup captured after owner read-index confirmation.
///
/// The capture keeps the resolved overlay value or its immutable base alive so
/// the caller can release the document-store lock before reading table objects.
pub struct OwnerRead(ReadSource);

impl OwnerRead {
    /// Resolves the captured value at the confirmed committed prefix.
    pub async fn resolve(self) -> Result<Option<StoredDocument>, DocError> {
        match self.0 {
            ReadSource::Applied(document) => Ok(document),
            ReadSource::Base { key, base } => base.lookup(&key, FillAdmission::Wait).await,
        }
    }
}
