//! Bounded catalog discovery within one uploader incarnation.

use std::collections::VecDeque;
use std::num::NonZeroUsize;

use strata_substrate::{ObjectPath, ObjectStore, StoreError};

use super::catalog_store::{catalog_prefix, load_catalog_at_path};
use super::{CatalogError, NodeCatalog};

const PAGE_SIZE: NonZeroUsize = NonZeroUsize::MIN.saturating_add(63);

/// An advisory catalog discovery result. Discovery does not verify any segment data.
#[derive(Debug)]
pub enum CatalogDiscoveryStep {
    Catalog(NodeCatalog),
    /// A listed object was removed before it could be read.
    Missing(ObjectPath),
    /// A listed catalog could not be used. Later catalog objects remain discoverable.
    Invalid {
        path: ObjectPath,
        error: CatalogError,
    },
    /// An empty or unrelated listing page was processed and more pages remain.
    Continue,
    /// The current listing is exhausted.
    Complete,
}

enum Listing {
    First,
    More(String),
    Complete,
}

/// Lists and validates catalog hints one page and one catalog at a time.
///
/// Use the same object store for the lifetime of this cursor. A transient store
/// failure leaves the current page or object available for retry. A catalog's
/// referenced journal entries still need to be verified by the replay reader.
pub struct CatalogDiscovery {
    generation: u64,
    prefix: ObjectPath,
    listing: Listing,
    pending: VecDeque<ObjectPath>,
}

impl CatalogDiscovery {
    /// Opens discovery for the catalog directory of a single uploader incarnation.
    pub fn new(generation: u64, node_id: &str, node_epoch: u64) -> Result<Self, CatalogError> {
        Ok(Self {
            generation,
            prefix: catalog_prefix(generation, node_id, node_epoch)?,
            listing: Listing::First,
            pending: VecDeque::new(),
        })
    }

    /// Reads at most one listing page and one candidate catalog.
    pub async fn next(
        &mut self,
        store: &impl ObjectStore,
    ) -> Result<CatalogDiscoveryStep, CatalogError> {
        if self.pending.is_empty() {
            self.list_page(store).await?;
        }
        let Some(path) = self.pending.front().cloned() else {
            return if matches!(self.listing, Listing::Complete) {
                Ok(CatalogDiscoveryStep::Complete)
            } else {
                Ok(CatalogDiscoveryStep::Continue)
            };
        };
        let step = match load_catalog_at_path(store, self.generation, &path).await {
            Ok(Some(catalog)) => CatalogDiscoveryStep::Catalog(catalog),
            Ok(None) => CatalogDiscoveryStep::Missing(path),
            Err(
                err
                @ CatalogError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_)),
            ) => return Err(err),
            Err(error) => CatalogDiscoveryStep::Invalid { path, error },
        };
        self.pending.pop_front();
        Ok(step)
    }

    async fn list_page(&mut self, store: &impl ObjectStore) -> Result<(), CatalogError> {
        let cursor = match &self.listing {
            Listing::First => None,
            Listing::More(cursor) => Some(cursor.as_str()),
            Listing::Complete => return Ok(()),
        };
        let page = store
            .list_child_objects_page(&self.prefix, cursor, PAGE_SIZE)
            .await?;
        if page.paths.len() > PAGE_SIZE.get() {
            return Err(CatalogError::Format(
                "catalog listing page exceeded its limit",
            ));
        }
        if page.continuation.is_some() && page.continuation.as_deref() == cursor {
            return Err(CatalogError::Format(
                "catalog listing continuation did not advance",
            ));
        }
        self.pending = page
            .paths
            .into_iter()
            .filter(|path| path.is_direct_child_of(&self.prefix) && is_catalog_file(path))
            .collect();
        self.listing = page.continuation.map_or(Listing::Complete, Listing::More);
        Ok(())
    }
}

fn is_catalog_file(path: &ObjectPath) -> bool {
    let Some(stamp) = path
        .as_str()
        .rsplit_once('/')
        .and_then(|(_, file)| file.strip_suffix(".json"))
    else {
        return false;
    };
    let bytes = stamp.as_bytes();
    match bytes {
        [date @ .., b'T', hour_a, hour_b, minute_a, minute_b] if date.len() == 8 => date
            .iter()
            .chain([hour_a, hour_b, minute_a, minute_b])
            .all(u8::is_ascii_digit),
        _ => false,
    }
}
