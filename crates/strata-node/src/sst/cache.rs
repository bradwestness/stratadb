//! Bounded read caches private to a single pinned manifest.

use std::sync::{Arc, Mutex, PoisonError};

use strata_substrate::{Clock, ObjectStore};

use super::{
    SstRecord, SstStoreError,
    manifest::{ManifestScope, SstRef},
    objects::TableReader,
};

mod blocks;
mod lru;
mod readers;

use blocks::Blocks;
use lru::Lru;
use readers::Readers;

#[derive(Clone, Copy)]
pub(crate) enum FillAdmission {
    Wait,
    Immediate,
}

pub(super) struct ReadCache {
    readers: Arc<Readers>,
    blocks: Arc<Blocks>,
}

impl ReadCache {
    pub(super) fn new(clock: Arc<impl Clock + 'static>) -> Self {
        Self {
            readers: Arc::new(Readers::new(clock)),
            blocks: Arc::new(Blocks::new()),
        }
    }

    pub(super) async fn get<S: ObjectStore + 'static>(
        &self,
        store: &Arc<S>,
        scope: &ManifestScope,
        table: &SstRef,
        key: &[u8],
        admission: FillAdmission,
    ) -> Result<Option<SstRecord>, SstStoreError> {
        if table.content_sha256.is_none() {
            return Ok(TableReader::pinned(store.as_ref(), scope)
                .open(table)
                .await?
                .get(key)?);
        }
        self.readers
            .get(store, scope, table, key, &self.blocks, admission)
            .await
    }
}

fn locked<T, R>(mutex: &Mutex<T>, f: impl FnOnce(&mut T) -> R) -> R {
    f(&mut mutex.lock().unwrap_or_else(PoisonError::into_inner))
}
