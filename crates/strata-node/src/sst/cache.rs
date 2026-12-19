//! Bounded read caches private to a single pinned manifest.

use std::sync::{Arc, Mutex, PoisonError};

use strata_substrate::Env;

use super::{
    SstRecord, SstStore, SstStoreError,
    manifest::{ManifestScope, SstRef},
};

mod blocks;
mod lru;
mod readers;

use blocks::Blocks;
use lru::Lru;
use readers::Readers;

pub(super) struct ReadCache {
    readers: Arc<Readers>,
    blocks: Arc<Blocks>,
}

impl ReadCache {
    pub(super) fn new() -> Self {
        Self {
            readers: Arc::new(Readers::new()),
            blocks: Arc::new(Blocks::new()),
        }
    }

    pub(super) async fn get<E: Env>(
        &self,
        env: &Arc<E>,
        scope: &ManifestScope,
        table: &SstRef,
        key: &[u8],
    ) -> Result<Option<SstRecord>, SstStoreError> {
        if table.content_sha256.is_none() {
            return Ok(SstStore::new(env.as_ref(), scope.clone())
                .open(table)
                .await?
                .get(key)?);
        }
        self.readers.get(env, scope, table, key, &self.blocks).await
    }
}

fn locked<T, R>(mutex: &Mutex<T>, f: impl FnOnce(&mut T) -> R) -> R {
    f(&mut mutex.lock().unwrap_or_else(PoisonError::into_inner))
}
