//! Point lookups at one published immutable base-store prefix.

use std::future::{Future, poll_fn};
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Arc;

use strata_substrate::{Env, Epoch, LogPosition};
use tokio::runtime::{Handle, Id};

use super::{
    SstRecord, SstStore, SstStoreError,
    cache::ReadCache,
    manifest::{ManifestScope, ManifestStore, SstManifest, SstRef},
};

/// A pinned manifest for reading the folded prefix.
pub struct BaseSnapshot<'a, E: Env> {
    source: SnapshotSource<'a, E>,
    scope: ManifestScope,
    pointer_epoch: Option<Epoch>,
    manifest: Option<SstManifest>,
}

enum SnapshotSource<'a, E: Env> {
    Fresh(&'a E),
    Cached {
        env: Arc<E>,
        cache: ReadCache,
        runtime: Id,
    },
}

impl<E: Env> SnapshotSource<'_, E> {
    fn env(&self) -> &E {
        match self {
            Self::Fresh(env) => env,
            Self::Cached { env, .. } => env,
        }
    }
}

impl<E: Env> BaseSnapshot<'static, E> {
    /// Pins the published base and enables bounded reader and block reuse.
    ///
    /// Load and perform point lookups on the same Tokio runtime. A fill can
    /// finish verifying the pinned digest even if its initiating lookup is cancelled.
    /// When a fill has too many distinct pending keys, extra keys return
    /// [`SstStoreError::ReaderFillBusy`] and can be retried.
    pub async fn load_cached(env: Arc<E>, scope: ManifestScope) -> Result<Self, SstStoreError> {
        let runtime = Handle::try_current().map_err(|_| SstStoreError::CacheRuntimeRequired)?;
        Self::load_from(
            SnapshotSource::Cached {
                env,
                cache: ReadCache::new(),
                runtime: runtime.id(),
            },
            scope,
        )
        .await
    }
}

impl<'a, E: Env> BaseSnapshot<'a, E> {
    /// Opens the currently published base without changing the pointer or writer epoch.
    pub async fn load(env: &'a E, scope: ManifestScope) -> Result<Self, SstStoreError> {
        Self::load_from(SnapshotSource::Fresh(env), scope).await
    }

    async fn load_from(
        source: SnapshotSource<'a, E>,
        scope: ManifestScope,
    ) -> Result<Self, SstStoreError> {
        let manifests = ManifestStore::new(source.env(), scope.clone())?;
        let pinned = manifests.load().await?;
        Ok(Self {
            source,
            scope,
            pointer_epoch: pinned.as_ref().map(|state| state.current.writer_epoch),
            manifest: pinned.and_then(|state| state.manifest),
        })
    }

    pub(crate) const fn pointer_epoch(&self) -> Option<Epoch> {
        self.pointer_epoch
    }

    /// Last committed log position represented by this base.
    #[must_use]
    pub fn applied_position(&self) -> LogPosition {
        self.manifest
            .as_ref()
            .map_or(LogPosition(0), |manifest| manifest.applied_position)
    }

    pub(crate) fn manifest(&self) -> Option<&SstManifest> {
        self.manifest.as_ref()
    }

    pub(crate) fn is_content_bound(&self) -> bool {
        self.manifest.as_ref().is_some_and(|manifest| {
            manifest.table_refs_verified
                && manifest
                    .levels
                    .iter()
                    .flatten()
                    .all(|table| table.content_sha256.is_some())
        })
    }

    /// Visits records in manifest order while holding at most one decoded block.
    /// After the visitor stops, still opens and verifies all remaining tables.
    pub(crate) async fn visit_records(
        &self,
        mut record: impl FnMut(SstRecord) -> ControlFlow<()>,
    ) -> Result<(), SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok(());
        };
        let tables = SstStore::new(self.source.env(), self.scope.clone());
        let mut visiting = true;
        'tables: for table in manifest.levels.iter().flatten() {
            let reader = tables.open(table).await?;
            if !reader.fits_prefix(manifest.applied_position, manifest.writer_epoch) {
                return Err(SstStoreError::BeyondAppliedPrefix(table.path.clone()));
            }
            if !visiting {
                continue;
            }
            for block in 0..reader.block_count() {
                for entry in reader.read_block(block)?.into_iter().flatten() {
                    if record(entry).is_break() {
                        visiting = false;
                        continue 'tables;
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns the newest record for a full stored key, including a tombstone.
    pub async fn get(&self, key: &[u8]) -> Result<Option<SstRecord>, SstStoreError> {
        let mut lookup = pin!(self.find_record(key));
        poll_fn(|cx| {
            // A pending lookup may be moved to a different executor before its next poll.
            self.check_lookup_runtime()?;
            lookup.as_mut().poll(cx)
        })
        .await
    }

    async fn find_record(&self, key: &[u8]) -> Result<Option<SstRecord>, SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok(None);
        };
        let mut newest: Option<SstRecord> = None;
        for table in candidates(manifest, key) {
            let Some(record) = self.read_record(table, key).await? else {
                continue;
            };
            if record.version.position > manifest.applied_position
                || record.version.epoch > manifest.writer_epoch
            {
                return Err(SstStoreError::BeyondAppliedPrefix(table.path.clone()));
            }
            if newest
                .as_ref()
                .is_none_or(|current| record.version > current.version)
            {
                newest = Some(record);
            }
        }
        Ok(newest)
    }

    fn check_lookup_runtime(&self) -> Result<(), SstStoreError> {
        if let SnapshotSource::Cached { runtime, .. } = &self.source {
            let current = Handle::try_current().map_err(|_| SstStoreError::CacheRuntimeRequired)?;
            if current.id() != *runtime {
                return Err(SstStoreError::CacheRuntimeMismatch);
            }
        }
        Ok(())
    }

    async fn read_record(
        &self,
        table: &SstRef,
        key: &[u8],
    ) -> Result<Option<SstRecord>, SstStoreError> {
        match &self.source {
            SnapshotSource::Cached { env, cache, .. } => {
                cache.get(env, &self.scope, table, key).await
            }
            SnapshotSource::Fresh(env) => Ok(SstStore::new(*env, self.scope.clone())
                .open(table)
                .await?
                .get(key)?),
        }
    }
}

fn candidates<'a, 'k>(
    manifest: &'a SstManifest,
    key: &'k [u8],
) -> impl Iterator<Item = &'a SstRef> + use<'a, 'k> {
    manifest
        .levels
        .iter()
        .enumerate()
        .flat_map(move |(level, tables)| {
            level_candidates(level, tables, key, manifest.table_refs_verified)
                .iter()
                .filter(move |table| !manifest.table_refs_verified || contains(table, key))
        })
}

fn level_candidates<'a>(
    level: usize,
    tables: &'a [SstRef],
    key: &[u8],
    verified: bool,
) -> &'a [SstRef] {
    if level == 0 || !verified {
        return tables;
    }
    let index = tables.partition_point(|table| table.max_key.as_ref() < key);
    tables.get(index..=index).unwrap_or_default()
}

fn contains(table: &SstRef, key: &[u8]) -> bool {
    table.min_key.as_ref() <= key && key <= table.max_key.as_ref()
}
