//! Point lookups at one published immutable base-store prefix.

use strata_substrate::{Env, LogPosition};

use super::{
    SstRecord, SstStore, SstStoreError,
    manifest::{ManifestScope, ManifestStore, SstManifest, SstRef},
};

/// A pinned manifest for reading the folded prefix.
pub struct BaseSnapshot<'a, E: Env> {
    tables: SstStore<'a, E>,
    manifest: Option<SstManifest>,
}

impl<'a, E: Env> BaseSnapshot<'a, E> {
    /// Opens the currently published base without changing the pointer or writer epoch.
    pub async fn load(env: &'a E, scope: ManifestScope) -> Result<Self, SstStoreError> {
        let manifests = ManifestStore::new(env, scope.clone())?;
        let manifest = manifests.load().await?.and_then(|state| state.manifest);
        Ok(Self {
            tables: SstStore::new(env, scope),
            manifest,
        })
    }

    /// Last committed log position represented by this base.
    #[must_use]
    pub fn applied_position(&self) -> LogPosition {
        self.manifest
            .as_ref()
            .map_or(LogPosition(0), |manifest| manifest.applied_position)
    }

    /// Returns the newest record for a full stored key, including a tombstone.
    pub async fn get(&self, key: &[u8]) -> Result<Option<SstRecord>, SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok(None);
        };
        let mut newest: Option<SstRecord> = None;
        for table in candidates(manifest, key) {
            let Some(record) = self.tables.open(table).await?.get(key)? else {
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
