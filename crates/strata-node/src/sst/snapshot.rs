//! Point lookups at one published immutable base-store prefix.

use std::ops::ControlFlow;

use strata_substrate::{Env, Epoch, LogPosition};

use super::{
    SstRecord, SstStore, SstStoreError,
    manifest::{ManifestScope, ManifestStore, SstManifest, SstRef},
};

/// A pinned manifest for reading the folded prefix.
pub struct BaseSnapshot<'a, E: Env> {
    tables: SstStore<'a, E>,
    pointer_epoch: Option<Epoch>,
    manifest: Option<SstManifest>,
}

impl<'a, E: Env> BaseSnapshot<'a, E> {
    /// Opens the currently published base without changing the pointer or writer epoch.
    pub async fn load(env: &'a E, scope: ManifestScope) -> Result<Self, SstStoreError> {
        let manifests = ManifestStore::new(env, scope.clone())?;
        let pinned = manifests.load().await?;
        Ok(Self {
            tables: SstStore::new(env, scope),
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
        let mut visiting = true;
        'tables: for table in manifest.levels.iter().flatten() {
            let reader = self.tables.open(table).await?;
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
