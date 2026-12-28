//! Point lookups at one published immutable base-store prefix.

use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{Clock, Env, Epoch, LogPosition, ObjectPath, ObjectStore, StoreError};
use tokio::runtime::{Handle, Id};

use crate::object_io::MetadataIo;

use super::{
    SstReader, SstRecord, SstStoreError, TABLE_READ_TIMEOUT,
    cache::{FillAdmission, ReadCache},
    manifest::{ManifestScope, ManifestSnapshot, SstManifest, SstRef, io::load_snapshot},
    objects::TableReader,
};

const VERIFY_RETRY_DELAY: Duration = Duration::from_millis(50);

/// Telemetry from scanning a pinned SST base for expired documents (`T1`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SstExpiryScanStats {
    pub tables_skipped: usize,
    pub tables_scanned: usize,
    pub blocks_skipped: usize,
    pub blocks_scanned: usize,
}

/// A pinned manifest for reading the folded prefix.
pub struct BaseSnapshot<'a, S: ObjectStore> {
    source: SnapshotSource<'a, S>,
    scope: ManifestScope,
    pointer_epoch: Option<Epoch>,
    manifest: Option<SstManifest>,
}

enum SnapshotSource<'a, S> {
    Fresh(&'a S),
    Cached {
        store: Arc<S>,
        cache: ReadCache,
        runtime: Id,
    },
}

impl<S> SnapshotSource<'_, S> {
    fn store(&self) -> &S {
        match self {
            Self::Fresh(store) => store,
            Self::Cached { store, .. } => store,
        }
    }
}

impl<S: ObjectStore + 'static> BaseSnapshot<'static, S> {
    /// Pins the published base and enables bounded reader and block reuse.
    ///
    /// Load and perform point lookups on the same Tokio runtime. A fill can
    /// finish verifying the pinned digest even if its initiating lookup is cancelled.
    /// Cold fills have a ten-second I/O deadline on the supplied clock.
    /// When a fill has too many distinct pending keys, extra keys return
    /// [`SstStoreError::ReaderFillBusy`] and can be retried.
    pub async fn load_cached(
        store: Arc<S>,
        scope: ManifestScope,
        clock: Arc<impl Clock + 'static>,
    ) -> Result<Self, SstStoreError> {
        Self::load_from(Self::cached_source(store, clock)?, scope).await
    }

    pub(crate) fn pin_published(
        store: Arc<S>,
        scope: ManifestScope,
        clock: Arc<impl Clock + 'static>,
        published: ManifestSnapshot,
    ) -> Result<Self, SstStoreError> {
        Ok(Self::from_snapshot(
            Self::cached_source(store, clock)?,
            scope,
            Some(published),
        ))
    }

    pub(crate) fn pin_checkpoint(
        store: Arc<S>,
        scope: ManifestScope,
        clock: Arc<impl Clock + 'static>,
        manifest: SstManifest,
    ) -> Result<Self, SstStoreError> {
        Ok(Self {
            source: Self::cached_source(store, clock)?,
            scope,
            pointer_epoch: None,
            manifest: Some(manifest),
        })
    }

    fn cached_source(
        store: Arc<S>,
        clock: Arc<impl Clock + 'static>,
    ) -> Result<SnapshotSource<'static, S>, SstStoreError> {
        let runtime = Handle::try_current().map_err(|_| SstStoreError::CacheRuntimeRequired)?;
        Ok(SnapshotSource::Cached {
            store,
            cache: ReadCache::new(clock),
            runtime: runtime.id(),
        })
    }
}

impl<'a, S: ObjectStore> BaseSnapshot<'a, S> {
    /// Opens the currently published base without changing the pointer or writer epoch.
    pub async fn load<E: Env<PrimaryStore = S>>(
        env: &'a E,
        scope: ManifestScope,
    ) -> Result<Self, SstStoreError> {
        Self::load_from(SnapshotSource::Fresh(env.primary_store()), scope).await
    }

    async fn load_from(
        source: SnapshotSource<'a, S>,
        scope: ManifestScope,
    ) -> Result<Self, SstStoreError> {
        let pinned = load_snapshot(
            source.store(),
            &scope,
            &scope.current_path()?,
            MetadataIo::Direct,
        )
        .await?;
        Ok(Self::from_snapshot(source, scope, pinned))
    }

    fn from_snapshot(
        source: SnapshotSource<'a, S>,
        scope: ManifestScope,
        pinned: Option<ManifestSnapshot>,
    ) -> Self {
        Self {
            source,
            scope,
            pointer_epoch: pinned.as_ref().map(|state| state.current.writer_epoch),
            manifest: pinned.and_then(|state| state.manifest),
        }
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

    fn table_reader(&self) -> TableReader<'_, S> {
        match &self.source {
            SnapshotSource::Fresh(store) => TableReader::new(*store, &self.scope),
            SnapshotSource::Cached { store, .. } => {
                TableReader::pinned(store.as_ref(), &self.scope)
            }
        }
    }

    /// Reuses a previously verified base's exact references when both snapshots
    /// cover the same prefix in the same store without tightening the bounds.
    pub(crate) async fn verify_tables(
        &self,
        clock: &impl Clock,
        verified_base: Option<&Self>,
    ) -> Result<(), SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok(());
        };
        let inherited = self.inherited_references(manifest, verified_base);
        let tables = self.table_reader();
        for table in manifest.levels.iter().flatten() {
            if inherited.get(&table.path) == Some(&table) {
                continue;
            }
            tokio::select! {
                biased;
                () = clock.sleep(TABLE_READ_TIMEOUT) => {
                    return Err(StoreError::Unavailable(
                        format!("SST startup verification timed out for {}", table.path)
                    ).into());
                }
                verified = Self::verify_table(&tables, manifest, table, clock) => verified?,
            }
        }
        Ok(())
    }

    fn inherited_references<'b>(
        &self,
        manifest: &SstManifest,
        verified_base: Option<&'b Self>,
    ) -> BTreeMap<&'b ObjectPath, &'b SstRef> {
        let Some(prior) = verified_base
            .filter(|base| {
                self.scope == base.scope && std::ptr::eq(self.source.store(), base.source.store())
            })
            .and_then(Self::manifest)
            .filter(|prior| prior.is_content_bound() && prior.prefix() == manifest.prefix())
        else {
            return BTreeMap::new();
        };
        let (position, epoch) = manifest.table_version_limits();
        let (prior_position, prior_epoch) = prior.table_version_limits();
        if position < prior_position || epoch < prior_epoch {
            return BTreeMap::new();
        }
        prior
            .levels
            .iter()
            .flatten()
            .map(|table| (&table.path, table))
            .collect()
    }

    async fn verify_table(
        tables: &TableReader<'_, S>,
        manifest: &SstManifest,
        table: &SstRef,
        clock: &impl Clock,
    ) -> Result<(), SstStoreError> {
        loop {
            match Self::open_at_prefix(tables, manifest, table).await {
                Ok(_) => return Ok(()),
                // Pinned readback can report busy while another verifier holds
                // admission for this object. The caller bounds all attempts.
                Err(SstStoreError::Store(StoreError::Unavailable(_))) => {
                    clock.sleep(VERIFY_RETRY_DELAY).await;
                }
                Err(error) => return Err(error),
            }
        }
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
        let tables = self.table_reader();
        let mut visiting = true;
        'tables: for table in manifest.levels.iter().flatten() {
            let reader = Self::open_at_prefix(&tables, manifest, table).await?;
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

    async fn open_at_prefix(
        tables: &TableReader<'_, S>,
        manifest: &SstManifest,
        table: &SstRef,
    ) -> Result<SstReader, SstStoreError> {
        let reader = tables.open(table).await?;
        let (position, epoch) = manifest.table_version_limits();
        if !reader.fits_prefix(position, epoch) {
            return Err(SstStoreError::BeyondAppliedPrefix(table.path.clone()));
        }
        Ok(reader)
    }

    /// Scans only SST tables and v2 blocks whose `min_expires_at_us <= now_us` (`T1`),
    /// returning every potentially expired live record without decompressing unaffected blocks.
    pub(crate) async fn scan_expiring(
        &self,
        now_us: u64,
    ) -> Result<(Vec<SstRecord>, SstExpiryScanStats), SstStoreError> {
        let mut stats = SstExpiryScanStats::default();
        let Some(manifest) = &self.manifest else {
            return Ok((Vec::new(), stats));
        };
        let tables = self.table_reader();
        let mut expired = Vec::new();
        for table in manifest.levels.iter().flatten() {
            if table.min_expires_at_us.is_none_or(|ts| ts > now_us) {
                stats.tables_skipped += 1;
                continue;
            }
            stats.tables_scanned += 1;
            let reader = Self::open_at_prefix(&tables, manifest, table).await?;
            for block in 0..reader.block_count() {
                if reader
                    .block_min_expires_at_us(block)
                    .is_none_or(|ts| ts > now_us)
                {
                    stats.blocks_skipped += 1;
                    continue;
                }
                stats.blocks_scanned += 1;
                for record in reader.read_block(block)?.into_iter().flatten() {
                    if record.value.is_some() && record.expiry.is_expired(now_us) {
                        expired.push(record);
                    }
                }
            }
        }
        Ok((expired, stats))
    }

    /// Scans all latest records (including tombstones) within half-open `[start, end)`.
    /// An empty `end` represents an unbounded upper bound.
    pub(crate) async fn scan_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<BTreeMap<bytes::Bytes, SstRecord>, SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok(BTreeMap::new());
        };
        let tables = self.table_reader();
        let mut merged: BTreeMap<bytes::Bytes, SstRecord> = BTreeMap::new();
        for table in manifest.levels.iter().flatten() {
            if !table_overlaps_range(table, start, end) {
                continue;
            }
            let reader = Self::open_at_prefix(&tables, manifest, table).await?;
            for block in 0..reader.block_count() {
                if !block_overlaps_range(&reader, block, start, end) {
                    continue;
                }
                for record in reader.read_block(block)?.into_iter().flatten() {
                    if !key_in_range(&record.key, start, end) {
                        continue;
                    }
                    let replace = merged
                        .get(&record.key)
                        .is_none_or(|prev| record.version > prev.version);
                    if replace {
                        let key = bytes::Bytes::copy_from_slice(&record.key);
                        let value = record.value.map(|v| bytes::Bytes::copy_from_slice(&v));
                        merged.insert(
                            key.clone(),
                            SstRecord {
                                key,
                                value,
                                ..record
                            },
                        );
                    }
                }
            }
        }
        Ok(merged)
    }
}

fn key_in_range(key: &[u8], start: &[u8], end: &[u8]) -> bool {
    key >= start && (end.is_empty() || key < end)
}

fn table_overlaps_range(table: &SstRef, start: &[u8], end: &[u8]) -> bool {
    table.max_key.as_ref() >= start && (end.is_empty() || table.min_key.as_ref() < end)
}

fn block_overlaps_range(reader: &SstReader, block: usize, start: &[u8], end: &[u8]) -> bool {
    let Some(bounds) = reader.block_keys(block) else {
        return false;
    };
    *bounds.end() >= start && (end.is_empty() || *bounds.start() < end)
}

impl<S: ObjectStore + 'static> BaseSnapshot<'_, S> {
    /// Returns the newest record for a full stored key, including a tombstone.
    pub async fn get(&self, key: &[u8]) -> Result<Option<SstRecord>, SstStoreError> {
        self.lookup(key, FillAdmission::Wait).await
    }

    pub(crate) async fn lookup(
        &self,
        key: &[u8],
        admission: FillAdmission,
    ) -> Result<Option<SstRecord>, SstStoreError> {
        let mut lookup = pin!(self.find_record(key, admission));
        poll_fn(|cx| {
            // A pending lookup may be moved to a different executor before its next poll.
            self.check_lookup_runtime()?;
            lookup.as_mut().poll(cx)
        })
        .await
    }

    async fn find_record(
        &self,
        key: &[u8],
        admission: FillAdmission,
    ) -> Result<Option<SstRecord>, SstStoreError> {
        let Some(manifest) = &self.manifest else {
            return Ok(None);
        };
        let (position, epoch) = manifest.table_version_limits();
        let mut newest: Option<SstRecord> = None;
        for table in candidates(manifest, key) {
            let Some(record) = self.read_record(table, key, admission).await? else {
                continue;
            };
            if record.version.position > position || record.version.epoch > epoch {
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

    pub(crate) fn check_lookup_runtime(&self) -> Result<(), SstStoreError> {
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
        admission: FillAdmission,
    ) -> Result<Option<SstRecord>, SstStoreError> {
        match &self.source {
            SnapshotSource::Cached { store, cache, .. } => {
                cache.get(store, &self.scope, table, key, admission).await
            }
            SnapshotSource::Fresh(store) => Ok(TableReader::new(*store, &self.scope)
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
