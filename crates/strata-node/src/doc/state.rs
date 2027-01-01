//! Committed document state layered over an optional immutable base.

use std::{any::Any, collections::BTreeMap, future::Future, pin::Pin, sync::Arc, time::Duration};

use bytes::Bytes;
use strata_substrate::{LogPosition, MonoTime, ObjectStore};

use crate::sst::{
    BaseSnapshot, FillAdmission, SstExpiryScanStats, SstRecord, SstScanStats,
    manifest::{ManifestPrefix, SstManifest},
};

use super::{
    DocError, DocLogRecord, DocumentExpiry, DocumentVersion, PartitionDocumentStore, StoredDocument,
};

mod reads;
use reads::ReadSource;
pub use reads::{ColdMutationRead, MutationReads, OwnerRead, PointRead};

type BaseLookup<'a> =
    Pin<Box<dyn Future<Output = Result<Option<StoredDocument>, DocError>> + Send + 'a>>;
type BaseExpiryScan<'a> = Pin<
    Box<dyn Future<Output = Result<(Vec<SstRecord>, SstExpiryScanStats), DocError>> + Send + 'a>,
>;
type BaseRangeScan<'a> = Pin<
    Box<
        dyn Future<Output = Result<(BTreeMap<Bytes, SstRecord>, SstScanStats), DocError>>
            + Send
            + 'a,
    >,
>;
type BaseSeek<'a> =
    Pin<Box<dyn Future<Output = Result<(Option<SstRecord>, SstScanStats), DocError>> + Send + 'a>>;

trait DocumentBase: Any + Send + Sync {
    fn lookup<'a>(&'a self, key: &'a [u8], admission: FillAdmission) -> BaseLookup<'a>;
    fn scan_expiring(&self, now_us: u64) -> BaseExpiryScan<'_>;
    fn scan_range_with_stats<'a>(&'a self, start: &'a [u8], end: &'a [u8]) -> BaseRangeScan<'a>;
    fn seek_ge<'a>(&'a self, seek_key: &'a [u8], end: &'a [u8]) -> BaseSeek<'a>;
    fn seek_lt<'a>(&'a self, start: &'a [u8], seek_end: &'a [u8]) -> BaseSeek<'a>;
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
                    expiry: record.expiry,
                })
            }))
        })
    }

    fn scan_expiring(&self, now_us: u64) -> BaseExpiryScan<'_> {
        Box::pin(async move { Ok(self.scan_expiring(now_us).await?) })
    }

    fn scan_range_with_stats<'a>(&'a self, start: &'a [u8], end: &'a [u8]) -> BaseRangeScan<'a> {
        Box::pin(async move { Ok(self.scan_range_with_stats(start, end).await?) })
    }

    fn seek_ge<'a>(&'a self, seek_key: &'a [u8], end: &'a [u8]) -> BaseSeek<'a> {
        Box::pin(async move { Ok(self.seek_ge(seek_key, end).await?) })
    }

    fn seek_lt<'a>(&'a self, start: &'a [u8], seek_end: &'a [u8]) -> BaseSeek<'a> {
        Box::pin(async move { Ok(self.seek_lt(start, seek_end).await?) })
    }
}

#[derive(Clone, Default)]
pub(super) struct DocumentState {
    live: BTreeMap<Bytes, StoredDocument>,
    deleted: BTreeMap<Bytes, LogPosition>,
    overlay_bytes: usize,
    oldest_unfolded_at: Option<MonoTime>,
    base: Option<Arc<dyn DocumentBase>>,
    base_version: u64,
    base_prefix: Option<ManifestPrefix>,
    // A new store or folded prefix invalidates detached mutation reads. Verified
    // compaction changes the SST layout while preserving this prefix's contents.
    base_identity: Arc<()>,
    keep_tombstones: bool,
}

impl DocumentState {
    pub(super) const fn base_version(&self) -> u64 {
        self.base_version
    }

    pub(super) fn base_snapshot<S: ObjectStore + 'static>(
        &self,
    ) -> Option<Arc<BaseSnapshot<'static, S>>> {
        let base: Arc<dyn Any + Send + Sync> = self.base.as_ref()?.clone();
        base.downcast().ok()
    }

    pub(super) fn enable_overlay(&mut self) {
        self.keep_tombstones = true;
    }

    pub(super) fn install_base<S: ObjectStore + 'static>(
        &mut self,
        base: Arc<BaseSnapshot<'static, S>>,
    ) {
        let prefix = base.manifest().map(SstManifest::prefix);
        if prefix != self.base_prefix {
            self.base_identity = Arc::default();
        }
        self.base_version = base
            .manifest()
            .map_or(0, |manifest| manifest.manifest_version.get());
        self.base_prefix = prefix;
        self.base = Some(base);
    }

    pub(super) fn advance_base<S: ObjectStore + 'static>(
        &mut self,
        base: Arc<BaseSnapshot<'static, S>>,
    ) -> bool {
        let Some(manifest) = base.manifest() else {
            return false;
        };
        let covered = manifest.applied_position;
        let previous = self
            .base_prefix
            .map_or(LogPosition(0), |prefix| prefix.applied_position);
        // Rebuilt checkpoints can have newer object versions than folds at later log positions.
        if !self.keep_tombstones
            || (covered, manifest.manifest_version.get()) <= (previous, self.base_version)
        {
            return false;
        }
        self.live.retain(|_, row| row.version.position > covered);
        self.deleted.retain(|_, position| *position > covered);
        self.overlay_bytes = self.overlay_cost();
        if self.live.is_empty() && self.deleted.is_empty() {
            self.oldest_unfolded_at = None;
        }
        self.install_base(base);
        true
    }

    pub(super) const fn memtable_bytes(&self) -> u64 {
        self.overlay_bytes as u64
    }

    pub(super) fn base_applied_position(&self) -> LogPosition {
        self.base_prefix
            .map_or(LogPosition(0), |prefix| prefix.applied_position)
    }

    pub(super) fn note_unfolded_write(&mut self, now: MonoTime) {
        if self.oldest_unfolded_at.is_none() && (!self.live.is_empty() || !self.deleted.is_empty())
        {
            self.oldest_unfolded_at = Some(now);
        }
    }

    pub(super) fn note_base_advanced(&mut self, now: MonoTime) {
        if self.live.is_empty() && self.deleted.is_empty() {
            self.oldest_unfolded_at = None;
        } else {
            self.oldest_unfolded_at = Some(now);
        }
    }

    pub(super) fn fold_age(&self, now: MonoTime) -> Duration {
        self.oldest_unfolded_at.map_or(Duration::ZERO, |first| {
            Duration::from_nanos(now.0.saturating_sub(first.0))
        })
    }

    // Charge a fixed allowance for BTreeMap nodes and row/Bytes metadata in
    // addition to the owned key and document buffers.
    fn row_cost(key: &Bytes, json: Option<&Bytes>) -> usize {
        256 + key.len() + json.map_or(0, Bytes::len)
    }

    pub(super) fn overlay_cost(&self) -> usize {
        self.live
            .iter()
            .map(|(key, row)| Self::row_cost(key, Some(&row.json)))
            .chain(self.deleted.keys().map(|key| Self::row_cost(key, None)))
            .sum()
    }

    pub(super) fn apply_bounded(
        &mut self,
        version: DocumentVersion,
        record: &DocLogRecord,
        used: usize,
        limit: usize,
    ) -> Result<usize, DocError> {
        // Only the final effect for each key survives this atomic journal record.
        let effects: BTreeMap<_, _> = record
            .mutations
            .iter()
            .filter_map(super::CommittedMutation::effect_with_expiry)
            .collect();
        let next = effects.iter().fold(used, |bytes, (&key, &value)| {
            bytes - self.current_row_cost(key) + Self::row_cost(key, value.map(|(json, _)| json))
        });
        if next > limit {
            return Err(DocError::ReplicaOverlayFull { limit });
        }
        for (key, value) in effects {
            self.apply(key, value, version, record.updated_at_micros);
        }
        Ok(next)
    }

    fn current_row_cost(&self, key: &Bytes) -> usize {
        self.live.get(key).map_or_else(
            || {
                self.deleted
                    .get(key)
                    .map_or(0, |_| Self::row_cost(key, None))
            },
            |row| Self::row_cost(key, Some(&row.json)),
        )
    }

    pub(super) fn load_documents(&mut self, live: BTreeMap<Bytes, StoredDocument>) {
        self.live = live;
        self.overlay_bytes = self.overlay_cost();
    }

    pub(super) fn live_documents(&self) -> &BTreeMap<Bytes, StoredDocument> {
        &self.live
    }

    pub(super) fn tombstones(&self) -> &BTreeMap<Bytes, LogPosition> {
        &self.deleted
    }

    pub(super) async fn scan_base_expiring(
        &self,
        now_us: u64,
    ) -> Result<(Vec<SstRecord>, SstExpiryScanStats), DocError> {
        let Some(base) = &self.base else {
            return Ok((Vec::new(), SstExpiryScanStats::default()));
        };
        base.scan_expiring(now_us).await
    }

    pub(super) async fn scan_base_range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<BTreeMap<Bytes, SstRecord>, DocError> {
        Ok(self.scan_base_range_with_stats(start, end).await?.0)
    }

    pub(super) async fn scan_base_range_with_stats(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> Result<(BTreeMap<Bytes, SstRecord>, SstScanStats), DocError> {
        let Some(base) = &self.base else {
            return Ok((BTreeMap::new(), SstScanStats::default()));
        };
        base.scan_range_with_stats(start, end).await
    }

    pub(super) async fn seek_base_ge(
        &self,
        seek_key: &[u8],
        end: &[u8],
    ) -> Result<(Option<SstRecord>, SstScanStats), DocError> {
        let Some(base) = &self.base else {
            return Ok((None, SstScanStats::default()));
        };
        base.seek_ge(seek_key, end).await
    }

    pub(super) async fn seek_base_lt(
        &self,
        start: &[u8],
        seek_end: &[u8],
    ) -> Result<(Option<SstRecord>, SstScanStats), DocError> {
        let Some(base) = &self.base else {
            return Ok((None, SstScanStats::default()));
        };
        base.seek_lt(start, seek_end).await
    }

    pub(super) fn resident_document_count(&self) -> usize {
        self.live.len()
    }

    pub(super) const fn has_base(&self) -> bool {
        self.base.is_some()
    }

    pub(super) fn apply_record(&mut self, version: DocumentVersion, record: &DocLogRecord) {
        for (key, value) in record
            .mutations
            .iter()
            .filter_map(super::CommittedMutation::effect_with_expiry)
        {
            self.apply(key, value, version, record.updated_at_micros);
        }
    }

    fn apply(
        &mut self,
        key: &Bytes,
        value: Option<(&Bytes, DocumentExpiry)>,
        version: DocumentVersion,
        updated_at_micros: i64,
    ) {
        let prev = self.current_row_cost(key);
        if let Some((json, expiry)) = value {
            self.deleted.remove(key);
            self.live.insert(
                key.clone(),
                StoredDocument {
                    key: key.clone(),
                    json: json.clone(),
                    version,
                    updated_at_micros,
                    expiry,
                },
            );
            self.overlay_bytes = self
                .overlay_bytes
                .saturating_sub(prev)
                .saturating_add(Self::row_cost(key, Some(json)));
        } else {
            self.live.remove(key);
            if self.keep_tombstones {
                self.deleted.insert(key.clone(), version.position);
                self.overlay_bytes = self
                    .overlay_bytes
                    .saturating_sub(prev)
                    .saturating_add(Self::row_cost(key, None));
            } else {
                self.overlay_bytes = self.overlay_bytes.saturating_sub(prev);
            }
        }
    }

    fn base_for_key(&self, key: &[u8]) -> Option<&Arc<dyn DocumentBase>> {
        self.base
            .as_ref()
            .filter(|_| !self.deleted.contains_key(key))
    }

    pub(super) async fn mutation_before_image(
        &self,
        key: &[u8],
        reads: Option<&MutationReads>,
    ) -> Result<Option<StoredDocument>, DocError> {
        if let Some(document) = self.live.get(key) {
            return Ok(Some(document.clone()));
        }
        if let Some(base) = self.base_for_key(key) {
            if let Some(reads) = reads {
                return reads.before_image(&self.base_identity, base, key);
            }
            // A cold read already in flight must not stall the owner lock.
            return base.lookup(key, FillAdmission::Immediate).await;
        }
        Ok(None)
    }

    pub(super) async fn live_before_image(
        &self,
        key: &[u8],
        reads: Option<&MutationReads>,
        effective_now_us: u64,
    ) -> Result<Option<StoredDocument>, DocError> {
        Ok(self
            .mutation_before_image(key, reads)
            .await?
            .filter(|doc| !doc.is_expired(effective_now_us)))
    }

    pub(super) fn capture(
        &self,
        key: &[u8],
        position: LogPosition,
        effective_now_us: u64,
    ) -> PointRead {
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
        PointRead {
            state,
            position,
            effective_now_us,
        }
    }
}

#[cfg(test)]
mod tests {
    use strata_substrate::Epoch;

    use super::*;
    use crate::doc::{CommittedMutation, DocRecordKind};

    #[test]
    fn follower_overlay_budget_counts_final_batch_effects_atomically() {
        let key = Bytes::from_static(b"key");
        let small = Bytes::from_static(b"{}");
        let large = Bytes::from_static(br#"{"value":42}"#);
        let put = |json: &Bytes| CommittedMutation::Put {
            key: key.clone(),
            new_json: json.clone(),
            previous: None,
            expiry: DocumentExpiry::default(),
        };
        let mut record = DocLogRecord {
            kind: DocRecordKind::Batch,
            updated_at_micros: 0,
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: vec![put(&large), put(&small)],
        };
        let version = DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(1),
        };
        let limit = DocumentState::row_cost(&key, Some(&small));
        let mut state = DocumentState::default();
        state.enable_overlay();
        assert_eq!(
            state.apply_bounded(version, &record, 0, limit).unwrap(),
            limit
        );
        record.mutations.push(put(&large));
        assert!(matches!(
            state.apply_bounded(version, &record, limit, limit),
            Err(DocError::ReplicaOverlayFull { .. })
        ));
        assert_eq!(state.live.get(&key).unwrap().json, small);
        assert_eq!(state.overlay_cost(), limit);
    }
}
