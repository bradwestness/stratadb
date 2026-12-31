//! SST folding, merged point reads, and TTL expiry sweeping for stateless [`OblogOwner`]
//! partitions (`O1`, `T1`).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{Env, LogPosition};

use crate::catalog::{IndexScope, IndexState, KeyspaceSchema};
use crate::doc::{
    CommittedMutation, DOC_RECORD_HEADER_BYTES, DeleteReason, DocLogRecord, DocRecordKind,
    DocumentVersion, MAX_BATCH_OPS, MAX_DOC_LOG_RECORD_BYTES, PreviousDocSnapshot,
    mutation_encoded_len,
};
use crate::index::{extract_index_key, is_local_index_key};
use crate::sst::manifest::{ManifestError, ManifestScope, ManifestStore};
use crate::sst::{BaseSnapshot, SstBuilder, SstError, SstRecord, SstStore};

use super::cache::OblogOverlayEntry;
use super::{OblogError, OblogOwner, WarmDocument};

/// Report returned by [`OblogOwner::sweep_expired`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OblogExpirySweepReport {
    pub deleted_count: usize,
    pub sst_tables_skipped: usize,
    pub sst_blocks_skipped: usize,
    pub sst_blocks_scanned: usize,
}

pub(super) fn record_to_warm(rec: &SstRecord) -> Option<WarmDocument> {
    let json = rec.value.as_ref()?.clone();
    Some(WarmDocument {
        json,
        epoch: rec.version.epoch,
        position: rec.version.position,
        updated_at_micros: rec.updated_at_micros,
        expiry: rec.expiry,
    })
}

impl OblogOwner {
    /// Returns the `ManifestScope` for this partition using its authoritative `head.generation`.
    pub fn manifest_scope(&self) -> Result<ManifestScope, OblogError> {
        let generation = NonZeroU64::new(self.head.generation).unwrap_or(NonZeroU64::MIN);
        Ok(ManifestScope::new(generation, &self.head.partition_id)
            .map_err(crate::doc::FoldError::Manifest)?)
    }

    /// Returns `true` when the active dirty overlay (or unfolded committed frame count) has
    /// reached the configured fold threshold.
    #[must_use]
    pub fn should_fold(&self) -> bool {
        !self.stepped_down
            && self.head.activated
            && !self.overlay.is_empty()
            && (self.overlay.len() >= self.policy.fold_threshold_entries
                || self.overlay_bytes >= self.policy.fold_threshold_bytes
                || self.committed.len() >= self.policy.max_committed_frames)
    }

    /// Folds the active in-memory overlay into one or more immutable L0 SSTs (splitting across
    /// multiple tables if the overlay exceeds `MAX_SST_BYTES`) and publishes an updated manifest
    /// prepending the new L0 tables in newest-first order while preserving all prior SST levels
    /// and inherited split lineage, then releases folded overlay memory and trims the frame tail.
    pub async fn fold_to_sst<E: Env>(&mut self, env: &E) -> Result<Option<u64>, OblogError> {
        self.require_active()?;
        if self.overlay.is_empty() {
            return Ok(None);
        }
        let scope = self.manifest_scope()?;
        let manifest_store =
            ManifestStore::new(env, scope.clone()).map_err(crate::doc::FoldError::Manifest)?;
        let writer = self.check_manifest_res(manifest_store.fence(&self.head).await)?;
        let reservation = self.check_manifest_res(writer.reserve().await)?;
        let prev_manifest = reservation
            .base_manifest()
            .await
            .map_err(crate::doc::FoldError::Manifest)?;

        let (tables, max_hlc_us) = build_overlay_ssts(&self.overlay)?;
        let sst_store = SstStore::new(env, scope);
        let mut new_refs = Vec::with_capacity(tables.len());
        for table_bytes in tables {
            let prepared = sst_store
                .prepare(table_bytes)
                .map_err(crate::doc::FoldError::Objects)?;
            let sst_ref = sst_store
                .upload(&prepared)
                .await
                .map_err(crate::doc::FoldError::Objects)?;
            new_refs.push(sst_ref);
        }

        let mut levels = prev_manifest
            .as_ref()
            .map_or_else(Vec::new, |m| m.levels.clone());
        if levels.is_empty() {
            levels.push(new_refs);
        } else {
            // SstManifest invariant: L0 is ordered newest-to-oldest.
            levels[0].splice(0..0, new_refs);
        }
        let prev_hlc = prev_manifest.as_ref().map_or(0, |m| m.applied_hlc_us);
        let applied_hlc_us = max_hlc_us.max(prev_hlc);
        let applied_position = self.commit_index.max(self.base_applied_position);

        let published = self.check_manifest_res(
            reservation
                .publish(applied_position, applied_hlc_us, levels)
                .await,
        )?;
        let version = published.manifest.map(|m| m.manifest_version.get());
        self.mark_folded(applied_position);
        Ok(version)
    }

    fn check_manifest_res<T>(&mut self, res: Result<T, ManifestError>) -> Result<T, OblogError> {
        match res {
            Ok(v) => Ok(v),
            Err(err @ ManifestError::Fenced(_)) => {
                self.stepped_down = true;
                Err(crate::doc::FoldError::Manifest(err).into())
            }
            Err(err) => Err(crate::doc::FoldError::Manifest(err).into()),
        }
    }

    /// Reads the latest committed version of `key`, checking the active overlay first, then the
    /// bounded LRU read cache, and finally the folded SST base in object storage on a cache miss.
    pub async fn get_document_merged<E: Env>(
        &mut self,
        env: &E,
        key: &[u8],
    ) -> Result<Option<WarmDocument>, OblogError> {
        if let Some(entry) = self.overlay.get(key) {
            return Ok(match entry {
                OblogOverlayEntry::Put(doc) => Some(doc.clone()),
                OblogOverlayEntry::Delete { .. } => None,
            });
        }
        if let Some(cached) = self.read_cache.get(key) {
            return Ok(Some(cached.clone()));
        }
        if !self.has_sst_base {
            return Ok(None);
        }
        let scope = self.manifest_scope()?;
        let snapshot = BaseSnapshot::load(env, scope)
            .await
            .map_err(crate::doc::FoldError::Objects)?;
        let Some(record) = snapshot
            .get(key)
            .await
            .map_err(crate::doc::FoldError::Objects)?
        else {
            return Ok(None);
        };
        let Some(warm) = record_to_warm(&record) else {
            return Ok(None);
        };
        self.read_cache
            .insert(Bytes::copy_from_slice(key), warm.clone());
        Ok(Some(warm))
    }

    /// Scans expired TTL documents across both overlay and SST base (skipping unaffected SST
    /// tables/blocks via `min_expires_at_us`), commits `DeleteReason::Expired` tombstones (plus
    /// corresponding local index deletions when `local_schema` is supplied), and returns stats.
    pub async fn sweep_expired<E: Env>(
        &mut self,
        env: &E,
        now_us: u64,
        local_schema: Option<&KeyspaceSchema>,
        batch_limit: usize,
    ) -> Result<OblogExpirySweepReport, OblogError> {
        self.require_active()?;
        let cap = batch_limit.max(1);
        let (expired, mut report) = self.collect_expired_candidates(env, now_us, cap).await?;
        if expired.is_empty() {
            return Ok(report);
        }
        let payloads = self
            .build_expired_commit_batches(env, expired, now_us, local_schema, &mut report)
            .await?;
        if !payloads.is_empty() {
            let _ = self.commit_batch(env, payloads).await?;
        }
        Ok(report)
    }

    async fn collect_expired_candidates<E: Env>(
        &self,
        env: &E,
        now_us: u64,
        cap: usize,
    ) -> Result<(BTreeMap<Bytes, WarmDocument>, OblogExpirySweepReport), OblogError> {
        let mut report = OblogExpirySweepReport::default();
        let mut candidate_keys = self.collect_overlay_expired_keys(now_us);
        let snapshot = if self.has_sst_base {
            Some(
                self.collect_sst_candidate_keys(env, now_us, &mut candidate_keys, &mut report)
                    .await?,
            )
        } else {
            None
        };
        let mut expired: BTreeMap<Bytes, WarmDocument> = BTreeMap::new();
        for key in candidate_keys {
            if expired.len() >= cap {
                break;
            }
            if let Some(doc) = self
                .verify_expired_candidate(&key, snapshot.as_ref(), now_us)
                .await?
            {
                expired.insert(key, doc);
            }
        }
        Ok((expired, report))
    }

    fn collect_overlay_expired_keys(&self, now_us: u64) -> BTreeSet<Bytes> {
        let mut keys = BTreeSet::new();
        for (key, entry) in &self.overlay {
            if !is_local_index_key(key)
                && let OblogOverlayEntry::Put(doc) = entry
                && doc.expiry.is_expired(now_us)
            {
                keys.insert(key.clone());
            }
        }
        keys
    }

    async fn collect_sst_candidate_keys<'a, E: Env>(
        &self,
        env: &'a E,
        now_us: u64,
        candidate_keys: &mut BTreeSet<Bytes>,
        report: &mut OblogExpirySweepReport,
    ) -> Result<BaseSnapshot<'a, E::PrimaryStore>, OblogError> {
        let scope = self.manifest_scope()?;
        let snap = BaseSnapshot::load(env, scope)
            .await
            .map_err(crate::doc::FoldError::Objects)?;
        let (sst_expired, stats) = snap
            .scan_expiring(now_us)
            .await
            .map_err(crate::doc::FoldError::Objects)?;
        report.sst_tables_skipped = stats.tables_skipped;
        report.sst_blocks_skipped = stats.blocks_skipped;
        report.sst_blocks_scanned = stats.blocks_scanned;
        for rec in sst_expired {
            if !self.overlay.contains_key(&rec.key) && !is_local_index_key(&rec.key) {
                candidate_keys.insert(rec.key);
            }
        }
        Ok(snap)
    }

    async fn verify_expired_candidate<S: strata_substrate::ObjectStore + 'static>(
        &self,
        key: &Bytes,
        snapshot: Option<&BaseSnapshot<'_, S>>,
        now_us: u64,
    ) -> Result<Option<WarmDocument>, OblogError> {
        if let Some(OblogOverlayEntry::Put(doc)) = self.overlay.get(key) {
            return Ok(doc.expiry.is_expired(now_us).then(|| doc.clone()));
        }
        if let Some(snap) = snapshot
            && let Some(latest) = snap
                .get(key)
                .await
                .map_err(crate::doc::FoldError::Objects)?
            && let Some(warm) = record_to_warm(&latest)
            && warm.expiry.is_expired(now_us)
        {
            return Ok(Some(warm));
        }
        Ok(None)
    }

    async fn build_expired_commit_batches<E: Env>(
        &mut self,
        env: &E,
        expired: BTreeMap<Bytes, WarmDocument>,
        now_us: u64,
        local_schema: Option<&KeyspaceSchema>,
        report: &mut OblogExpirySweepReport,
    ) -> Result<Vec<Bytes>, OblogError> {
        let now_i64 = i64::try_from(now_us).unwrap_or(i64::MAX);
        let mut payloads = Vec::new();
        let mut current: Vec<CommittedMutation> = Vec::new();
        let mut current_bytes = DOC_RECORD_HEADER_BYTES;
        for (key, doc) in expired {
            let mut group = Vec::new();
            group.push(CommittedMutation::Delete {
                key: key.clone(),
                previous: PreviousDocSnapshot {
                    json: doc.json.clone(),
                    version: DocumentVersion {
                        epoch: doc.epoch,
                        position: doc.position,
                    },
                    updated_at_micros: doc.updated_at_micros,
                    expiry: doc.expiry,
                },
                reason: DeleteReason::Expired,
            });
            if let Some(schema) = local_schema {
                append_expired_local_index_deletes(self, env, schema, &key, &doc, &mut group)
                    .await?;
            }
            let group_bytes: usize = group
                .iter()
                .try_fold(0usize, |acc, m| {
                    mutation_encoded_len(m).map(|n| acc.saturating_add(n))
                })
                .map_err(crate::doc::FoldError::Document)?;
            let would_exceed = !current.is_empty()
                && (current.len().saturating_add(group.len()) > MAX_BATCH_OPS
                    || current_bytes.saturating_add(group_bytes) > MAX_DOC_LOG_RECORD_BYTES);
            if would_exceed {
                payloads.push(encode_expired_batch(std::mem::take(&mut current), now_i64)?);
                current_bytes = DOC_RECORD_HEADER_BYTES;
            }
            current_bytes = current_bytes.saturating_add(group_bytes);
            current.extend(group);
            report.deleted_count += 1;
        }
        if !current.is_empty() {
            payloads.push(encode_expired_batch(current, now_i64)?);
        }
        Ok(payloads)
    }
}

fn encode_expired_batch(
    mutations: Vec<CommittedMutation>,
    now_i64: i64,
) -> Result<Bytes, OblogError> {
    let rec = DocLogRecord {
        kind: DocRecordKind::Batch,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_i64,
        mutations,
    };
    Ok(rec.encode().map_err(crate::doc::FoldError::Document)?)
}

async fn append_expired_local_index_deletes<E: Env>(
    owner: &mut OblogOwner,
    env: &E,
    schema: &KeyspaceSchema,
    source_key: &[u8],
    doc: &WarmDocument,
    out: &mut Vec<CommittedMutation>,
) -> Result<(), OblogError> {
    for idx in &schema.indexes {
        if idx.scope != IndexScope::Local || idx.state == IndexState::Dropping {
            continue;
        }
        let Ok(Some(idx_key)) = extract_index_key(schema, idx, source_key, &doc.json) else {
            continue;
        };
        if let Some(idx_doc) = owner.get_document_merged(env, &idx_key).await? {
            out.push(CommittedMutation::Delete {
                key: idx_key,
                previous: PreviousDocSnapshot {
                    json: idx_doc.json,
                    version: DocumentVersion {
                        epoch: idx_doc.epoch,
                        position: idx_doc.position,
                    },
                    updated_at_micros: idx_doc.updated_at_micros,
                    expiry: idx_doc.expiry,
                },
                reason: DeleteReason::Expired,
            });
        }
    }
    Ok(())
}

fn overlay_entry_to_sst_record(key: &Bytes, entry: &OblogOverlayEntry) -> (SstRecord, u64) {
    match entry {
        OblogOverlayEntry::Put(doc) => {
            let hlc = u64::try_from(doc.updated_at_micros).unwrap_or(0);
            (
                SstRecord {
                    key: key.clone(),
                    version: DocumentVersion {
                        epoch: doc.epoch,
                        position: doc.position,
                    },
                    updated_at_micros: doc.updated_at_micros,
                    value: Some(doc.json.clone()),
                    expiry: doc.expiry,
                },
                hlc,
            )
        }
        OblogOverlayEntry::Delete {
            epoch,
            position,
            updated_at_micros,
        } => {
            let hlc = u64::try_from(*updated_at_micros).unwrap_or(0);
            (
                SstRecord {
                    key: key.clone(),
                    version: DocumentVersion {
                        epoch: *epoch,
                        position: *position,
                    },
                    updated_at_micros: *updated_at_micros,
                    value: None,
                    expiry: crate::doc::DocumentExpiry::default(),
                },
                hlc,
            )
        }
    }
}

fn build_overlay_ssts(
    overlay: &BTreeMap<Bytes, OblogOverlayEntry>,
) -> Result<(Vec<Bytes>, u64), OblogError> {
    let mut tables = Vec::new();
    let mut builder = SstBuilder::new();
    let mut has_records = false;
    let mut max_hlc_us = 0_u64;
    for (key, entry) in overlay {
        let (rec, hlc) = overlay_entry_to_sst_record(key, entry);
        max_hlc_us = max_hlc_us.max(hlc);
        match builder.add(&rec) {
            Ok(()) => has_records = true,
            Err(SstError::SizeLimit { .. }) if has_records => {
                tables.push(builder.finish().map_err(crate::doc::FoldError::Encoding)?);
                builder = SstBuilder::new();
                builder.add(&rec).map_err(crate::doc::FoldError::Encoding)?;
                has_records = true;
            }
            Err(err) => return Err(crate::doc::FoldError::Encoding(err).into()),
        }
    }
    if has_records {
        tables.push(builder.finish().map_err(crate::doc::FoldError::Encoding)?);
    }
    Ok((tables, max_hlc_us))
}

/// Checks if a partition already has a published SST manifest in object storage.
pub(super) async fn load_existing_base_position<E: Env>(
    env: &E,
    generation: NonZeroU64,
    partition_id: &str,
) -> Result<(bool, LogPosition), OblogError> {
    let scope =
        ManifestScope::new(generation, partition_id).map_err(crate::doc::FoldError::Manifest)?;
    let store = ManifestStore::new(env, scope).map_err(crate::doc::FoldError::Manifest)?;
    match store
        .load()
        .await
        .map_err(crate::doc::FoldError::Manifest)?
    {
        Some(snap) => {
            let has_base = snap.manifest.is_some();
            let pos = snap
                .manifest
                .map_or(snap.current.applied_position, |m| m.applied_position);
            Ok((has_base, pos))
        }
        None => Ok((false, LogPosition(0))),
    }
}
