//! Background TTL expiry sweeper (`T1`, `I8`, `I14`).
//!
//! Scans resident memtable rows and SST v2 blocks whose `min_expires_at_us <= now_us`
//! (skipping unaffected tables and blocks without decompressing them), verifies each
//! candidate against authoritative live state so newer live writes or tombstones in
//! skipped levels can never be clobbered, and commits bounded `DeleteReason::Expired`
//! tombstones carrying exact full before-images (`I8`/`I14`).

use std::collections::BTreeSet;

use bytes::Bytes;
use strata_substrate::Env;

use super::error::DocError;
use super::record::{
    CommittedMutation, DOC_RECORD_HEADER_BYTES, DocLogRecord, DocRecordKind, PreviousDocSnapshot,
    mutation_encoded_len,
};
use super::store::PartitionDocumentStore;
use super::ttl::DeleteReason;
use super::types::{DocumentVersion, MAX_BATCH_OPS, MAX_DOC_LOG_RECORD_BYTES, StoredDocument};

/// Default maximum expired documents deleted in a single background sweep pass.
pub const DEFAULT_MAX_EXPIRED_DELETES_PER_SWEEP: usize = 256;

/// Configuration for one background TTL expiry sweep pass (`T1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpirySweepConfig {
    /// Maximum expired documents to tombstone in one sweep pass (must be `>= 1`).
    pub max_deletes_per_sweep: usize,
}

impl Default for ExpirySweepConfig {
    fn default() -> Self {
        Self {
            max_deletes_per_sweep: DEFAULT_MAX_EXPIRED_DELETES_PER_SWEEP,
        }
    }
}

/// Summary of one background TTL expiry sweep pass (`T1`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExpirySweepReport {
    pub scanned_memtable_keys: usize,
    pub sst_tables_skipped: usize,
    pub sst_tables_scanned: usize,
    pub sst_blocks_skipped: usize,
    pub sst_blocks_scanned: usize,
    pub expired_candidates: usize,
    pub deleted_count: usize,
    pub committed_versions: Vec<DocumentVersion>,
}

impl PartitionDocumentStore {
    /// Runs one bounded TTL expiry sweep pass, skipping unaffected SST v2 tables and blocks
    /// (`min_expires_at_us > now_us`) and committing `DeleteReason::Expired` tombstones with
    /// exact full before-images (`I8`/`I14`/`T1`).
    pub async fn sweep_expired<E: Env>(
        &mut self,
        env: &E,
        config: &ExpirySweepConfig,
    ) -> Result<ExpirySweepReport, DocError> {
        if config.max_deletes_per_sweep == 0 {
            return Err(DocError::InvalidRequest(
                "max_deletes_per_sweep must be >= 1".to_owned(),
            ));
        }
        self.prepare_mutation(env).await?;
        let now_us = self.effective_expiry_now_us(env);

        let mut report = ExpirySweepReport {
            scanned_memtable_keys: self.state.live_documents().len(),
            ..ExpirySweepReport::default()
        };
        let candidates = self.collect_expired_candidates(now_us, &mut report).await?;
        report.expired_candidates = candidates.len();
        if candidates.is_empty() {
            return Ok(report);
        }

        let verified = self
            .verify_expired_before_images(candidates, now_us, config.max_deletes_per_sweep)
            .await?;
        if verified.is_empty() {
            return Ok(report);
        }

        let chunks = pack_delete_chunks(verified, DeleteReason::Expired)?;
        for mutations in chunks {
            let count = mutations.len();
            let kind = if count == 1 {
                DocRecordKind::Delete
            } else {
                DocRecordKind::Batch
            };
            let record = DocLogRecord {
                kind,
                updated_at_micros: self.next_hlc_micros(env),
                request_fingerprint: 0,
                idempotency_key: None,
                mutations,
            };
            let committed = self.commit_and_apply_record(env, record, |_| true).await?;
            report.deleted_count += count;
            report.committed_versions.push(committed.version);
        }
        Ok(report)
    }

    async fn collect_expired_candidates(
        &self,
        now_us: u64,
        report: &mut ExpirySweepReport,
    ) -> Result<BTreeSet<Bytes>, DocError> {
        let mut candidates = BTreeSet::new();
        for (key, doc) in self.state.live_documents() {
            if doc.is_expired(now_us) {
                candidates.insert(key.clone());
            }
        }
        let (sst_records, stats) = self.state.scan_base_expiring(now_us).await?;
        report.sst_tables_skipped = stats.tables_skipped;
        report.sst_tables_scanned = stats.tables_scanned;
        report.sst_blocks_skipped = stats.blocks_skipped;
        report.sst_blocks_scanned = stats.blocks_scanned;
        for record in sst_records {
            if self.state.tombstones().contains_key(&record.key) {
                continue;
            }
            if let Some(mem_doc) = self.state.live_documents().get(&record.key)
                && !mem_doc.is_expired(now_us)
            {
                continue;
            }
            candidates.insert(Bytes::copy_from_slice(&record.key));
        }
        Ok(candidates)
    }

    async fn verify_expired_before_images(
        &self,
        candidates: BTreeSet<Bytes>,
        now_us: u64,
        limit: usize,
    ) -> Result<Vec<StoredDocument>, DocError> {
        let mut verified = Vec::new();
        for key in candidates {
            if verified.len() >= limit {
                break;
            }
            let Some(current) = self.state.mutation_before_image(&key, None).await? else {
                continue;
            };
            if current.is_expired(now_us) {
                verified.push(current);
            }
        }
        Ok(verified)
    }
}

/// Packs document deletions into chunks fitting within `MAX_BATCH_OPS` and `MAX_DOC_LOG_RECORD_BYTES`.
pub(super) fn pack_delete_chunks(
    docs: Vec<StoredDocument>,
    reason: DeleteReason,
) -> Result<Vec<Vec<CommittedMutation>>, DocError> {
    let mut chunks = Vec::new();
    let mut current = Vec::new();
    let mut current_bytes = DOC_RECORD_HEADER_BYTES;

    for doc in docs {
        let mutation = CommittedMutation::Delete {
            key: doc.key,
            previous: PreviousDocSnapshot {
                json: doc.json,
                version: doc.version,
                updated_at_micros: doc.updated_at_micros,
                expiry: doc.expiry,
            },
            reason,
        };
        let len = mutation_encoded_len(&mutation)?;
        if !current.is_empty()
            && (current.len() >= MAX_BATCH_OPS
                || current_bytes.saturating_add(len) > MAX_DOC_LOG_RECORD_BYTES)
        {
            chunks.push(std::mem::take(&mut current));
            current_bytes = DOC_RECORD_HEADER_BYTES;
        }
        current_bytes = current_bytes.saturating_add(len);
        current.push(mutation);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    Ok(chunks)
}
