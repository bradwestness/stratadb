//! Bounded half-open range deletion (`DeleteRange`) across memtable and SST v2 base (`I14`).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::Env;

use super::error::DocError;
use super::expiry_sweeper::pack_delete_chunks;
use super::record::{DocLogRecord, DocRecordKind};
use super::store::PartitionDocumentStore;
use super::ttl::DeleteReason;
use super::types::{DocumentVersion, StoredDocument};

/// Default maximum keys deleted in one bounded [`DeleteRangeRequest`].
pub const DEFAULT_DELETE_RANGE_MAX_DELETES: usize = 256;

/// Bounded half-open range deletion request over encoded keys `[start_key, end_key)`.
///
/// An empty `start_key` begins at the partition's lowest key; an empty `end_key` extends
/// through the partition's highest key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteRangeRequest {
    pub start_key: Bytes,
    pub end_key: Bytes,
    pub max_deletes: usize,
}

impl Default for DeleteRangeRequest {
    fn default() -> Self {
        Self {
            start_key: Bytes::new(),
            end_key: Bytes::new(),
            max_deletes: DEFAULT_DELETE_RANGE_MAX_DELETES,
        }
    }
}

/// Result of one bounded [`PartitionDocumentStore::delete_range`] call.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeleteRangeResult {
    pub deleted_count: usize,
    pub has_more: bool,
    pub next_start_key: Option<Bytes>,
    pub committed_versions: Vec<DocumentVersion>,
    pub deleted_previous: Vec<StoredDocument>,
}

impl PartitionDocumentStore {
    /// Deletes up to `req.max_deletes` live, non-expired documents in `[start_key, end_key)`
    /// in ascending key order, committing `DeleteReason::Write` tombstones with exact
    /// before-images (`I14`).
    pub async fn delete_range<E: Env>(
        &mut self,
        env: &E,
        req: &DeleteRangeRequest,
    ) -> Result<DeleteRangeResult, DocError> {
        validate_delete_range(req)?;
        self.prepare_mutation(env).await?;
        let now_us = self.effective_expiry_now_us(env);

        let merged = self
            .collect_live_range(&req.start_key, &req.end_key, now_us)
            .await?;
        if merged.is_empty() {
            return Ok(DeleteRangeResult::default());
        }

        let mut to_delete = Vec::with_capacity(req.max_deletes.min(merged.len()));
        let mut next_start_key = None;
        for (key, doc) in merged {
            if to_delete.len() < req.max_deletes {
                to_delete.push(doc);
            } else {
                next_start_key = Some(key);
                break;
            }
        }
        let has_more = next_start_key.is_some();
        let deleted_previous = to_delete.clone();
        let chunks = pack_delete_chunks(to_delete, DeleteReason::Write)?;
        let mut committed_versions = Vec::with_capacity(chunks.len());
        let mut deleted_count = 0usize;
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
            deleted_count += count;
            committed_versions.push(committed.version);
        }

        Ok(DeleteRangeResult {
            deleted_count,
            has_more,
            next_start_key,
            committed_versions,
            deleted_previous,
        })
    }

    async fn collect_live_range(
        &self,
        start: &[u8],
        end: &[u8],
        now_us: u64,
    ) -> Result<BTreeMap<Bytes, StoredDocument>, DocError> {
        let base_rows = self.state.scan_base_range(start, end).await?;
        let mut live = BTreeMap::new();
        for (key, record) in base_rows {
            if self.state.tombstones().contains_key(&key) {
                continue;
            }
            if let Some(json) = record.value {
                let doc = StoredDocument {
                    key: record.key,
                    json,
                    version: record.version,
                    updated_at_micros: record.updated_at_micros,
                    expiry: record.expiry,
                };
                if !doc.is_expired(now_us) {
                    live.insert(key, doc);
                }
            }
        }
        for (key, doc) in self.state.live_documents() {
            if key.as_ref() < start || (!end.is_empty() && key.as_ref() >= end) {
                continue;
            }
            if doc.is_expired(now_us) {
                live.remove(key);
            } else {
                live.insert(key.clone(), doc.clone());
            }
        }
        Ok(live)
    }
}

fn validate_delete_range(req: &DeleteRangeRequest) -> Result<(), DocError> {
    if req.max_deletes == 0 {
        return Err(DocError::InvalidRequest(
            "delete_range max_deletes must be >= 1".to_owned(),
        ));
    }
    if !req.start_key.is_empty() && !req.end_key.is_empty() && req.start_key >= req.end_key {
        return Err(DocError::InvalidRequest(
            "delete_range start_key must be strictly less than end_key".to_owned(),
        ));
    }
    Ok(())
}
