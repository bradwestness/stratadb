//! Bounded half-open range deletion (`DeleteRange`) across memtable and SST v2 base (`I14`).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::Env;

use crate::catalog::KeyspaceSchema;
use crate::index::is_local_index_key;
use crate::repl::PartitionOwner;

use super::error::DocError;
use super::expiry_sweeper::pack_delete_group_chunks;
use super::record::{CommittedMutation, DocLogRecord, DocRecordKind};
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
        self.delete_range_with_schema(env, req, None, |_| true)
            .await
    }

    /// Deletes up to `req.max_deletes` live documents in `[start_key, end_key)`, atomically
    /// deleting each document's local secondary index entries when `schema` is provided (`I11`),
    /// confirming linearizable authority on empty ranges (`I5`), and checking `admit` before
    /// every committed chunk (`A5`).
    pub async fn delete_range_with_schema<E, F>(
        &mut self,
        env: &E,
        req: &DeleteRangeRequest,
        schema: Option<&KeyspaceSchema>,
        mut admit: F,
    ) -> Result<DeleteRangeResult, DocError>
    where
        E: Env,
        F: FnMut(&PartitionOwner) -> bool,
    {
        validate_delete_range(req)?;
        self.prepare_mutation(env).await?;
        let now_us = self.effective_expiry_now_us(env);

        let merged = self
            .collect_live_range(&req.start_key, &req.end_key, now_us)
            .await?;
        if merged.is_empty() {
            self.confirm_read_authority(env).await?;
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
        let groups = self.build_atomic_delete_groups(to_delete, schema).await?;
        let chunks = pack_delete_group_chunks(groups, DeleteReason::Write)?;
        let mut committed_versions = Vec::with_capacity(chunks.len());
        let mut deleted_count = 0usize;
        for mutations in chunks {
            let user_deleted = mutations
                .iter()
                .filter(
                    |m| !matches!(m, CommittedMutation::Delete { key, .. } if is_local_index_key(key)),
                )
                .count();
            let kind = if mutations.len() == 1 {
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
            let committed = self
                .commit_and_apply_record(env, record, &mut admit)
                .await?;
            deleted_count += user_deleted;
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
            if self.state.tombstones().contains_key(&key) || is_local_index_key(&key) {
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
            if key.as_ref() < start
                || (!end.is_empty() && key.as_ref() >= end)
                || is_local_index_key(key)
            {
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
