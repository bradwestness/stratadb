//! Bounded FIFO + TTL idempotency cache and faithful deduplicated replay for stateless
//! `object` / `memory-object` partitions (`I6`).

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use strata_node::doc::{
    CommittedMutation, DEFAULT_MAX_IDEMPOTENCY_BYTES, DEFAULT_MAX_IDEMPOTENCY_ENTRIES, DocError,
    DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion, PreviousDocSnapshot,
    StoredDocument,
};
use strata_node::oblog::{CoalescedNodeEpochChecker, OblogFollower, OblogOwner};
use strata_proto::v1;
use tokio::sync::Mutex;
use tonic::Status;

use crate::grpc::convert::{stored_doc_to_proto, version_to_proto};
use crate::grpc::map_doc_error;

/// Five-minute idempotency deduplication window (`specs/protocol.md`, `I6`).
pub(crate) const OBLOG_IDEMPOTENCY_WINDOW_US: i64 = 5 * 60 * 1_000_000;

/// Mounted stateless `object`/`memory-object` partition owner/follower and epoch checker.
#[derive(Clone)]
pub struct StatelessRuntime {
    pub owner: Arc<Mutex<OblogOwner>>,
    pub follower: Option<Arc<Mutex<OblogFollower>>>,
    pub epoch_checker: Arc<CoalescedNodeEpochChecker>,
    pub idempotency: Arc<Mutex<OblogIdempotencyCache>>,
}

/// Minimal committed mutation fields needed for exact deduplicated replay (`I6`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OblogCachedOutcome {
    Put {
        key: Bytes,
        previous: Option<PreviousDocSnapshot>,
    },
    Patch {
        key: Bytes,
        new_json: Bytes,
        expiry: DocumentExpiry,
    },
    Delete {
        key: Bytes,
        previous: PreviousDocSnapshot,
    },
    NoopDelete,
}

impl OblogCachedOutcome {
    fn from_committed(mutation: &CommittedMutation) -> Self {
        match mutation {
            CommittedMutation::Put { key, previous, .. } => Self::Put {
                key: key.clone(),
                previous: previous.clone(),
            },
            CommittedMutation::Patch {
                key,
                new_json,
                expiry,
                ..
            } => Self::Patch {
                key: key.clone(),
                new_json: new_json.clone(),
                expiry: *expiry,
            },
            CommittedMutation::Delete { key, previous, .. } => Self::Delete {
                key: key.clone(),
                previous: previous.clone(),
            },
            CommittedMutation::NoopDelete { .. } => Self::NoopDelete,
        }
    }

    fn retained_bytes(&self) -> usize {
        let base = std::mem::size_of::<Self>();
        let payload = match self {
            Self::Put { key, previous } => key
                .len()
                .saturating_add(previous.as_ref().map_or(0, |p| p.json.len())),
            Self::Patch { key, new_json, .. } => key.len().saturating_add(new_json.len()),
            Self::Delete { key, previous } => key.len().saturating_add(previous.json.len()),
            Self::NoopDelete => 0,
        };
        base.saturating_add(payload)
    }
}

fn is_internal_local_index_mutation(m: &CommittedMutation) -> bool {
    let key = match m {
        CommittedMutation::Put { key, .. }
        | CommittedMutation::Patch { key, .. }
        | CommittedMutation::Delete { key, .. }
        | CommittedMutation::NoopDelete { key } => key,
    };
    strata_node::index::is_local_index_key(key)
}

/// Cached idempotent commit result for stateless `object`/`memory-object` requests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OblogIdemRecord {
    pub kind: DocRecordKind,
    pub fingerprint: u64,
    pub version: DocumentVersion,
    pub updated_at_micros: i64,
    pub outcomes: Vec<OblogCachedOutcome>,
}

impl OblogIdemRecord {
    pub(crate) fn from_record(version: DocumentVersion, rec: &DocLogRecord) -> Self {
        Self {
            kind: rec.kind,
            fingerprint: rec.request_fingerprint,
            version,
            updated_at_micros: rec.updated_at_micros,
            outcomes: rec
                .mutations
                .iter()
                .filter(|m| !is_internal_local_index_mutation(m))
                .map(OblogCachedOutcome::from_committed)
                .collect(),
        }
    }

    fn retained_bytes(&self, key: &str) -> usize {
        let fixed = std::mem::size_of::<Self>().saturating_add(key.len().saturating_mul(2));
        self.outcomes
            .iter()
            .fold(fixed, |acc, o| acc.saturating_add(o.retained_bytes()))
    }

    pub(crate) fn to_put_response(&self, return_previous: bool) -> Result<v1::PutResponse, Status> {
        let Some(OblogCachedOutcome::Put { key, previous }) = self.outcomes.first() else {
            return Err(Status::internal(
                "cached stateless Put idempotency entry missing Put outcome",
            ));
        };
        let prev_proto = if return_previous {
            previous
                .as_ref()
                .map(|p| stored_doc_to_proto(snapshot_to_doc(key, p)))
                .transpose()?
        } else {
            None
        };
        Ok(v1::PutResponse {
            version: Some(version_to_proto(self.version)),
            previous: prev_proto,
            deduplicated: true,
            achieved_durability: v1::Durability::Archived as i32,
        })
    }

    pub(crate) fn to_patch_response(
        &self,
        return_document: bool,
    ) -> Result<v1::PatchResponse, Status> {
        let Some(OblogCachedOutcome::Patch {
            key,
            new_json,
            expiry,
        }) = self.outcomes.first()
        else {
            return Err(Status::internal(
                "cached stateless Patch idempotency entry missing Patch outcome",
            ));
        };
        let document = if return_document {
            Some(stored_doc_to_proto(StoredDocument {
                key: key.clone(),
                json: new_json.clone(),
                version: self.version,
                updated_at_micros: self.updated_at_micros,
                expiry: *expiry,
            })?)
        } else {
            None
        };
        Ok(v1::PatchResponse {
            version: Some(version_to_proto(self.version)),
            document,
            deduplicated: true,
            achieved_durability: v1::Durability::Archived as i32,
        })
    }

    pub(crate) fn to_delete_response(&self) -> Result<v1::DeleteResponse, Status> {
        match self.outcomes.first() {
            Some(OblogCachedOutcome::Delete { key, previous }) => Ok(v1::DeleteResponse {
                deleted: true,
                version: Some(version_to_proto(self.version)),
                previous: Some(stored_doc_to_proto(snapshot_to_doc(key, previous))?),
                deduplicated: true,
                achieved_durability: v1::Durability::Archived as i32,
            }),
            Some(OblogCachedOutcome::NoopDelete) => Ok(v1::DeleteResponse {
                deleted: false,
                version: None,
                previous: None,
                deduplicated: true,
                achieved_durability: v1::Durability::Archived as i32,
            }),
            _ => Err(Status::internal(
                "cached stateless Delete idempotency entry missing Delete outcome",
            )),
        }
    }

    pub(crate) fn to_batch_response(
        &self,
        return_previous_flags: &[bool],
        return_patch_docs: &[bool],
    ) -> Result<v1::BatchResponse, Status> {
        let count = self.outcomes.len().min(return_previous_flags.len());
        let mut results = Vec::with_capacity(count);
        for (idx, outcome) in self.outcomes.iter().take(count).enumerate() {
            let want_prev = return_previous_flags.get(idx).copied().unwrap_or(false);
            let want_doc = return_patch_docs.get(idx).copied().unwrap_or(false);
            results.push(v1::BatchOpResult {
                result: Some(self.cached_outcome_to_batch_proto(outcome, want_prev, want_doc)?),
            });
        }
        Ok(v1::BatchResponse {
            version: Some(version_to_proto(self.version)),
            results,
            deduplicated: true,
            achieved_durability: v1::Durability::Archived as i32,
        })
    }

    fn cached_outcome_to_batch_proto(
        &self,
        outcome: &OblogCachedOutcome,
        want_prev: bool,
        want_doc: bool,
    ) -> Result<v1::batch_op_result::Result, Status> {
        match outcome {
            OblogCachedOutcome::Put { key, previous } => {
                let prev = if want_prev {
                    previous
                        .as_ref()
                        .map(|p| stored_doc_to_proto(snapshot_to_doc(key, p)))
                        .transpose()?
                } else {
                    None
                };
                Ok(v1::batch_op_result::Result::Put(v1::PutResponse {
                    version: Some(version_to_proto(self.version)),
                    previous: prev,
                    deduplicated: true,
                    achieved_durability: v1::Durability::Archived as i32,
                }))
            }
            OblogCachedOutcome::Patch {
                key,
                new_json,
                expiry,
            } => {
                let document = if want_doc {
                    Some(stored_doc_to_proto(StoredDocument {
                        key: key.clone(),
                        json: new_json.clone(),
                        version: self.version,
                        updated_at_micros: self.updated_at_micros,
                        expiry: *expiry,
                    })?)
                } else {
                    None
                };
                Ok(v1::batch_op_result::Result::Patch(v1::PatchResponse {
                    version: Some(version_to_proto(self.version)),
                    document,
                    deduplicated: true,
                    achieved_durability: v1::Durability::Archived as i32,
                }))
            }
            OblogCachedOutcome::Delete { key, previous } => {
                Ok(v1::batch_op_result::Result::Delete(v1::DeleteResponse {
                    deleted: true,
                    version: Some(version_to_proto(self.version)),
                    previous: Some(stored_doc_to_proto(snapshot_to_doc(key, previous))?),
                    deduplicated: true,
                    achieved_durability: v1::Durability::Archived as i32,
                }))
            }
            OblogCachedOutcome::NoopDelete => {
                Ok(v1::batch_op_result::Result::Delete(v1::DeleteResponse {
                    deleted: false,
                    version: None,
                    previous: None,
                    deduplicated: true,
                    achieved_durability: v1::Durability::Archived as i32,
                }))
            }
        }
    }
}

/// Bounded FIFO + 5-minute TTL idempotency cache for stateless `OblogOwner` writes.
#[derive(Clone, Debug)]
pub struct OblogIdempotencyCache {
    entries: BTreeMap<String, OblogIdemRecord>,
    order: VecDeque<String>,
    max_entries: usize,
    max_bytes: usize,
    current_bytes: usize,
}

impl Default for OblogIdempotencyCache {
    fn default() -> Self {
        Self::new()
    }
}

impl OblogIdempotencyCache {
    /// Creates a cache using the standard document-store idempotency entry and byte bounds.
    #[must_use]
    pub const fn new() -> Self {
        Self::with_limits(
            DEFAULT_MAX_IDEMPOTENCY_ENTRIES,
            DEFAULT_MAX_IDEMPOTENCY_BYTES,
        )
    }

    /// Creates a cache with explicit entry and byte caps.
    #[must_use]
    pub const fn with_limits(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            max_entries,
            max_bytes,
            current_bytes: 0,
        }
    }

    /// Returns the number of cached idempotency keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the cache is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Looks up `key` against the 5-minute window anchored at `now_us`, returning
    /// `IdempotencyConflict` on kind or fingerprint mismatch.
    pub(crate) fn lookup(
        &self,
        key: &str,
        kind: DocRecordKind,
        fingerprint: u64,
        now_us: i64,
    ) -> Result<Option<OblogIdemRecord>, Status> {
        let cutoff = now_us.saturating_sub(OBLOG_IDEMPOTENCY_WINDOW_US);
        let Some(prev) = self.entries.get(key) else {
            return Ok(None);
        };
        if prev.updated_at_micros < cutoff {
            return Ok(None);
        }
        if prev.kind != kind || prev.fingerprint != fingerprint {
            return Err(map_doc_error(&DocError::IdempotencyConflict {
                key: key.to_owned(),
            }));
        }
        Ok(Some(prev.clone()))
    }

    /// Records a committed [`DocLogRecord`] in FIFO order while enforcing TTL, entry, and byte caps.
    pub(crate) fn record_from_log(
        &mut self,
        version: DocumentVersion,
        rec: &DocLogRecord,
        now_us: i64,
    ) {
        let cutoff = now_us.saturating_sub(OBLOG_IDEMPOTENCY_WINDOW_US);
        self.expire_before(cutoff);
        let Some(key) = &rec.idempotency_key else {
            return;
        };
        if self.max_entries == 0 || self.max_bytes == 0 || rec.updated_at_micros < cutoff {
            return;
        }
        if let Some(old) = self.entries.remove(key) {
            self.current_bytes = self.current_bytes.saturating_sub(old.retained_bytes(key));
            self.order.retain(|k| k != key);
        }
        let entry = OblogIdemRecord::from_record(version, rec);
        let entry_bytes = entry.retained_bytes(key);
        if entry_bytes > self.max_bytes {
            return;
        }
        while self.entries.len() >= self.max_entries
            || self.current_bytes.saturating_add(entry_bytes) > self.max_bytes
        {
            if !self.evict_oldest() {
                break;
            }
        }
        self.order.push_back(key.clone());
        self.entries.insert(key.clone(), entry);
        self.current_bytes = self.current_bytes.saturating_add(entry_bytes);
    }

    fn expire_before(&mut self, cutoff: i64) {
        while let Some(front) = self.order.front() {
            let expired = self
                .entries
                .get(front)
                .is_none_or(|e| e.updated_at_micros < cutoff);
            if !expired {
                break;
            }
            let _ = self.evict_oldest();
        }
    }

    fn evict_oldest(&mut self) -> bool {
        let Some(oldest) = self.order.pop_front() else {
            return false;
        };
        if let Some(evicted) = self.entries.remove(&oldest) {
            self.current_bytes = self
                .current_bytes
                .saturating_sub(evicted.retained_bytes(&oldest));
        }
        true
    }
}

fn snapshot_to_doc(key: &Bytes, prev: &PreviousDocSnapshot) -> StoredDocument {
    StoredDocument {
        key: key.clone(),
        json: prev.json.clone(),
        version: prev.version,
        updated_at_micros: prev.updated_at_micros,
        expiry: prev.expiry,
    }
}

#[cfg(test)]
mod tests {
    use strata_substrate::{Epoch, LogPosition};

    use super::*;

    fn put_record(idem: &str, ts_us: i64, fp: u64) -> DocLogRecord {
        DocLogRecord {
            kind: DocRecordKind::Put,
            updated_at_micros: ts_us,
            request_fingerprint: fp,
            idempotency_key: Some(idem.to_owned()),
            mutations: vec![CommittedMutation::Put {
                key: Bytes::from_static(b"k"),
                new_json: Bytes::from_static(br#"{"v":1}"#),
                previous: None,
                expiry: DocumentExpiry::default(),
            }],
        }
    }

    #[test]
    fn evicts_oldest_fifo_not_lexicographically_smallest_and_expires_by_ttl() {
        let mut cache = OblogIdempotencyCache::with_limits(2, 1024 * 1024);
        let ver = |p| DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(p),
        };
        let t0 = 1_000_000_000;
        cache.record_from_log(ver(1), &put_record("zzz", t0, 1), t0);
        cache.record_from_log(ver(2), &put_record("mmm", t0 + 1, 2), t0 + 1);
        cache.record_from_log(ver(3), &put_record("000", t0 + 2, 3), t0 + 2);
        assert_eq!(cache.len(), 2);
        let zzz = cache.lookup("zzz", DocRecordKind::Put, 1, t0 + 2).unwrap();
        let zero = cache.lookup("000", DocRecordKind::Put, 3, t0 + 2).unwrap();
        assert!(zzz.is_none() && zero.is_some());
        let exp = t0 + OBLOG_IDEMPOTENCY_WINDOW_US + 100;
        assert!(
            cache
                .lookup("000", DocRecordKind::Put, 3, exp)
                .unwrap()
                .is_none()
        );
    }
}
