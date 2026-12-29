//! Idempotency positions and bounded response cache rebuilt from committed log records (`I6`).

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{Clock, Env};

use self::index::{IdempotencyIndex, IndexedCommit};
use crate::repl::LogRecord;

use super::error::DocError;
use super::record::{CommittedMutation, DocLogRecord, DocRecordKind, PreviousDocSnapshot};
use super::store::PartitionDocumentStore;
use super::ttl::DocumentExpiry;
use super::types::{
    BatchOpOutcome, BatchResult, DeleteResult, DocumentVersion, PatchResult, PutResult,
    StoredDocument,
};

mod index;

/// Minimal committed mutation fields required for exact deduplicated replay (`I6`).
///
/// Drops payload halves never returned on replay (`Put.new_json`, `Patch.previous`) so the
/// in-memory idempotency cache never pins unnecessary document copies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CachedMutationOutcome {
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

impl CachedMutationOutcome {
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

/// Committed mutation summary retained in [`IdempotencyTable`] for exact deduplicated replay (`I6`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CachedIdempotency {
    pub kind: DocRecordKind,
    pub fingerprint: u64,
    pub version: DocumentVersion,
    pub updated_at_micros: i64,
    pub outcomes: Vec<CachedMutationOutcome>,
}

impl CachedIdempotency {
    pub(crate) fn from_record(version: DocumentVersion, rec: &DocLogRecord) -> Self {
        Self {
            kind: rec.kind,
            fingerprint: rec.request_fingerprint,
            version,
            updated_at_micros: rec.updated_at_micros,
            outcomes: rec
                .mutations
                .iter()
                .map(CachedMutationOutcome::from_committed)
                .collect(),
        }
    }

    pub(crate) fn retained_bytes(&self, key: &str) -> usize {
        let fixed = std::mem::size_of::<Self>().saturating_add(key.len().saturating_mul(2));
        self.outcomes
            .iter()
            .fold(fixed, |acc, o| acc.saturating_add(o.retained_bytes()))
    }

    pub(crate) fn to_put_result(&self, deduplicated: bool) -> Result<PutResult, DocError> {
        let Some(CachedMutationOutcome::Put { key, previous }) = self.outcomes.first() else {
            return Err(DocError::Codec(
                "cached Put idempotency entry missing Put mutation".to_owned(),
            ));
        };
        Ok(PutResult {
            version: self.version,
            previous: previous.as_ref().map(|p| snapshot_to_doc(key, p)),
            deduplicated,
        })
    }

    pub(crate) fn to_patch_result(
        &self,
        return_document: bool,
        deduplicated: bool,
    ) -> Result<PatchResult, DocError> {
        let Some(CachedMutationOutcome::Patch {
            key,
            new_json,
            expiry,
        }) = self.outcomes.first()
        else {
            return Err(DocError::Codec(
                "cached Patch idempotency entry missing Patch mutation".to_owned(),
            ));
        };
        let document = return_document.then(|| StoredDocument {
            key: key.clone(),
            json: new_json.clone(),
            version: self.version,
            updated_at_micros: self.updated_at_micros,
            expiry: *expiry,
        });
        Ok(PatchResult {
            version: self.version,
            document,
            deduplicated,
        })
    }

    pub(crate) fn to_delete_result(&self, deduplicated: bool) -> Result<DeleteResult, DocError> {
        match self.outcomes.first() {
            Some(CachedMutationOutcome::Delete { key, previous }) => Ok(DeleteResult {
                deleted: true,
                version: Some(self.version),
                commit_version: Some(self.version),
                previous: Some(snapshot_to_doc(key, previous)),
                deduplicated,
            }),
            Some(CachedMutationOutcome::NoopDelete) => Ok(DeleteResult {
                deleted: false,
                version: None,
                commit_version: Some(self.version),
                previous: None,
                deduplicated,
            }),
            _ => Err(DocError::Codec(
                "cached Delete idempotency entry missing Delete mutation".to_owned(),
            )),
        }
    }

    pub(crate) fn to_batch_result(
        &self,
        return_patch_docs: &[bool],
        deduplicated: bool,
    ) -> Result<BatchResult, DocError> {
        if return_patch_docs.len() > self.outcomes.len() {
            return Err(DocError::Codec(
                "cached Batch idempotency entry length mismatch".to_owned(),
            ));
        }
        let mut results = Vec::with_capacity(return_patch_docs.len());
        for (outcome, &return_doc) in self.outcomes.iter().zip(return_patch_docs) {
            let item = match outcome {
                CachedMutationOutcome::Put { key, previous } => BatchOpOutcome::Put(PutResult {
                    version: self.version,
                    previous: previous.as_ref().map(|p| snapshot_to_doc(key, p)),
                    deduplicated,
                }),
                CachedMutationOutcome::Patch {
                    key,
                    new_json,
                    expiry,
                } => BatchOpOutcome::Patch(PatchResult {
                    version: self.version,
                    document: return_doc.then(|| StoredDocument {
                        key: key.clone(),
                        json: new_json.clone(),
                        version: self.version,
                        updated_at_micros: self.updated_at_micros,
                        expiry: *expiry,
                    }),
                    deduplicated,
                }),
                CachedMutationOutcome::Delete { key, previous } => {
                    BatchOpOutcome::Delete(DeleteResult {
                        deleted: true,
                        version: Some(self.version),
                        commit_version: Some(self.version),
                        previous: Some(snapshot_to_doc(key, previous)),
                        deduplicated,
                    })
                }
                CachedMutationOutcome::NoopDelete => BatchOpOutcome::Delete(DeleteResult {
                    deleted: false,
                    version: None,
                    commit_version: Some(self.version),
                    previous: None,
                    deduplicated,
                }),
            };
            results.push(item);
        }
        Ok(BatchResult {
            version: self.version,
            results,
            deduplicated,
        })
    }
}

// Expire positions from the applied journal's durable HLC. Lookups and
// uncommitted writes must not expire committed keys.
const IDEMPOTENCY_WINDOW_US: i64 = 5 * 60 * 1_000_000;
const LOOKUP_BUDGET: Duration = Duration::from_secs(1);

pub(super) fn idempotency_cutoff(committed_hlc_us: i64) -> i64 {
    committed_hlc_us.saturating_sub(IDEMPOTENCY_WINDOW_US)
}

/// Durable positions and a deterministic, size-bounded FIFO response cache.
#[derive(Clone, Debug)]
pub(crate) struct IdempotencyTable {
    entries: BTreeMap<String, CachedIdempotency>,
    order: VecDeque<String>,
    max_entries: usize,
    max_bytes: usize,
    current_bytes: usize,
    index: IdempotencyIndex,
}

impl IdempotencyTable {
    pub(crate) fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            max_entries,
            max_bytes,
            current_bytes: 0,
            index: IdempotencyIndex::default(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) const fn retained_bytes(&self) -> usize {
        self.current_bytes
    }

    pub(super) fn expire_from_hlc(&mut self, committed_hlc_us: i64) {
        self.index
            .expire_before(idempotency_cutoff(committed_hlc_us));
    }

    pub(crate) fn record_from_log(
        &mut self,
        version: DocumentVersion,
        rec: &DocLogRecord,
        committed_hlc_us: i64,
    ) {
        let cutoff = idempotency_cutoff(committed_hlc_us);
        self.index.expire_before(cutoff);
        let Some(key) = &rec.idempotency_key else {
            return;
        };
        self.index.record(
            key,
            IndexedCommit {
                version,
                timestamp: rec.updated_at_micros,
            },
            cutoff,
        );
        if self.max_entries == 0 || self.max_bytes == 0 {
            return;
        }
        if let Some(old) = self.entries.remove(key) {
            self.current_bytes = self.current_bytes.saturating_sub(old.retained_bytes(key));
            self.order.retain(|k| k != key);
        }
        if rec.updated_at_micros < cutoff {
            return;
        }
        let entry = CachedIdempotency::from_record(version, rec);
        let entry_bytes = entry.retained_bytes(key);
        if entry_bytes > self.max_bytes {
            return;
        }
        while self.entries.len() >= self.max_entries
            || self.current_bytes.saturating_add(entry_bytes) > self.max_bytes
        {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(evicted) = self.entries.remove(&oldest) {
                self.current_bytes = self
                    .current_bytes
                    .saturating_sub(evicted.retained_bytes(&oldest));
            }
        }
        self.order.push_back(key.clone());
        self.entries.insert(key.clone(), entry);
        self.current_bytes = self.current_bytes.saturating_add(entry_bytes);
    }
}

pub(crate) fn snapshot_to_doc(key: &Bytes, prev: &PreviousDocSnapshot) -> StoredDocument {
    StoredDocument {
        key: key.clone(),
        json: prev.json.clone(),
        version: prev.version,
        updated_at_micros: prev.updated_at_micros,
        expiry: prev.expiry,
    }
}

impl PartitionDocumentStore {
    pub(super) async fn prepare_and_check_idempotency<E: Env>(
        &mut self,
        env: &E,
        key: Option<&str>,
        kind: DocRecordKind,
        fp: u64,
    ) -> Result<Option<CachedIdempotency>, DocError> {
        self.prepare_mutation(env).await?;
        let Some(key) = key else {
            return Ok(None);
        };
        self.resolve_idempotency(env, key, kind, fp).await
    }

    async fn resolve_idempotency<E: Env>(
        &mut self,
        env: &E,
        key: &str,
        kind: DocRecordKind,
        fp: u64,
    ) -> Result<Option<CachedIdempotency>, DocError> {
        let before = self.applied_position;
        let Some(mut cached) = self.find_idempotency(env, key).await? else {
            return Ok(None);
        };

        // Confirm authority before returning either a replay or a key conflict.
        self.confirm_read_authority(env).await?;
        if self.applied_position != before {
            let Some(current) = self.find_idempotency(env, key).await? else {
                return Err(DocError::IdempotencyLookupUnavailable);
            };
            cached = current;
        }
        if cached.kind != kind || cached.fingerprint != fp {
            return Err(DocError::IdempotencyConflict {
                key: key.to_owned(),
            });
        }
        Ok(Some(cached))
    }

    async fn find_idempotency<E: Env>(
        &self,
        env: &E,
        key: &str,
    ) -> Result<Option<CachedIdempotency>, DocError> {
        let cutoff = idempotency_cutoff(self.committed_hlc_us);
        if let Some(cached) = self.idempotency.entries.get(key)
            && cached.updated_at_micros >= cutoff
        {
            return Ok(Some(cached.clone()));
        }
        let index = &self.idempotency.index;
        let commit = index.by_key.get(key).copied();
        let overflow = index.overflow_range(key);
        if commit.is_none() && overflow.is_none() {
            return Ok(None);
        }
        tokio::select! {
            biased;
            () = env.clock().sleep(LOOKUP_BUDGET) => Err(DocError::IdempotencyLookupUnavailable),
            result = async {
                match (commit, overflow) {
                    (Some(commit), _) => self.load_idempotency(key, commit).await.map(Some),
                    (None, Some(range)) => {
                        range
                            .find(self.owner.local_replica(), key, cutoff)
                            .await
                            .map_err(|_| DocError::IdempotencyLookupUnavailable)
                    }
                    (None, None) => Ok(None),
                }
            } => result,
        }
    }

    async fn load_idempotency(
        &self,
        key: &str,
        commit: IndexedCommit,
    ) -> Result<CachedIdempotency, DocError> {
        let entries = self
            .owner
            .local_replica()
            .entries_from(commit.version.position, 1)
            .await;
        let [entry] = entries.as_slice() else {
            return Err(DocError::IdempotencyLookupUnavailable);
        };
        if entry.position != commit.version.position || entry.epoch != commit.version.epoch {
            return Err(DocError::IdempotencyLookupUnavailable);
        }
        let payload = LogRecord::data_payload(&entry.payload)?
            .ok_or(DocError::IdempotencyLookupUnavailable)?;
        let record = DocLogRecord::decode(payload)?;
        if record.idempotency_key.as_deref() != Some(key)
            || record.updated_at_micros != commit.timestamp
        {
            return Err(DocError::IdempotencyLookupUnavailable);
        }
        Ok(CachedIdempotency::from_record(commit.version, &record))
    }
}
