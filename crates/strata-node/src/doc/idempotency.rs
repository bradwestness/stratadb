//! Bounded, deterministic FIFO idempotency table rebuilt from committed log records (`I6`).

use std::collections::{BTreeMap, VecDeque};

use bytes::Bytes;

use super::error::DocError;
use super::record::{CommittedMutation, DocLogRecord, DocRecordKind, PreviousDocSnapshot};
use super::types::{
    BatchOpOutcome, BatchResult, DeleteResult, DocumentVersion, PatchResult, PutResult,
    StoredDocument,
};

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
            CommittedMutation::Patch { key, new_json, .. } => Self::Patch {
                key: key.clone(),
                new_json: new_json.clone(),
            },
            CommittedMutation::Delete { key, previous } => Self::Delete {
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
            Self::Patch { key, new_json } => key.len().saturating_add(new_json.len()),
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
        let Some(CachedMutationOutcome::Patch { key, new_json }) = self.outcomes.first() else {
            return Err(DocError::Codec(
                "cached Patch idempotency entry missing Patch mutation".to_owned(),
            ));
        };
        let document = return_document.then(|| StoredDocument {
            key: key.clone(),
            json: new_json.clone(),
            version: self.version,
            updated_at_micros: self.updated_at_micros,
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
                previous: Some(snapshot_to_doc(key, previous)),
                deduplicated,
            }),
            Some(CachedMutationOutcome::NoopDelete) => Ok(DeleteResult {
                deleted: false,
                version: None,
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
        if return_patch_docs.len() != self.outcomes.len() {
            return Err(DocError::Codec(
                "cached Batch idempotency entry length mismatch".to_owned(),
            ));
        }
        let mut results = Vec::with_capacity(self.outcomes.len());
        for (outcome, &return_doc) in self.outcomes.iter().zip(return_patch_docs) {
            let item = match outcome {
                CachedMutationOutcome::Put { key, previous } => BatchOpOutcome::Put(PutResult {
                    version: self.version,
                    previous: previous.as_ref().map(|p| snapshot_to_doc(key, p)),
                    deduplicated,
                }),
                CachedMutationOutcome::Patch { key, new_json } => {
                    BatchOpOutcome::Patch(PatchResult {
                        version: self.version,
                        document: return_doc.then(|| StoredDocument {
                            key: key.clone(),
                            json: new_json.clone(),
                            version: self.version,
                            updated_at_micros: self.updated_at_micros,
                        }),
                        deduplicated,
                    })
                }
                CachedMutationOutcome::Delete { key, previous } => {
                    BatchOpOutcome::Delete(DeleteResult {
                        deleted: true,
                        version: Some(self.version),
                        previous: Some(snapshot_to_doc(key, previous)),
                        deduplicated,
                    })
                }
                CachedMutationOutcome::NoopDelete => BatchOpOutcome::Delete(DeleteResult {
                    deleted: false,
                    version: None,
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

/// Deterministic bounded FIFO map of committed idempotency keys (`I6`).
#[derive(Clone, Debug)]
pub(crate) struct IdempotencyTable {
    entries: BTreeMap<String, CachedIdempotency>,
    order: VecDeque<String>,
    max_entries: usize,
    max_bytes: usize,
    current_bytes: usize,
}

impl IdempotencyTable {
    pub(crate) fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            max_entries,
            max_bytes,
            current_bytes: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) const fn retained_bytes(&self) -> usize {
        self.current_bytes
    }

    pub(crate) fn lookup(
        &self,
        key: &str,
        expected_kind: DocRecordKind,
        expected_fingerprint: u64,
    ) -> Result<Option<&CachedIdempotency>, DocError> {
        let Some(cached) = self.entries.get(key) else {
            return Ok(None);
        };
        if cached.kind != expected_kind || cached.fingerprint != expected_fingerprint {
            return Err(DocError::IdempotencyConflict {
                key: key.to_owned(),
            });
        }
        Ok(Some(cached))
    }

    pub(crate) fn record_from_log(&mut self, version: DocumentVersion, rec: &DocLogRecord) {
        if self.max_entries == 0 || self.max_bytes == 0 {
            return;
        }
        let Some(key) = &rec.idempotency_key else {
            return;
        };
        let entry = CachedIdempotency::from_record(version, rec);
        let entry_bytes = entry.retained_bytes(key);

        if let Some(old) = self.entries.remove(key) {
            self.current_bytes = self.current_bytes.saturating_sub(old.retained_bytes(key));
            self.order.retain(|k| k != key);
        }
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
    }
}
