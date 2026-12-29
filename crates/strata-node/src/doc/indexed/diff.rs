//! Local secondary index diff staging and internal local-index storage helpers.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{Clock, Env, Epoch, LogPosition};

use crate::catalog::{IndexDef, IndexScope, IndexState, KeyspaceSchema, encode_hex};
use crate::index::{IndexEntryDoc, IndexError, extract_index_key};

use super::super::error::DocError;
use super::super::lookup::bound_staging;
use super::super::record::{CommittedMutation, DocLogRecord, DocRecordKind};
use super::super::scan::{ScanPage, ScanRequest, execute_scan};
use super::super::state::{DocumentState, MutationReads};
use super::super::store::PartitionDocumentStore;
use super::super::ttl::{DeleteReason, DocumentExpiry};
use super::super::types::{BatchRequest, DocumentVersion};
use super::super::validate::{StagedBatch, doc_to_snapshot, stage_batch_mutations};

pub(super) type BatchIndexStaging = Vec<(Bytes, Vec<CommittedMutation>)>;

pub(super) fn maintained_local_indexes(schema: &KeyspaceSchema) -> Vec<&IndexDef> {
    schema
        .indexes
        .iter()
        .filter(|i| i.scope == IndexScope::Local && i.state != IndexState::Dropping)
        .collect()
}

fn entry_payload_json(source_key: &[u8]) -> Result<Bytes, IndexError> {
    Ok(Bytes::from(serde_json::to_vec(&IndexEntryDoc::new(
        encode_hex(source_key),
        DocumentVersion {
            epoch: Epoch(0),
            position: LogPosition(0),
        },
        false,
    ))?))
}

fn extract_optional_index_key(
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    source_key: &[u8],
    json: Option<&[u8]>,
) -> Result<Option<Bytes>, IndexError> {
    match json {
        Some(raw) => extract_index_key(schema, idx, source_key, raw),
        None => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
async fn stage_one_index_diff(
    state: &DocumentState,
    old_key: Option<Bytes>,
    new_key: Option<Bytes>,
    source_key: &[u8],
    entry_payload: &mut Option<Bytes>,
    reads: Option<&MutationReads>,
    now_us: u64,
    out: &mut Vec<CommittedMutation>,
) -> Result<Result<(), IndexError>, DocError> {
    if let Some(old) = old_key
        && new_key.as_ref() != Some(&old)
        && let Some(prev) = state.live_before_image(&old, reads, now_us).await?
    {
        out.push(CommittedMutation::Delete {
            key: old,
            previous: doc_to_snapshot(&prev),
            reason: DeleteReason::Write,
        });
    }
    if let Some(new) = new_key {
        let payload = if let Some(p) = entry_payload {
            p.clone()
        } else {
            match entry_payload_json(source_key) {
                Ok(p) => {
                    *entry_payload = Some(p.clone());
                    p
                }
                Err(err) => return Ok(Err(err)),
            }
        };
        let prev = state.live_before_image(&new, reads, now_us).await?;
        out.push(CommittedMutation::Put {
            key: new,
            new_json: payload,
            previous: prev.as_ref().map(doc_to_snapshot),
            expiry: DocumentExpiry::default(),
        });
    }
    Ok(Ok(()))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn stage_index_diff_mutations(
    state: &DocumentState,
    schema: &KeyspaceSchema,
    local_indexes: &[&IndexDef],
    source_key: &[u8],
    old_json: Option<&[u8]>,
    new_json: Option<&[u8]>,
    reads: Option<&MutationReads>,
    now_us: u64,
) -> Result<Result<Vec<CommittedMutation>, IndexError>, DocError> {
    let mut out = Vec::with_capacity(local_indexes.len() * 2);
    let mut entry_payload: Option<Bytes> = None;
    for idx in local_indexes {
        let old_key = match extract_optional_index_key(schema, idx, source_key, old_json) {
            Ok(k) => k,
            Err(err) => return Ok(Err(err)),
        };
        let new_key = match extract_optional_index_key(schema, idx, source_key, new_json) {
            Ok(k) => k,
            Err(err) => return Ok(Err(err)),
        };
        if let Err(err) = stage_one_index_diff(
            state,
            old_key,
            new_key,
            source_key,
            &mut entry_payload,
            reads,
            now_us,
            &mut out,
        )
        .await?
        {
            return Ok(Err(err));
        }
    }
    Ok(Ok(out))
}

pub(super) fn stamp_index_put_expiries(
    mutations: &mut [CommittedMutation],
    expiry: DocumentExpiry,
) {
    for m in mutations {
        if let CommittedMutation::Put { expiry: dst, .. } = m {
            *dst = expiry;
        }
    }
}

fn collect_batch_key_transitions(
    mutations: &[CommittedMutation],
) -> BTreeMap<Bytes, (Option<Bytes>, Option<Bytes>)> {
    let mut transitions: BTreeMap<Bytes, (Option<Bytes>, Option<Bytes>)> = BTreeMap::new();
    for m in mutations {
        let (key, before, after) = match m {
            CommittedMutation::Put {
                key,
                new_json,
                previous,
                ..
            } => (
                key,
                previous.as_ref().map(|p| p.json.clone()),
                Some(new_json.clone()),
            ),
            CommittedMutation::Patch {
                key,
                new_json,
                previous,
                ..
            } => (key, Some(previous.json.clone()), Some(new_json.clone())),
            CommittedMutation::Delete { key, previous, .. } => {
                (key, Some(previous.json.clone()), None)
            }
            CommittedMutation::NoopDelete { key } => (key, None, None),
        };
        transitions
            .entry(key.clone())
            .and_modify(|(_, cur_after)| cur_after.clone_from(&after))
            .or_insert((before, after));
    }
    transitions
}

pub(super) fn collect_final_source_expiries(
    mutations: &[CommittedMutation],
) -> BTreeMap<Bytes, DocumentExpiry> {
    let mut expiries = BTreeMap::new();
    for m in mutations {
        match m {
            CommittedMutation::Put { key, expiry, .. }
            | CommittedMutation::Patch { key, expiry, .. } => {
                expiries.insert(key.clone(), *expiry);
            }
            CommittedMutation::Delete { key, .. } => {
                expiries.remove(key);
            }
            CommittedMutation::NoopDelete { .. } => {}
        }
    }
    expiries
}

pub(super) async fn stage_batch_with_indexes<E: Env>(
    store: &PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    local_indexes: &[&IndexDef],
    req: &BatchRequest,
    reads: Option<&MutationReads>,
) -> Result<(StagedBatch, Result<BatchIndexStaging, IndexError>), DocError> {
    let provisional_version = DocumentVersion {
        epoch: store.owner.head().epoch,
        position: LogPosition(store.owner.commit_index().0.saturating_add(1)),
    };
    let now_us = store.effective_expiry_now_us(env);
    let staged =
        stage_batch_mutations(&store.state, req, provisional_version, reads, now_us).await?;
    let transitions = collect_batch_key_transitions(staged.mutations_ref());
    let mut per_key = Vec::with_capacity(transitions.len());
    for (src_key, (old_json, new_json)) in transitions {
        match stage_index_diff_mutations(
            &store.state,
            schema,
            local_indexes,
            &src_key,
            old_json.as_deref(),
            new_json.as_deref(),
            reads,
            now_us,
        )
        .await?
        {
            Ok(m) => per_key.push((src_key, m)),
            Err(err) => return Ok((staged, Err(err))),
        }
    }
    Ok((staged, Ok(per_key)))
}

impl PartitionDocumentStore {
    /// Internal local-index backfill writer preserving exact source document [`DocumentExpiry`].
    pub(crate) async fn put_internal_local_index_entry<E: Env>(
        &mut self,
        env: &E,
        key: Bytes,
        json: Bytes,
        expiry: DocumentExpiry,
    ) -> Result<DocumentVersion, DocError> {
        self.prepare_mutation(env).await?;
        let now_us = self.effective_expiry_now_us(env);
        let prev = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.state.live_before_image(&key, None, now_us),
        )
        .await?;
        let mutation = CommittedMutation::Put {
            key,
            new_json: json,
            previous: prev.as_ref().map(doc_to_snapshot),
            expiry,
        };
        let record = DocLogRecord {
            kind: DocRecordKind::Put,
            updated_at_micros: self.next_hlc_micros(env),
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: vec![mutation],
        };
        let committed = self.commit_and_apply_record(env, record, |_| true).await?;
        Ok(committed.version)
    }

    /// Internal local-index purge deleter permitted to delete reserved `\x01idx:` keys.
    pub(crate) async fn delete_internal_local_index_entry<E: Env>(
        &mut self,
        env: &E,
        key: Bytes,
    ) -> Result<bool, DocError> {
        self.prepare_mutation(env).await?;
        let now_us = self.effective_expiry_now_us(env);
        let Some(prev) = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.state.live_before_image(&key, None, now_us),
        )
        .await?
        else {
            return Ok(false);
        };
        let record = DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: self.next_hlc_micros(env),
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: vec![CommittedMutation::Delete {
                key,
                previous: doc_to_snapshot(&prev),
                reason: DeleteReason::Write,
            }],
        };
        let _ = self.commit_and_apply_record(env, record, |_| true).await?;
        Ok(true)
    }

    /// Internal linearizable scan over reserved `\x01idx:` local index entries.
    pub(crate) async fn scan_internal_local_index<E: Env>(
        &mut self,
        env: &E,
        req: &ScanRequest,
    ) -> Result<ScanPage, DocError> {
        self.confirm_read_authority(env).await?;
        let now_us = self.effective_expiry_now_us(env);
        execute_scan(
            &self.state,
            self.applied_position,
            now_us,
            env.clock().now().0,
            env,
            req,
        )
        .await
    }
}
