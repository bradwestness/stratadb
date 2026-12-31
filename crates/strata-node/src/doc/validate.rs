//! Request validation, optimistic-concurrency checks, and batch staging.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::codec::MAX_ENCODED_KEY_BYTES;
use strata_keys::{decode_tuple, group_prefix_bytes};

use super::error::{DocError, PatchError};
use super::json_lexer::skip_ws;
use super::json_scan::{MAX_JSON_DEPTH, parse_json_pointer};
use super::json_splice::{IncrementDelta, PatchOp, apply_patch_ops};
use super::json_validate::{validate_json_document_bytes, validate_json_value_no_dups_with_depth};
use super::record::{
    CommittedMutation, DOC_RECORD_HEADER_BYTES, PreviousDocSnapshot, mutation_encoded_len,
};
use super::state::{DocumentState, MutationReads};
use super::ttl::{DeleteReason, DocumentExpiry, WriteExpiry};
use super::types::{
    BatchMutation, BatchRequest, DeleteRequest, DocumentVersion, MAX_BATCH_OPS,
    MAX_DOC_LOG_RECORD_BYTES, MAX_DOCUMENT_BYTES, MAX_IDEMPOTENCY_KEY_BYTES, MAX_PATCH_OPS,
    PatchRequest, PutRequest, StoredDocument,
};

pub(crate) fn evaluate_put(
    req: &PutRequest,
    current: Option<&StoredDocument>,
) -> Result<CommittedMutation, DocError> {
    if req.if_not_exists
        && let Some(existing) = current
    {
        return Err(DocError::VersionMismatch {
            expected: None,
            actual: Some(existing.version),
        });
    }
    check_if_version(req.if_version, current)?;
    Ok(CommittedMutation::Put {
        key: req.key.clone(),
        new_json: req.json.clone(),
        previous: current.map(doc_to_snapshot),
        expiry: DocumentExpiry::default(),
    })
}

pub(crate) fn evaluate_patch(
    req: &PatchRequest,
    current: Option<&StoredDocument>,
) -> Result<CommittedMutation, DocError> {
    evaluate_patch_with_limit(req, current, None)
}

fn evaluate_patch_with_limit(
    req: &PatchRequest,
    current: Option<&StoredDocument>,
    running_encoded_len: Option<usize>,
) -> Result<CommittedMutation, DocError> {
    let existing = current.ok_or(DocError::NotFound)?;
    check_if_version(req.if_version, Some(existing))?;
    if let Some(expr) = req.precondition_cel.as_deref() {
        let prog = crate::cel::CelProgram::compile(expr)
            .map_err(|e| DocError::InvalidRequest(format!("invalid precondition_cel: {e}")))?;
        let tuple = strata_keys::decode_tuple(&req.key)?;
        match prog.eval_bool(&existing.json, &tuple) {
            crate::cel::CelMatch::Matched => {}
            crate::cel::CelMatch::NotMatched => {
                return Err(DocError::ConditionFailed(format!(
                    "precondition_cel evaluated to false: {expr}"
                )));
            }
            crate::cel::CelMatch::RuntimeError => {
                return Err(DocError::ConditionFailed(format!(
                    "precondition_cel runtime evaluation error: {expr}"
                )));
            }
        }
    }
    if let Some(running) = running_encoded_len {
        // 1 tag + (2 + key) + (4 + >=1 new_json) + 13 expiry + (4 + prev_json + 37)
        let min_patch_len = 62_usize
            .saturating_add(req.key.len())
            .saturating_add(existing.json.len());
        let _ = check_batch_encoded_len(running, min_patch_len)?;
    }
    let patched_json = apply_patch_ops(&existing.json, &req.ops)?;
    let root_start = skip_ws(&patched_json, 0);
    if patched_json.get(root_start) != Some(&b'{') {
        return Err(
            PatchError::InvalidJson("document root must remain a JSON object".to_owned()).into(),
        );
    }
    Ok(CommittedMutation::Patch {
        key: req.key.clone(),
        new_json: patched_json,
        previous: doc_to_snapshot(existing),
        expiry: existing.expiry,
    })
}

pub(super) struct StagedBatch {
    mutations: Vec<CommittedMutation>,
    op_expiries: Vec<Option<WriteExpiry>>,
    provisional_version: DocumentVersion,
}

impl StagedBatch {
    pub(super) fn mutations_ref(&self) -> &[CommittedMutation] {
        &self.mutations
    }

    pub(super) fn into_mutations(
        self,
        updated_at_micros: i64,
        default_ttl_s: Option<u32>,
    ) -> Vec<CommittedMutation> {
        let Self {
            mut mutations,
            op_expiries,
            provisional_version,
        } = self;
        let commit_hlc_us = u64::try_from(updated_at_micros).unwrap_or(0);
        let mut batch_expiries: BTreeMap<Bytes, DocumentExpiry> = BTreeMap::new();
        for (mutation, op_expiry) in mutations.iter_mut().zip(op_expiries) {
            match mutation {
                CommittedMutation::Put {
                    key,
                    previous,
                    expiry,
                    ..
                } => {
                    if let Some(prev) = previous
                        .as_mut()
                        .filter(|doc| doc.version == provisional_version)
                    {
                        prev.updated_at_micros = updated_at_micros;
                        if let Some(&prior_expiry) = batch_expiries.get(key) {
                            prev.expiry = prior_expiry;
                        }
                    }
                    let resolved =
                        DocumentExpiry::resolve_put(op_expiry, default_ttl_s, commit_hlc_us);
                    *expiry = resolved;
                    batch_expiries.insert(key.clone(), resolved);
                }
                CommittedMutation::Patch {
                    key,
                    previous,
                    expiry,
                    ..
                } => {
                    if previous.version == provisional_version {
                        previous.updated_at_micros = updated_at_micros;
                        if let Some(&prior_expiry) = batch_expiries.get(key) {
                            previous.expiry = prior_expiry;
                        }
                    }
                    let resolved = DocumentExpiry::resolve_patch(
                        op_expiry,
                        previous.expiry,
                        default_ttl_s,
                        commit_hlc_us,
                    );
                    *expiry = resolved;
                    batch_expiries.insert(key.clone(), resolved);
                }
                CommittedMutation::Delete { key, previous, .. } => {
                    if previous.version == provisional_version {
                        previous.updated_at_micros = updated_at_micros;
                        if let Some(&prior_expiry) = batch_expiries.get(key) {
                            previous.expiry = prior_expiry;
                        }
                    }
                    batch_expiries.remove(key);
                }
                CommittedMutation::NoopDelete { .. } => {}
            }
        }
        mutations
    }
}

pub(super) async fn stage_batch_mutations(
    documents: &DocumentState,
    req: &BatchRequest,
    provisional_version: DocumentVersion,
    reads: Option<&MutationReads>,
    effective_now_us: u64,
) -> Result<StagedBatch, DocError> {
    let mut overlay: BTreeMap<Bytes, Option<StoredDocument>> = BTreeMap::new();
    let mut mutations = Vec::with_capacity(req.ops.len());
    let mut op_expiries = Vec::with_capacity(req.ops.len());
    let mut running_encoded_len = check_batch_encoded_len(
        DOC_RECORD_HEADER_BYTES,
        req.idempotency_key.as_deref().map_or(0, str::len),
    )?;

    for (idx, op) in req.ops.iter().enumerate() {
        let key = op.key();
        let op_index = u32::try_from(idx).unwrap_or(u32::MAX);
        let current = match overlay.get(key) {
            Some(staged) => staged.clone(),
            None => {
                documents
                    .live_before_image(key, reads, effective_now_us)
                    .await?
            }
        };
        let current = current.as_ref();
        let eval_res = match op {
            BatchMutation::Put(r) => evaluate_put(r, current).map(|m| (m, r.expiry)),
            BatchMutation::Patch(r) => {
                evaluate_patch_with_limit(r, current, Some(running_encoded_len))
                    .map(|m| (m, r.expiry))
            }
            BatchMutation::Delete(r) => evaluate_delete(r, current).map(|m| (m, None)),
        };
        let (mutation, op_expiry) = eval_res.map_err(|err| match err {
            DocError::VersionMismatch { .. }
            | DocError::ConditionFailed(_)
            | DocError::Patch(_) => DocError::BatchOp {
                op_index,
                key: Bytes::copy_from_slice(key),
                source: Box::new(err),
            },
            other => other,
        })?;
        let mutation_len = mutation_encoded_len(&mutation)?;
        running_encoded_len = check_batch_encoded_len(running_encoded_len, mutation_len)?;
        match &mutation {
            CommittedMutation::Put {
                key,
                new_json,
                expiry,
                ..
            }
            | CommittedMutation::Patch {
                key,
                new_json,
                expiry,
                ..
            } => {
                overlay.insert(
                    key.clone(),
                    Some(StoredDocument {
                        key: key.clone(),
                        json: new_json.clone(),
                        version: provisional_version,
                        // Filled in after staging finishes and the batch receives its HLC.
                        updated_at_micros: 0,
                        expiry: *expiry,
                    }),
                );
            }
            CommittedMutation::Delete { key, .. } => {
                overlay.insert(key.clone(), None);
            }
            CommittedMutation::NoopDelete { .. } => {}
        }
        mutations.push(mutation);
        op_expiries.push(op_expiry);
    }
    Ok(StagedBatch {
        mutations,
        op_expiries,
        provisional_version,
    })
}

fn check_batch_encoded_len(running: usize, add: usize) -> Result<usize, DocError> {
    let next = running
        .checked_add(add)
        .ok_or_else(|| DocError::Codec("doc log record length overflow".to_owned()))?;
    if next > MAX_DOC_LOG_RECORD_BYTES {
        return Err(DocError::InvalidRequest(format!(
            "encoded document mutation ({next} bytes) exceeds limit {MAX_DOC_LOG_RECORD_BYTES}"
        )));
    }
    Ok(next)
}

pub(crate) fn evaluate_delete(
    req: &DeleteRequest,
    current: Option<&StoredDocument>,
) -> Result<CommittedMutation, DocError> {
    check_if_version(req.if_version, current)?;
    match current {
        Some(existing) => Ok(CommittedMutation::Delete {
            key: req.key.clone(),
            previous: doc_to_snapshot(existing),
            reason: DeleteReason::Write,
        }),
        None => Ok(CommittedMutation::NoopDelete {
            key: req.key.clone(),
        }),
    }
}

fn check_if_version(
    expected: Option<DocumentVersion>,
    current: Option<&StoredDocument>,
) -> Result<(), DocError> {
    if let Some(exp) = expected {
        let actual = current.map(|d| d.version);
        if actual != Some(exp) {
            return Err(DocError::VersionMismatch {
                expected: Some(exp),
                actual,
            });
        }
    }
    Ok(())
}

pub(super) fn doc_to_snapshot(doc: &StoredDocument) -> PreviousDocSnapshot {
    PreviousDocSnapshot {
        json: doc.json.clone(),
        version: doc.version,
        updated_at_micros: doc.updated_at_micros,
        expiry: doc.expiry,
    }
}

pub(crate) fn validate_encoded_key(key: &[u8]) -> Result<(), DocError> {
    if key.is_empty() || key.len() > MAX_ENCODED_KEY_BYTES {
        return Err(DocError::InvalidKeyBytes(format!(
            "encoded key length {} out of bounds 1..={MAX_ENCODED_KEY_BYTES}",
            key.len()
        )));
    }
    if crate::index::is_local_index_key(key) {
        return Err(DocError::InvalidKeyBytes(
            "reserved internal local index prefix is forbidden in client keys".to_owned(),
        ));
    }
    Ok(())
}

fn validate_idempotency_key(key: Option<&str>) -> Result<(), DocError> {
    let Some(k) = key else {
        return Ok(());
    };
    if k.is_empty() || k.len() > MAX_IDEMPOTENCY_KEY_BYTES {
        return Err(DocError::InvalidRequest(format!(
            "idempotency_key length {} out of bounds 1..={MAX_IDEMPOTENCY_KEY_BYTES}",
            k.len()
        )));
    }
    if k.chars().any(char::is_control) {
        return Err(DocError::InvalidRequest(
            "idempotency_key must not contain control characters".to_owned(),
        ));
    }
    Ok(())
}

pub fn validate_put_request(req: &PutRequest) -> Result<(), DocError> {
    validate_encoded_key(&req.key)?;
    if req.json.len() > MAX_DOCUMENT_BYTES {
        return Err(DocError::InvalidDocument(format!(
            "document ({} bytes) exceeds limit {MAX_DOCUMENT_BYTES}",
            req.json.len()
        )));
    }
    let _ = validate_json_document_bytes(&req.json)
        .map_err(|e| DocError::InvalidDocument(e.to_string()))?;
    if req.if_not_exists && req.if_version.is_some() {
        return Err(DocError::InvalidRequest(
            "if_not_exists and if_version are mutually exclusive".to_owned(),
        ));
    }
    if matches!(req.expiry, Some(WriteExpiry::TtlSeconds(0))) {
        return Err(DocError::InvalidRequest(
            "ttl_seconds override must be >= 1 second".to_owned(),
        ));
    }
    validate_idempotency_key(req.idempotency_key.as_deref())
}

pub fn validate_patch_request(req: &PatchRequest) -> Result<(), DocError> {
    validate_encoded_key(&req.key)?;
    if req.ops.is_empty() || req.ops.len() > MAX_PATCH_OPS {
        return Err(DocError::InvalidRequest(format!(
            "patch op count {} out of bounds 1..={MAX_PATCH_OPS}",
            req.ops.len()
        )));
    }
    if matches!(req.expiry, Some(WriteExpiry::TtlSeconds(0))) {
        return Err(DocError::InvalidRequest(
            "ttl_seconds override must be >= 1 second".to_owned(),
        ));
    }
    validate_idempotency_key(req.idempotency_key.as_deref())?;
    if let Some(expr) = req.precondition_cel.as_deref() {
        let _ = crate::cel::CelProgram::compile(expr)
            .map_err(|e| DocError::InvalidRequest(format!("invalid precondition_cel: {e}")))?;
    }
    for op in &req.ops {
        validate_patch_op(op)?;
    }
    Ok(())
}

fn validate_patch_op(op: &PatchOp) -> Result<(), PatchError> {
    match op {
        PatchOp::Set { path, value }
        | PatchOp::Add { path, value }
        | PatchOp::Replace { path, value } => {
            let segs = parse_json_pointer(path)?;
            if value.len() > MAX_DOCUMENT_BYTES {
                return Err(PatchError::DocumentTooLarge {
                    size: value.len(),
                    limit: MAX_DOCUMENT_BYTES,
                });
            }
            let (span, val_depth) = validate_json_value_no_dups_with_depth(value)?;
            if segs.is_empty() && value.get(span.start) != Some(&b'{') {
                return Err(PatchError::InvalidJson(
                    "document root must remain a JSON object".to_owned(),
                ));
            }
            if segs.len().saturating_add(val_depth) > MAX_JSON_DEPTH {
                return Err(PatchError::InvalidJson(format!(
                    "JSON nesting exceeds max depth {MAX_JSON_DEPTH}"
                )));
            }
            Ok(())
        }
        PatchOp::Remove { path } => {
            let segs = parse_json_pointer(path)?;
            if segs.is_empty() {
                return Err(PatchError::InvalidPointer(
                    "cannot remove document root".to_owned(),
                ));
            }
            Ok(())
        }
        PatchOp::Increment { path, delta } => {
            let _ = parse_json_pointer(path)?;
            if let IncrementDelta::Float(d) = delta
                && !d.is_finite()
            {
                return Err(PatchError::TypeMismatch(
                    "increment float delta must be finite".to_owned(),
                ));
            }
            Ok(())
        }
        PatchOp::Move { from_path, to_path } => {
            let from_segs = parse_json_pointer(from_path)?;
            let to_segs = parse_json_pointer(to_path)?;
            if to_segs.len() > from_segs.len() && to_segs[..from_segs.len()] == from_segs[..] {
                return Err(PatchError::InvalidPointer(format!(
                    "cannot move {from_path:?} into its own descendant {to_path:?}"
                )));
            }
            Ok(())
        }
    }
}

pub fn validate_delete_request(req: &DeleteRequest) -> Result<(), DocError> {
    validate_encoded_key(&req.key)?;
    validate_idempotency_key(req.idempotency_key.as_deref())
}

pub fn validate_batch_request(
    req: &BatchRequest,
    group_depth: Option<usize>,
) -> Result<(), DocError> {
    if req.ops.is_empty() || req.ops.len() > MAX_BATCH_OPS {
        return Err(DocError::InvalidRequest(format!(
            "batch op count {} out of bounds 1..={MAX_BATCH_OPS}",
            req.ops.len()
        )));
    }
    validate_idempotency_key(req.idempotency_key.as_deref())?;
    let mut expected_group: Option<Bytes> = None;
    for op in &req.ops {
        match op {
            BatchMutation::Put(r) => validate_put_request(r)?,
            BatchMutation::Patch(r) => validate_patch_request(r)?,
            BatchMutation::Delete(r) => validate_delete_request(r)?,
        }
        if let Some(depth) = group_depth {
            let tuple = decode_tuple(op.key())?;
            let group = group_prefix_bytes(&tuple.0, depth)?;
            match &expected_group {
                None => expected_group = Some(group),
                Some(exp) if *exp != group => {
                    return Err(DocError::CrossGroupBatch {
                        expected_group: exp.clone(),
                        actual_group: group,
                    });
                }
                Some(_) => {}
            }
        }
    }
    Ok(())
}
