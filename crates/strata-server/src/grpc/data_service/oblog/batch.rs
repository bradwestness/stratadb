//! Atomic stateless `Batch` execution over [`strata_node::oblog::OblogOwner`].

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_node::doc::{
    BatchMutation, BatchRequest, CommittedMutation, DOC_RECORD_HEADER_BYTES, DeleteReason,
    DocError, DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion,
    MAX_DOC_LOG_RECORD_BYTES, StoredDocument, apply_patch_ops, fingerprint_batch,
    mutation_encoded_len, validate_batch_request,
};
use strata_node::oblog::{OblogOwner, WarmDocument};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tonic::Status;

use crate::grpc::convert::{stored_doc_to_proto, version_to_proto};
use crate::grpc::{ServerContext, StatelessRuntime, map_doc_error};

use super::helpers::{
    check_idem_locked, check_put_preconditions_doc, commit_and_record_oblog_record,
    enforce_oblog_group_cap, ensure_root_json_object, evaluate_patch_precondition_doc,
    map_oblog_error, maybe_pause_commit, resolve_oblog_schema_limits, warm_to_prev_snap,
    warm_to_stored,
};
use super::local_index::stage_stateless_batch_local_index_diffs;

pub(in crate::grpc::data_service) async fn oblog_batch(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    ns: &str,
    ks: &str,
    req: BatchRequest,
    return_previous_flags: &[bool],
) -> Result<v1::BatchResponse, Status> {
    let limits = resolve_oblog_schema_limits(ctx, ns, ks);
    let local_schema = ctx.index_schemas.local_index_schema(ns, ks);
    validate_batch_request(&req, limits.group_depth).map_err(|e| map_doc_error(&e))?;
    let return_patch_docs: Vec<bool> = req
        .ops
        .iter()
        .map(|op| matches!(op, BatchMutation::Patch(p) if p.return_document))
        .collect();
    let fp = fingerprint_batch(&req);
    maybe_pause_commit(ctx, req.idempotency_key.as_deref()).await;

    let mut guard = super::helpers::lock_oblog_owner_or_cancel(ctx, stateless).await?;
    let now_wall_us = ctx.env.clock().wall().0;
    let now_us = i64::try_from(now_wall_us).unwrap_or(i64::MAX);
    if let Some(prev) = check_idem_locked(
        ctx,
        stateless,
        &mut guard,
        req.idempotency_key.as_deref(),
        DocRecordKind::Batch,
        fp,
        now_us,
    )
    .await?
    {
        return prev.to_batch_response(return_previous_flags, &return_patch_docs);
    }

    let (mut mutations, outcomes) = stage_oblog_batch(
        ctx,
        &mut guard,
        &req.ops,
        req.idempotency_key.as_deref(),
        limits.default_ttl_s,
        now_wall_us,
        now_us,
    )
    .await?;

    if let Some(schema) = local_schema.as_deref() {
        let idx_diffs = stage_stateless_batch_local_index_diffs(
            ctx,
            &mut guard,
            schema,
            &mutations,
            now_wall_us,
        )
        .await?;
        mutations.extend(idx_diffs);
    }

    let record = DocLogRecord {
        kind: DocRecordKind::Batch,
        idempotency_key: req.idempotency_key,
        request_fingerprint: fp,
        updated_at_micros: now_us,
        mutations,
    };
    enforce_oblog_group_cap(ctx, &guard, &record, limits, now_wall_us).await?;
    let version =
        commit_and_record_oblog_record(ctx, stateless, &mut guard, &record, now_us).await?;
    drop(guard);

    let results = build_batch_proto_results(outcomes, return_previous_flags, version)?;
    Ok(v1::BatchResponse {
        version: Some(version_to_proto(version)),
        results,
        deduplicated: false,
        achieved_durability: v1::Durability::Archived as i32,
    })
}

enum StagedOpResult {
    Put {
        previous: Option<StoredDocument>,
    },
    Patch {
        key: Bytes,
        new_json: Bytes,
        updated_at_micros: i64,
        expiry: DocumentExpiry,
        return_document: bool,
    },
    Delete {
        deleted: bool,
        previous: Option<StoredDocument>,
    },
}

fn check_running_len(running: usize, add: usize) -> Result<usize, Status> {
    let next = running
        .checked_add(add)
        .ok_or_else(|| Status::invalid_argument("batch encoded record length overflow"))?;
    if next > MAX_DOC_LOG_RECORD_BYTES {
        return Err(Status::invalid_argument(format!(
            "encoded batch ({next} bytes) exceeds limit {MAX_DOC_LOG_RECORD_BYTES}"
        )));
    }
    Ok(next)
}

fn map_batch_op_doc_error(op_index: u32, key: &Bytes, err: DocError) -> Status {
    let wrapped = match err {
        DocError::VersionMismatch { .. } | DocError::ConditionFailed(_) | DocError::Patch(_) => {
            DocError::BatchOp {
                op_index,
                key: key.clone(),
                source: Box::new(err),
            }
        }
        other => other,
    };
    map_doc_error(&wrapped)
}

async fn stage_oblog_batch(
    ctx: &ServerContext,
    guard: &mut OblogOwner,
    ops: &[BatchMutation],
    idempotency_key: Option<&str>,
    default_ttl_s: Option<u32>,
    now_wall_us: u64,
    now_us: i64,
) -> Result<(Vec<CommittedMutation>, Vec<StagedOpResult>), Status> {
    let mut working: BTreeMap<Bytes, Option<WarmDocument>> = BTreeMap::new();
    let mut mutations = Vec::with_capacity(ops.len());
    let mut outcomes = Vec::with_capacity(ops.len());
    let mut running_len =
        check_running_len(DOC_RECORD_HEADER_BYTES, idempotency_key.map_or(0, str::len))?;
    for (idx, op) in ops.iter().enumerate() {
        let op_index = u32::try_from(idx).unwrap_or(u32::MAX);
        let key = Bytes::copy_from_slice(op.key());
        let current = if let Some(entry) = working.get(&key) {
            entry.clone()
        } else {
            guard
                .get_document_merged(ctx.env.as_ref(), &key)
                .await
                .map_err(|e| map_oblog_error(&e))?
                .filter(|d| !d.expiry.is_expired(now_wall_us))
        };
        stage_single_op(
            guard,
            op_index,
            op,
            current,
            default_ttl_s,
            now_wall_us,
            now_us,
            &mut working,
            &mut mutations,
            &mut outcomes,
        )?;
        if let Some(last) = mutations.last() {
            let m_len = mutation_encoded_len(last).map_err(|e| map_doc_error(&e))?;
            running_len = check_running_len(running_len, m_len)?;
        }
    }
    Ok((mutations, outcomes))
}

#[allow(clippy::too_many_arguments)]
fn stage_single_op(
    guard: &OblogOwner,
    op_index: u32,
    op: &BatchMutation,
    current: Option<WarmDocument>,
    default_ttl_s: Option<u32>,
    now_wall_us: u64,
    now_us: i64,
    working: &mut BTreeMap<Bytes, Option<WarmDocument>>,
    mutations: &mut Vec<CommittedMutation>,
    outcomes: &mut Vec<StagedOpResult>,
) -> Result<(), Status> {
    match op {
        BatchMutation::Put(p) => {
            check_put_preconditions_doc(p, current.as_ref())
                .map_err(|e| map_batch_op_doc_error(op_index, &p.key, e))?;
            let expiry = DocumentExpiry::resolve_put(p.expiry, default_ttl_s, now_wall_us);
            mutations.push(CommittedMutation::Put {
                key: p.key.clone(),
                new_json: p.json.clone(),
                previous: current.as_ref().map(warm_to_prev_snap),
                expiry,
            });
            working.insert(
                p.key.clone(),
                Some(WarmDocument {
                    json: p.json.clone(),
                    epoch: guard.head().epoch,
                    position: strata_substrate::LogPosition(
                        guard.commit_index().0.saturating_add(1),
                    ),
                    updated_at_micros: now_us,
                    expiry,
                }),
            );
            outcomes.push(StagedOpResult::Put {
                previous: current.map(|d| warm_to_stored(p.key.clone(), &d)),
            });
        }
        BatchMutation::Patch(p) => {
            stage_patch_op(
                guard,
                op_index,
                p,
                current,
                default_ttl_s,
                now_wall_us,
                now_us,
                working,
                mutations,
                outcomes,
            )?;
        }
        BatchMutation::Delete(d) => {
            stage_delete_op(op_index, d, current, working, mutations, outcomes)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn stage_patch_op(
    guard: &OblogOwner,
    op_index: u32,
    p: &strata_node::doc::PatchRequest,
    current: Option<WarmDocument>,
    default_ttl_s: Option<u32>,
    now_wall_us: u64,
    now_us: i64,
    working: &mut BTreeMap<Bytes, Option<WarmDocument>>,
    mutations: &mut Vec<CommittedMutation>,
    outcomes: &mut Vec<StagedOpResult>,
) -> Result<(), Status> {
    let prev = current.ok_or_else(|| map_doc_error(&DocError::NotFound))?;
    let actual = DocumentVersion {
        epoch: prev.epoch,
        position: prev.position,
    };
    if let Some(exp) = p.if_version
        && actual != exp
    {
        return Err(map_batch_op_doc_error(
            op_index,
            &p.key,
            DocError::VersionMismatch {
                expected: Some(exp),
                actual: Some(actual),
            },
        ));
    }
    evaluate_patch_precondition_doc(&p.key, &prev.json, p.precondition_cel.as_deref())
        .map_err(|e| map_batch_op_doc_error(op_index, &p.key, e))?;
    let new_json = apply_patch_ops(&prev.json, &p.ops)
        .map_err(|e| map_batch_op_doc_error(op_index, &p.key, DocError::Patch(e)))?;
    ensure_root_json_object(&new_json)?;
    let expiry = DocumentExpiry::resolve_patch(p.expiry, prev.expiry, default_ttl_s, now_wall_us);
    mutations.push(CommittedMutation::Patch {
        key: p.key.clone(),
        new_json: new_json.clone(),
        previous: warm_to_prev_snap(&prev),
        expiry,
    });
    working.insert(
        p.key.clone(),
        Some(WarmDocument {
            json: new_json.clone(),
            epoch: guard.head().epoch,
            position: strata_substrate::LogPosition(guard.commit_index().0.saturating_add(1)),
            updated_at_micros: now_us,
            expiry,
        }),
    );
    outcomes.push(StagedOpResult::Patch {
        key: p.key.clone(),
        new_json,
        updated_at_micros: now_us,
        expiry,
        return_document: p.return_document,
    });
    Ok(())
}

fn stage_delete_op(
    op_index: u32,
    d: &strata_node::doc::DeleteRequest,
    current: Option<WarmDocument>,
    working: &mut BTreeMap<Bytes, Option<WarmDocument>>,
    mutations: &mut Vec<CommittedMutation>,
    outcomes: &mut Vec<StagedOpResult>,
) -> Result<(), Status> {
    if let Some(exp) = d.if_version {
        let actual = current.as_ref().map(|c| DocumentVersion {
            epoch: c.epoch,
            position: c.position,
        });
        if actual != Some(exp) {
            return Err(map_batch_op_doc_error(
                op_index,
                &d.key,
                DocError::VersionMismatch {
                    expected: Some(exp),
                    actual,
                },
            ));
        }
    }
    if let Some(prev) = current {
        mutations.push(CommittedMutation::Delete {
            key: d.key.clone(),
            previous: warm_to_prev_snap(&prev),
            reason: DeleteReason::Write,
        });
        working.insert(d.key.clone(), None);
        outcomes.push(StagedOpResult::Delete {
            deleted: true,
            previous: Some(warm_to_stored(d.key.clone(), &prev)),
        });
    } else {
        mutations.push(CommittedMutation::NoopDelete { key: d.key.clone() });
        outcomes.push(StagedOpResult::Delete {
            deleted: false,
            previous: None,
        });
    }
    Ok(())
}

fn build_batch_proto_results(
    outcomes: Vec<StagedOpResult>,
    return_previous_flags: &[bool],
    version: DocumentVersion,
) -> Result<Vec<v1::BatchOpResult>, Status> {
    let mut out = Vec::with_capacity(outcomes.len());
    for (idx, item) in outcomes.into_iter().enumerate() {
        let want_prev = return_previous_flags.get(idx).copied().unwrap_or(false);
        let result = match item {
            StagedOpResult::Put { previous } => v1::batch_op_result::Result::Put(v1::PutResponse {
                version: Some(version_to_proto(version)),
                previous: if want_prev {
                    previous.map(stored_doc_to_proto).transpose()?
                } else {
                    None
                },
                deduplicated: false,
                achieved_durability: v1::Durability::Archived as i32,
            }),
            StagedOpResult::Patch {
                key,
                new_json,
                updated_at_micros,
                expiry,
                return_document,
            } => v1::batch_op_result::Result::Patch(v1::PatchResponse {
                version: Some(version_to_proto(version)),
                document: if return_document {
                    Some(stored_doc_to_proto(StoredDocument {
                        key,
                        json: new_json,
                        version,
                        updated_at_micros,
                        expiry,
                    })?)
                } else {
                    None
                },
                deduplicated: false,
                achieved_durability: v1::Durability::Archived as i32,
            }),
            StagedOpResult::Delete { deleted, previous } => {
                v1::batch_op_result::Result::Delete(v1::DeleteResponse {
                    deleted,
                    version: deleted.then(|| version_to_proto(version)),
                    previous: previous.map(stored_doc_to_proto).transpose()?,
                    deduplicated: false,
                    achieved_durability: v1::Durability::Archived as i32,
                })
            }
        };
        out.push(v1::BatchOpResult {
            result: Some(result),
        });
    }
    Ok(out)
}
