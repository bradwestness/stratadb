//! Shared stateless oblog helpers: schema limits, group-size caps, epoch authority checks,
//! serialized idempotency lookups, warm-follower sync, and precondition checks.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::{decode_tuple, exclusive_prefix_end, group_prefix_bytes};
use strata_node::cel::{CelMatch, CelProgram};
use strata_node::doc::{
    CommittedMutation, DocError, DocLogRecord, DocRecordKind, DocumentVersion, PreviousDocSnapshot,
    PutRequest, StoredDocument,
};
use strata_node::oblog::{OblogError, OblogOwner, WarmDocument};
use strata_substrate::{Clock, Env};
use tonic::Status;

use crate::grpc::{OblogIdemRecord, ServerContext, StatelessRuntime, map_doc_error};

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct OblogSchemaLimits {
    pub(super) group_depth: Option<usize>,
    pub(super) default_ttl_s: Option<u32>,
    pub(super) max_group_bytes: Option<u64>,
}

pub(super) fn resolve_oblog_schema_limits(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
) -> OblogSchemaLimits {
    if let Some(schema) = ctx.index_schemas.get(ns, ks) {
        return OblogSchemaLimits {
            group_depth: (schema.group_depth > 0).then_some(schema.group_depth as usize),
            default_ttl_s: schema.default_ttl_s,
            max_group_bytes: schema.max_group_bytes,
        };
    }
    if ns == ctx.namespace && ks == ctx.keyspace {
        return OblogSchemaLimits {
            group_depth: ctx.configured_group_depth,
            default_ttl_s: None,
            max_group_bytes: None,
        };
    }
    OblogSchemaLimits::default()
}

pub(in crate::grpc) fn map_oblog_error(err: &OblogError) -> Status {
    match err {
        OblogError::Fenced | OblogError::HeadConflict(_) | OblogError::NotActivated(_) => {
            Status::unavailable(err.to_string())
        }
        OblogError::InvalidConfig
        | OblogError::InvalidProfile(_)
        | OblogError::InvalidPartition(_) => Status::invalid_argument(err.to_string()),
        _ => Status::internal(err.to_string()),
    }
}

pub(super) fn warm_to_stored(key: Bytes, doc: &WarmDocument) -> StoredDocument {
    StoredDocument {
        key,
        json: doc.json.clone(),
        version: DocumentVersion {
            epoch: doc.epoch,
            position: doc.position,
        },
        updated_at_micros: doc.updated_at_micros,
        expiry: doc.expiry,
    }
}

pub(in crate::grpc::data_service) fn warm_to_prev_snap(d: &WarmDocument) -> PreviousDocSnapshot {
    PreviousDocSnapshot {
        json: d.json.clone(),
        version: DocumentVersion {
            epoch: d.epoch,
            position: d.position,
        },
        updated_at_micros: d.updated_at_micros,
        expiry: d.expiry,
    }
}

pub(super) fn ensure_root_json_object(json: &[u8]) -> Result<(), Status> {
    if json.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(Status::invalid_argument(
            "document root must remain a JSON object",
        ));
    }
    Ok(())
}

pub(in crate::grpc::data_service) async fn lock_oblog_owner_or_cancel<'a>(
    ctx: &ServerContext,
    stateless: &'a StatelessRuntime,
) -> Result<tokio::sync::MutexGuard<'a, OblogOwner>, Status> {
    let mut force_cancel = ctx.subscribe_force_cancel();
    let mut guard =
        super::super::run_store_op_or_cancel(&mut force_cancel, stateless.owner.lock()).await?;
    ctx.observe_pending_external_wall_on_oblog(&mut guard);
    Ok(guard)
}

pub(in crate::grpc::data_service) async fn confirm_oblog_authority(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    guard: &mut OblogOwner,
) -> Result<(), Status> {
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = super::super::run_store_op_or_cancel(
        &mut force_cancel,
        stateless.epoch_checker.confirm(ctx.env.as_ref()),
    )
    .await?;
    if let Err(err) = res {
        if matches!(err, OblogError::Fenced) {
            guard.mark_fenced();
        }
        return Err(map_oblog_error(&err));
    }
    Ok(())
}

/// Checks idempotency while holding `stateless.owner.lock()`, confirming owner epoch authority
/// before returning any cached replay or conflict so a fenced owner never serves stale results.
pub(super) async fn check_idem_locked(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    guard: &mut OblogOwner,
    key: Option<&str>,
    kind: DocRecordKind,
    fingerprint: u64,
    now_us: i64,
) -> Result<Option<OblogIdemRecord>, Status> {
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let Some(idem_key) = key else {
        return Ok(None);
    };
    let lookup_res = {
        let cache = stateless.idempotency.lock().await;
        cache.lookup(idem_key, kind, fingerprint, now_us)
    };
    match lookup_res {
        Ok(None) => Ok(None),
        Ok(Some(prev)) => {
            confirm_oblog_authority(ctx, stateless, guard).await?;
            Ok(Some(prev))
        }
        Err(conflict) => {
            confirm_oblog_authority(ctx, stateless, guard).await?;
            Err(conflict)
        }
    }
}

/// Commits one encoded [`DocLogRecord`] on `guard`, syncs any warm follower, and records the
/// idempotency entry while still holding `stateless.owner.lock()`.
pub(in crate::grpc::data_service) async fn commit_and_record_oblog_record(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    guard: &mut OblogOwner,
    record: &DocLogRecord,
    now_us: i64,
) -> Result<DocumentVersion, Status> {
    let mut force_cancel = ctx.subscribe_force_cancel();
    let encoded = record.encode().map_err(|e| map_doc_error(&e))?;
    let positions = super::super::run_store_op_or_cancel(
        &mut force_cancel,
        guard.commit_batch(ctx.env.as_ref(), vec![encoded]),
    )
    .await?
    .map_err(|e| map_oblog_error(&e))?;
    let position = positions
        .first()
        .copied()
        .ok_or_else(|| Status::internal("oblog commit batch returned no position"))?;
    let version = DocumentVersion {
        epoch: guard.head().epoch,
        position,
    };
    let write_ops = u64::try_from(record.mutations.len().max(1)).unwrap_or(1);
    let mono_ms = ctx.env.clock().now().0 / 1_000_000;
    ctx.metrics
        .partition_writes
        .record_write(&guard.head().partition_id, write_ops, mono_ms);
    sync_warm_follower(stateless, guard).await;
    if record.idempotency_key.is_some() {
        let mut cache = stateless.idempotency.lock().await;
        cache.record_from_log(version, record, now_us);
    }
    Ok(version)
}

pub(super) async fn enforce_oblog_group_cap(
    ctx: &ServerContext,
    owner: &OblogOwner,
    record: &DocLogRecord,
    limits: OblogSchemaLimits,
    now_us: u64,
) -> Result<(), Status> {
    let (Some(limit), Some(depth)) = (limits.max_group_bytes, limits.group_depth) else {
        return Ok(());
    };
    if depth == 0 {
        return Ok(());
    }
    let effects: BTreeMap<&Bytes, Option<&Bytes>> = record
        .mutations
        .iter()
        .filter_map(CommittedMutation::effect_with_expiry)
        .map(|(key, val)| (key, val.map(|(json, _)| json)))
        .collect();
    if !effects.values().any(Option::is_some) {
        return Ok(());
    }
    let Some((first_key, _)) = effects.first_key_value() else {
        return Ok(());
    };
    let tuple = decode_tuple(first_key).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let group_prefix =
        group_prefix_bytes(&tuple.0, depth).map_err(|e| Status::invalid_argument(e.to_string()))?;
    let group_end = exclusive_prefix_end(&tuple.0[..depth])
        .map_err(|e| Status::invalid_argument(e.to_string()))?;

    let group_docs = owner
        .scan_range_docs_merged(ctx.env.as_ref(), &group_prefix, &group_end)
        .await
        .map_err(|e| map_oblog_error(&e))?;
    let (current_bytes, next_bytes) = compute_group_size_transition(&group_docs, &effects, now_us);
    if next_bytes > limit && next_bytes > current_bytes {
        return Err(map_doc_error(&DocError::GroupSizeLimitExceeded {
            group_prefix,
            limit,
            actual: next_bytes,
        }));
    }
    Ok(())
}

fn compute_group_size_transition(
    group_docs: &BTreeMap<Bytes, WarmDocument>,
    effects: &BTreeMap<&Bytes, Option<&Bytes>>,
    now_us: u64,
) -> (u64, u64) {
    let mut live_sizes: BTreeMap<&[u8], u64> = BTreeMap::new();
    for (k, doc) in group_docs {
        if !doc.expiry.is_expired(now_us) {
            let size = (k.len() as u64).saturating_add(doc.json.len() as u64);
            live_sizes.insert(k.as_ref(), size);
        }
    }
    let current_bytes: u64 = live_sizes.values().copied().sum();
    let mut next_bytes = current_bytes;
    for (key, new_val) in effects {
        if let Some(&old_bytes) = live_sizes.get(key.as_ref()) {
            next_bytes = next_bytes.saturating_sub(old_bytes);
        }
        if let Some(new_json) = new_val {
            let doc_bytes = (key.len() as u64).saturating_add(new_json.len() as u64);
            next_bytes = next_bytes.saturating_add(doc_bytes);
        }
    }
    (current_bytes, next_bytes)
}

pub(super) async fn sync_warm_follower(stateless: &StatelessRuntime, owner: &OblogOwner) {
    if let Some(follower_arc) = &stateless.follower {
        let mut follower = follower_arc.lock().await;
        if let Err(err) = follower.catch_up_from_owner(owner) {
            tracing::warn!(
                partition_id = %owner.head().partition_id,
                error = %err,
                "warm follower catch-up failed after stateless commit"
            );
        }
    }
}

pub(super) async fn maybe_pause_commit(ctx: &ServerContext, idem_key: Option<&str>) {
    let Some(key) = idem_key else {
        return;
    };
    let delay_ms = ctx
        .test_hooks()
        .and_then(|h| h.snapshot().paused_commits.get(key).copied());
    if let Some(ms) = delay_ms
        && ms > 0
    {
        tokio::time::sleep(std::time::Duration::from_millis(ms.min(5_000))).await;
    }
}

pub(super) fn check_put_preconditions_doc(
    req: &PutRequest,
    existing: Option<&WarmDocument>,
) -> Result<(), DocError> {
    if req.if_not_exists
        && let Some(prev) = existing
    {
        return Err(DocError::VersionMismatch {
            expected: None,
            actual: Some(DocumentVersion {
                epoch: prev.epoch,
                position: prev.position,
            }),
        });
    }
    check_expected_version_doc(req.if_version, existing)
}

pub(super) fn check_put_preconditions(
    req: &PutRequest,
    existing: Option<&WarmDocument>,
) -> Result<(), Status> {
    check_put_preconditions_doc(req, existing).map_err(|e| map_doc_error(&e))
}

pub(super) fn check_expected_version_doc(
    expected: Option<DocumentVersion>,
    existing: Option<&WarmDocument>,
) -> Result<(), DocError> {
    let Some(exp) = expected else {
        return Ok(());
    };
    let actual = existing.map(|d| DocumentVersion {
        epoch: d.epoch,
        position: d.position,
    });
    if actual != Some(exp) {
        return Err(DocError::VersionMismatch {
            expected: Some(exp),
            actual,
        });
    }
    Ok(())
}

pub(super) fn check_expected_version(
    expected: Option<DocumentVersion>,
    existing: Option<&WarmDocument>,
) -> Result<(), Status> {
    check_expected_version_doc(expected, existing).map_err(|e| map_doc_error(&e))
}

pub(super) fn evaluate_patch_precondition_doc(
    key: &[u8],
    json: &[u8],
    precondition_cel: Option<&str>,
) -> Result<(), DocError> {
    let Some(expr) = precondition_cel else {
        return Ok(());
    };
    let prog = CelProgram::compile(expr)
        .map_err(|e| DocError::InvalidRequest(format!("invalid precondition_cel: {e}")))?;
    let tuple = decode_tuple(key).map_err(|e| DocError::InvalidRequest(e.to_string()))?;
    match prog.eval_bool(json, &tuple) {
        CelMatch::Matched => Ok(()),
        CelMatch::NotMatched | CelMatch::RuntimeError => Err(DocError::ConditionFailed(format!(
            "precondition_cel {expr:?} evaluated to false"
        ))),
    }
}

pub(super) fn evaluate_patch_precondition(
    key: &[u8],
    json: &[u8],
    precondition_cel: Option<&str>,
) -> Result<(), Status> {
    evaluate_patch_precondition_doc(key, json, precondition_cel).map_err(|e| map_doc_error(&e))
}
