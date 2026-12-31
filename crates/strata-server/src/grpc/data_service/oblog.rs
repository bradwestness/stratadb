//! Stateless `object` and `memory-object` `StrataData` write & point-read handlers (`Get`,
//! `Put`, `Patch`, `Delete`, `Batch`) with strict RFC 8259 JSON validation, serialized durable
//! idempotency deduplication (`I6`), group-cap & TTL enforcement, synchronous local secondary
//! index maintenance (`I11`), merged SST+overlay reads, and warm follower mirror sync.

pub(super) mod batch;
pub(crate) mod feed;
pub(crate) mod feed_decode;
mod helpers;
pub(crate) mod idempotency;
pub(crate) mod local_index;
mod local_index_maint;
pub(super) mod queries;

pub(super) use batch::oblog_batch;
pub(in crate::grpc) use helpers::map_oblog_error;
use helpers::{
    check_expected_version, check_idem_locked, check_put_preconditions, enforce_oblog_group_cap,
    ensure_root_json_object, evaluate_patch_precondition, maybe_pause_commit,
    resolve_oblog_schema_limits, warm_to_stored,
};
pub(super) use helpers::{
    commit_and_record_oblog_record, confirm_oblog_authority, lock_oblog_owner_or_cancel,
    warm_to_prev_snap,
};
use local_index::stage_stateless_local_index_diffs;

use bytes::Bytes;
use strata_node::doc::{
    CommittedMutation, DeleteReason, DeleteRequest, DocError, DocLogRecord, DocRecordKind,
    DocumentExpiry, PatchRequest, PutRequest, StoredDocument, apply_patch_ops, fingerprint_delete,
    fingerprint_patch, fingerprint_put, validate_delete_request, validate_patch_request,
    validate_put_request,
};
use strata_node::oblog::OblogOwner;
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tonic::Status;

use super::super::convert::{stored_doc_to_proto, version_to_proto};
use super::super::{ServerContext, StatelessRuntime, map_doc_error};

pub(super) async fn oblog_get(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    key: Bytes,
    consistency: i32,
) -> Result<v1::GetResponse, Status> {
    let now_us = ctx.env.clock().wall().0;
    if consistency == v1::ReadConsistency::Eventual as i32
        && let Some(follower_arc) = &stateless.follower
    {
        let mut f = follower_arc.lock().await;
        let doc = f
            .get_eventual_merged(ctx.env.as_ref(), ctx.generation(), &key)
            .await
            .map_err(|e| map_oblog_error(&e))?
            .filter(|w| !w.expiry.is_expired(now_us))
            .map(|w| warm_to_stored(key, &w))
            .map(stored_doc_to_proto)
            .transpose()?;
        return Ok(v1::GetResponse {
            document: doc,
            read_position: f.applied_position().0,
        });
    }
    if consistency != v1::ReadConsistency::Eventual as i32 {
        let mut force_cancel = ctx.subscribe_force_cancel();
        super::run_store_op_or_cancel(
            &mut force_cancel,
            stateless.epoch_checker.confirm(ctx.env.as_ref()),
        )
        .await?
        .map_err(|e| map_oblog_error(&e))?;
    }
    let mut guard = helpers::lock_oblog_owner_or_cancel(ctx, stateless).await?;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let read_position = guard.commit_index().0;
    let doc = guard
        .get_document_merged(ctx.env.as_ref(), &key)
        .await
        .map_err(|e| map_oblog_error(&e))?
        .filter(|warm| !warm.expiry.is_expired(now_us))
        .map(|warm| warm_to_stored(key, &warm))
        .map(stored_doc_to_proto)
        .transpose()?;
    Ok(v1::GetResponse {
        document: doc,
        read_position,
    })
}

pub(super) async fn oblog_put(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    ns: &str,
    ks: &str,
    req: PutRequest,
    return_previous: bool,
) -> Result<v1::PutResponse, Status> {
    validate_put_request(&req).map_err(|e| map_doc_error(&e))?;
    let limits = resolve_oblog_schema_limits(ctx, ns, ks);
    let local_schema = ctx.index_schemas.local_index_schema(ns, ks);
    let fp = fingerprint_put(&req);
    maybe_pause_commit(ctx, req.idempotency_key.as_deref()).await;

    let mut guard = helpers::lock_oblog_owner_or_cancel(ctx, stateless).await?;
    let now_wall_us = ctx.env.clock().wall().0;
    let now_us = i64::try_from(now_wall_us).unwrap_or(i64::MAX);
    if let Some(prev) = check_idem_locked(
        ctx,
        stateless,
        &mut guard,
        req.idempotency_key.as_deref(),
        DocRecordKind::Put,
        fp,
        now_us,
    )
    .await?
    {
        return prev.to_put_response(return_previous);
    }

    let existing = guard
        .get_document_merged(ctx.env.as_ref(), &req.key)
        .await
        .map_err(|e| map_oblog_error(&e))?
        .filter(|doc| !doc.expiry.is_expired(now_wall_us));
    check_put_preconditions(&req, existing.as_ref())?;
    let expiry = DocumentExpiry::resolve_put(req.expiry, limits.default_ttl_s, now_wall_us);
    let mut mutations = vec![CommittedMutation::Put {
        key: req.key.clone(),
        new_json: req.json.clone(),
        previous: existing.as_ref().map(warm_to_prev_snap),
        expiry,
    }];
    if let Some(schema) = local_schema.as_deref() {
        let idx_diffs = stage_stateless_local_index_diffs(
            ctx,
            &mut guard,
            schema,
            &req.key,
            existing.as_ref().map(|d| d.json.as_ref()),
            Some(req.json.as_ref()),
            expiry,
            now_wall_us,
        )
        .await?;
        mutations.extend(idx_diffs);
    }
    let record = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: req.idempotency_key,
        request_fingerprint: fp,
        updated_at_micros: now_us,
        mutations,
    };
    enforce_oblog_group_cap(ctx, &guard, &record, limits, now_wall_us).await?;
    let version =
        commit_and_record_oblog_record(ctx, stateless, &mut guard, &record, now_us).await?;
    drop(guard);

    let previous = if return_previous {
        existing
            .as_ref()
            .map(|d| stored_doc_to_proto(warm_to_stored(req.key, d)))
            .transpose()?
    } else {
        None
    };
    Ok(v1::PutResponse {
        version: Some(version_to_proto(version)),
        previous,
        deduplicated: false,
        achieved_durability: v1::Durability::Archived as i32,
    })
}

pub(super) async fn oblog_patch(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    ns: &str,
    ks: &str,
    req: PatchRequest,
) -> Result<v1::PatchResponse, Status> {
    validate_patch_request(&req).map_err(|e| map_doc_error(&e))?;
    let limits = resolve_oblog_schema_limits(ctx, ns, ks);
    let local_schema = ctx.index_schemas.local_index_schema(ns, ks);
    let fp = fingerprint_patch(&req);
    maybe_pause_commit(ctx, req.idempotency_key.as_deref()).await;

    let mut guard = helpers::lock_oblog_owner_or_cancel(ctx, stateless).await?;
    let now_wall_us = ctx.env.clock().wall().0;
    let now_us = i64::try_from(now_wall_us).unwrap_or(i64::MAX);
    if let Some(prev) = check_idem_locked(
        ctx,
        stateless,
        &mut guard,
        req.idempotency_key.as_deref(),
        DocRecordKind::Patch,
        fp,
        now_us,
    )
    .await?
    {
        return prev.to_patch_response(req.return_document);
    }

    let (record, new_json, expiry) = stage_oblog_patch_record(
        ctx,
        &mut guard,
        &req,
        fp,
        limits,
        local_schema.as_deref(),
        now_wall_us,
        now_us,
    )
    .await?;
    enforce_oblog_group_cap(ctx, &guard, &record, limits, now_wall_us).await?;
    let version =
        commit_and_record_oblog_record(ctx, stateless, &mut guard, &record, now_us).await?;
    drop(guard);

    let document = if req.return_document {
        Some(stored_doc_to_proto(StoredDocument {
            key: req.key,
            json: new_json,
            version,
            updated_at_micros: now_us,
            expiry,
        })?)
    } else {
        None
    };
    Ok(v1::PatchResponse {
        version: Some(version_to_proto(version)),
        document,
        deduplicated: false,
        achieved_durability: v1::Durability::Archived as i32,
    })
}

#[allow(clippy::too_many_arguments)]
async fn stage_oblog_patch_record(
    ctx: &ServerContext,
    guard: &mut OblogOwner,
    req: &PatchRequest,
    fp: u64,
    limits: helpers::OblogSchemaLimits,
    local_schema: Option<&strata_node::catalog::KeyspaceSchema>,
    now_wall_us: u64,
    now_us: i64,
) -> Result<(DocLogRecord, Bytes, DocumentExpiry), Status> {
    let existing = guard
        .get_document_merged(ctx.env.as_ref(), &req.key)
        .await
        .map_err(|e| map_oblog_error(&e))?
        .filter(|doc| !doc.expiry.is_expired(now_wall_us))
        .ok_or_else(|| map_doc_error(&DocError::NotFound))?;
    check_expected_version(req.if_version, Some(&existing))?;
    evaluate_patch_precondition(&req.key, &existing.json, req.precondition_cel.as_deref())?;
    let new_json = apply_patch_ops(&existing.json, &req.ops)
        .map_err(|e| map_doc_error(&DocError::Patch(e)))?;
    ensure_root_json_object(&new_json)?;
    let expiry = DocumentExpiry::resolve_patch(
        req.expiry,
        existing.expiry,
        limits.default_ttl_s,
        now_wall_us,
    );
    let mut mutations = vec![CommittedMutation::Patch {
        key: req.key.clone(),
        new_json: new_json.clone(),
        previous: warm_to_prev_snap(&existing),
        expiry,
    }];
    if let Some(schema) = local_schema {
        let idx_diffs = stage_stateless_local_index_diffs(
            ctx,
            guard,
            schema,
            &req.key,
            Some(existing.json.as_ref()),
            Some(new_json.as_ref()),
            expiry,
            now_wall_us,
        )
        .await?;
        mutations.extend(idx_diffs);
    }
    let record = DocLogRecord {
        kind: DocRecordKind::Patch,
        idempotency_key: req.idempotency_key.clone(),
        request_fingerprint: fp,
        updated_at_micros: now_us,
        mutations,
    };
    Ok((record, new_json, expiry))
}

pub(super) async fn oblog_delete(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    ns: &str,
    ks: &str,
    req: DeleteRequest,
) -> Result<v1::DeleteResponse, Status> {
    validate_delete_request(&req).map_err(|e| map_doc_error(&e))?;
    let local_schema = ctx.index_schemas.local_index_schema(ns, ks);
    let fp = fingerprint_delete(&req);
    maybe_pause_commit(ctx, req.idempotency_key.as_deref()).await;

    let mut guard = helpers::lock_oblog_owner_or_cancel(ctx, stateless).await?;
    let now_wall_us = ctx.env.clock().wall().0;
    let now_us = i64::try_from(now_wall_us).unwrap_or(i64::MAX);
    if let Some(prev) = check_idem_locked(
        ctx,
        stateless,
        &mut guard,
        req.idempotency_key.as_deref(),
        DocRecordKind::Delete,
        fp,
        now_us,
    )
    .await?
    {
        return prev.to_delete_response();
    }

    let existing = guard
        .get_document_merged(ctx.env.as_ref(), &req.key)
        .await
        .map_err(|e| map_oblog_error(&e))?
        .filter(|doc| !doc.expiry.is_expired(now_wall_us));
    check_expected_version(req.if_version, existing.as_ref())?;
    let Some(prev) = existing else {
        return finish_oblog_noop_delete(ctx, stateless, &mut guard, req, fp, now_us).await;
    };
    let mut mutations = vec![CommittedMutation::Delete {
        key: req.key.clone(),
        previous: warm_to_prev_snap(&prev),
        reason: DeleteReason::Write,
    }];
    if let Some(schema) = local_schema.as_deref() {
        let idx_diffs = stage_stateless_local_index_diffs(
            ctx,
            &mut guard,
            schema,
            &req.key,
            Some(prev.json.as_ref()),
            None,
            DocumentExpiry::default(),
            now_wall_us,
        )
        .await?;
        mutations.extend(idx_diffs);
    }
    let record = DocLogRecord {
        kind: DocRecordKind::Delete,
        idempotency_key: req.idempotency_key,
        request_fingerprint: fp,
        updated_at_micros: now_us,
        mutations,
    };
    let version =
        commit_and_record_oblog_record(ctx, stateless, &mut guard, &record, now_us).await?;
    drop(guard);

    let previous = Some(stored_doc_to_proto(warm_to_stored(req.key, &prev))?);
    Ok(v1::DeleteResponse {
        deleted: true,
        version: Some(version_to_proto(version)),
        previous,
        deduplicated: false,
        achieved_durability: v1::Durability::Archived as i32,
    })
}

async fn finish_oblog_noop_delete(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    guard: &mut OblogOwner,
    req: DeleteRequest,
    fp: u64,
    now_us: i64,
) -> Result<v1::DeleteResponse, Status> {
    if req.idempotency_key.is_some() {
        let record = DocLogRecord {
            kind: DocRecordKind::Delete,
            idempotency_key: req.idempotency_key,
            request_fingerprint: fp,
            updated_at_micros: now_us,
            mutations: vec![CommittedMutation::NoopDelete { key: req.key }],
        };
        let _ = commit_and_record_oblog_record(ctx, stateless, guard, &record, now_us).await?;
    } else {
        confirm_oblog_authority(ctx, stateless, guard).await?;
    }
    Ok(v1::DeleteResponse {
        deleted: false,
        version: None,
        previous: None,
        deduplicated: false,
        achieved_durability: v1::Durability::Archived as i32,
    })
}
