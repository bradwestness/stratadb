//! Live `StrataData::DeleteRange` handler across primary `Full`, dynamic `Full`, and stateless
//! (`object` / `memory-object`) partitions (`I14`, `I5`, `I11`, `A5`).

use std::sync::Arc;

use bytes::Bytes;
use strata_node::catalog::decode_hex;
use strata_node::coord::{PartitionHead, PartitionState};
use strata_node::doc::{
    CommittedMutation, DEFAULT_DELETE_RANGE_MAX_DELETES, DeleteRangeRequest, DeleteReason,
    DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion,
};
use strata_proto::v1;
use strata_proto::validate::validate_tuple_key;
use strata_substrate::{Clock, Env};
use tonic::{Response, Status};

use crate::grpc::convert::{tuple_key_to_encoded_bytes, version_to_proto};
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, map_doc_error, map_proto_error};

use super::dynamic::durability::{confirm_dynamic_full_durability, lock_and_admit_dynamic_full};
use super::dynamic::moved_for_keyspace;
use super::mutation::{lock_mutation_store, run_mutation_op, run_store_op_or_cancel};
use super::oblog::local_index::stage_stateless_local_index_diffs;
use super::oblog::{
    commit_and_record_oblog_record, confirm_oblog_authority, lock_oblog_owner_or_cancel,
    map_oblog_error, warm_to_prev_snap,
};
use super::routing_guard::{build_moved_status, ensure_active_keyspace_for};

const MAX_DELETE_RANGE_LIMIT: usize = 4_096;
const OBLOG_CHUNK_MAX_OPS: usize = 64;

pub(super) async fn handle_delete_range(
    ctx: &Arc<ServerContext>,
    ns: &str,
    ks: &str,
    req: &v1::DeleteRangeRequest,
) -> Result<Response<v1::DeleteRangeResponse>, Status> {
    let (durability, domain_req) = parse_delete_range_request(req)?;
    ensure_active_keyspace_for(ctx, ns, ks).await?;

    if ctx.partitions.has_keyspace(ns, ks).await {
        return delete_range_dynamic(ctx, ns, ks, durability, &domain_req).await;
    }
    if ns != ctx.namespace || ks != ctx.keyspace {
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!("keyspace {ns}/{ks} is not hosted on this node"),
        )
        .await);
    }
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        return delete_range_primary_oblog(ctx, &stateless, ns, ks, &domain_req).await;
    }
    delete_range_primary_full(ctx, ns, ks, durability, &domain_req).await
}

fn parse_delete_range_request(
    req: &v1::DeleteRangeRequest,
) -> Result<(v1::Durability, DeleteRangeRequest), Status> {
    let durability = v1::Durability::try_from(req.durability)
        .map_err(|_| Status::invalid_argument("invalid durability enum"))?;
    let max_deletes = if req.max_deletes == 0 {
        DEFAULT_DELETE_RANGE_MAX_DELETES
    } else if (req.max_deletes as usize) > MAX_DELETE_RANGE_LIMIT {
        return Err(Status::invalid_argument(format!(
            "max_deletes {} exceeds maximum {MAX_DELETE_RANGE_LIMIT}",
            req.max_deletes
        )));
    } else {
        req.max_deletes as usize
    };
    let start_key = parse_delete_range_start_key(req)?;
    let end_key = match req.end_key.as_ref() {
        Some(tk) => {
            validate_tuple_key(Some(tk)).map_err(|e| map_proto_error(&e))?;
            tuple_key_to_encoded_bytes(Some(tk))?
        }
        None => Bytes::new(),
    };
    if !start_key.is_empty() && !end_key.is_empty() && start_key >= end_key {
        return Err(Status::invalid_argument(
            "start_key must be strictly less than end_key",
        ));
    }
    Ok((
        durability,
        DeleteRangeRequest {
            start_key,
            end_key,
            max_deletes,
        },
    ))
}

fn parse_delete_range_start_key(req: &v1::DeleteRangeRequest) -> Result<Bytes, Status> {
    match (req.start_key.as_ref(), req.start_key_encoded.as_ref()) {
        (Some(_), Some(_)) => Err(Status::invalid_argument(
            "start_key and start_key_encoded are mutually exclusive",
        )),
        (Some(tk), None) => {
            validate_tuple_key(Some(tk)).map_err(|e| map_proto_error(&e))?;
            tuple_key_to_encoded_bytes(Some(tk))
        }
        (None, Some(encoded)) => {
            if encoded.len() > strata_keys::MAX_ENCODED_KEY_BYTES {
                return Err(Status::invalid_argument(format!(
                    "start_key_encoded length {} exceeds maximum {}",
                    encoded.len(),
                    strata_keys::MAX_ENCODED_KEY_BYTES
                )));
            }
            Ok(encoded.clone())
        }
        (None, None) => Ok(Bytes::new()),
    }
}

fn head_range_bounds(head: &PartitionHead) -> Result<(Bytes, Bytes), ()> {
    if head.state == PartitionState::Split {
        return Err(());
    }
    let Some(range) = &head.range else {
        return Ok((Bytes::new(), Bytes::new()));
    };
    let min_key = decode_hex(&range.min_key_hex).map_err(|_| ())?;
    let max_key = decode_hex(&range.max_key_hex).map_err(|_| ())?;
    Ok((min_key, max_key))
}

fn range_covers_start(min_key: &[u8], max_key: &[u8], start_key: &[u8]) -> bool {
    start_key >= min_key && (max_key.is_empty() || start_key < max_key)
}

async fn delete_range_primary_full(
    ctx: &Arc<ServerContext>,
    ns: &str,
    ks: &str,
    durability: v1::Durability,
    req: &DeleteRangeRequest,
) -> Result<Response<v1::DeleteRangeResponse>, Status> {
    let local_schema = ctx.index_schemas.local_index_schema(ns, ks);
    let (mut store, mut archive) = lock_mutation_store(ctx, durability, false).await?;
    let (min_key, max_key) = match head_range_bounds(store.store.owner().head()) {
        Ok((min_k, max_k)) if range_covers_start(&min_k, &max_k, &req.start_key) => (min_k, max_k),
        _ => {
            let head = store.store.owner().head().clone();
            drop(store);
            return Err(build_moved_status(ctx, &head).await);
        }
    };
    let clamped = clamp_request_to_partition(req, &min_key, &max_key);
    let bound_recovery = archive.bounds_recovery(store.store.owner());
    let res = run_mutation_op(
        ctx,
        bound_recovery,
        store.store.delete_range_with_schema(
            ctx.env.as_ref(),
            &clamped,
            local_schema.as_deref(),
            |owner| archive.admit_write(owner),
        ),
    )
    .await?
    .map_err(|e| archive.map_write_error(&e))?;
    let last_ver = res.committed_versions.last().copied();
    archive.classify_commit(store.store.owner().head(), last_ver);
    drop(store);
    let achieved = archive.confirm(last_ver).await?;
    record_range_metric(ctx, &ctx.partition_id, res.deleted_count);
    let (has_more, next_start_key) =
        finalize_partition_cursor(res.has_more, res.next_start_key, &max_key, &req.end_key);
    Ok(Response::new(build_delete_range_proto(
        res.deleted_count,
        has_more,
        next_start_key,
        res.committed_versions,
        achieved,
    )))
}

async fn delete_range_primary_oblog(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    ns: &str,
    ks: &str,
    req: &DeleteRangeRequest,
) -> Result<Response<v1::DeleteRangeResponse>, Status> {
    let (min_key, max_key) = {
        let guard = lock_oblog_owner_or_cancel(ctx, stateless).await?;
        match head_range_bounds(guard.head()) {
            Ok((min_k, max_k)) if range_covers_start(&min_k, &max_k, &req.start_key) => {
                (min_k, max_k)
            }
            _ => {
                let head = guard.head().clone();
                drop(guard);
                return Err(build_moved_status(ctx, &head).await);
            }
        }
    };
    delete_range_oblog(ctx, stateless, ns, ks, req, &min_key, &max_key).await
}

async fn delete_range_dynamic(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    durability: v1::Durability,
    req: &DeleteRangeRequest,
) -> Result<Response<v1::DeleteRangeResponse>, Status> {
    let part = resolve_dynamic_range_partition(ctx, ns, ks, &req.start_key).await?;
    if let Some(stateless) = part.as_stateless() {
        return delete_range_oblog(ctx, stateless, ns, ks, req, &part.min_key, &part.max_key).await;
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let local_schema = ctx.index_schemas.local_index_schema(ns, ks);
    let clamped = clamp_request_to_partition(req, &part.min_key, &part.max_key);
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let (mut store, mut admission) =
        lock_and_admit_dynamic_full(ctx, &part, durability, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = run_store_op_or_cancel(
        &mut force_cancel,
        store.delete_range_with_schema(env.as_ref(), &clamped, local_schema.as_deref(), |owner| {
            super::dynamic::durability::DynamicArchiveAdmission::admit_chunk(ctx, &part, owner)
        }),
    )
    .await?
    .map_err(|e| map_doc_error(&e));
    admission.observe_post_write(ctx, &part, store.owner());
    drop(store);
    let res = res?;
    let last_ver = res.committed_versions.last().copied();
    let achieved = confirm_dynamic_full_durability(ctx, &part, admission, last_ver).await?;
    record_range_metric(ctx, &part.partition_id, res.deleted_count);

    let (has_more, next_start_key) = finalize_partition_cursor(
        res.has_more,
        res.next_start_key,
        &part.max_key,
        &req.end_key,
    );
    Ok(Response::new(build_delete_range_proto(
        res.deleted_count,
        has_more,
        next_start_key,
        res.committed_versions,
        achieved,
    )))
}

async fn delete_range_oblog(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    ns: &str,
    ks: &str,
    req: &DeleteRangeRequest,
    part_min_key: &Bytes,
    part_max_key: &Bytes,
) -> Result<Response<v1::DeleteRangeResponse>, Status> {
    let clamped = clamp_request_to_partition(req, part_min_key, part_max_key);
    let local_schema = ctx.index_schemas.local_index_schema(ns, ks);
    let mut guard = lock_oblog_owner_or_cancel(ctx, stateless).await?;
    let now_wall_us = ctx.env.clock().wall().0;
    let now_us = i64::try_from(now_wall_us).unwrap_or(i64::MAX);
    let merged = guard
        .scan_range_docs_merged(ctx.env.as_ref(), &clamped.start_key, &clamped.end_key)
        .await
        .map_err(|e| map_oblog_error(&e))?;
    let mut live: Vec<(Bytes, strata_node::oblog::WarmDocument)> = merged
        .into_iter()
        .filter(|(k, warm)| {
            !warm.expiry.is_expired(now_wall_us) && !strata_node::index::is_local_index_key(k)
        })
        .take(clamped.max_deletes.saturating_add(1))
        .collect();
    if live.is_empty() {
        confirm_oblog_authority(ctx, stateless, &mut guard).await?;
        drop(guard);
        let (has_more, next_start_key) =
            finalize_partition_cursor(false, None, part_max_key, &req.end_key);
        return Ok(Response::new(build_delete_range_proto(
            0,
            has_more,
            next_start_key,
            Vec::new(),
            v1::Durability::Archived as i32,
        )));
    }
    let more_in_part = live.len() > clamped.max_deletes;
    let local_next = if more_in_part {
        let (next_k, _) = live.remove(clamped.max_deletes);
        live.truncate(clamped.max_deletes);
        Some(next_k)
    } else {
        None
    };

    let (deleted_count, committed_versions) = commit_oblog_delete_chunks(
        ctx,
        stateless,
        &mut guard,
        live,
        local_schema.as_deref(),
        now_wall_us,
        now_us,
    )
    .await?;
    let pid = guard.head().partition_id.clone();
    drop(guard);
    record_range_metric(ctx, &pid, deleted_count);

    let (has_more, next_start_key) =
        finalize_partition_cursor(more_in_part, local_next, part_max_key, &req.end_key);
    Ok(Response::new(build_delete_range_proto(
        deleted_count,
        has_more,
        next_start_key,
        committed_versions,
        v1::Durability::Archived as i32,
    )))
}

async fn commit_oblog_delete_chunks(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    guard: &mut strata_node::oblog::OblogOwner,
    live: Vec<(Bytes, strata_node::oblog::WarmDocument)>,
    local_schema: Option<&strata_node::catalog::KeyspaceSchema>,
    now_wall_us: u64,
    now_us: i64,
) -> Result<(usize, Vec<DocumentVersion>), Status> {
    let mut deleted_count = 0usize;
    let mut committed_versions = Vec::new();
    let mut chunk_muts = Vec::new();
    let mut chunk_users = 0usize;

    for (key, warm) in live {
        let mut group = vec![CommittedMutation::Delete {
            key: key.clone(),
            previous: warm_to_prev_snap(&warm),
            reason: DeleteReason::Write,
        }];
        if let Some(schema) = local_schema {
            let diffs = stage_stateless_local_index_diffs(
                ctx,
                guard,
                schema,
                &key,
                Some(warm.json.as_ref()),
                None,
                DocumentExpiry::default(),
                now_wall_us,
            )
            .await?;
            group.extend(diffs);
        }
        if !chunk_muts.is_empty() && chunk_muts.len() + group.len() > OBLOG_CHUNK_MAX_OPS {
            let ver = flush_oblog_delete_chunk(ctx, stateless, guard, chunk_muts, now_us).await?;
            committed_versions.push(ver);
            deleted_count += chunk_users;
            chunk_muts = Vec::new();
            chunk_users = 0;
        }
        chunk_muts.extend(group);
        chunk_users += 1;
    }
    if !chunk_muts.is_empty() {
        let ver = flush_oblog_delete_chunk(ctx, stateless, guard, chunk_muts, now_us).await?;
        committed_versions.push(ver);
        deleted_count += chunk_users;
    }
    Ok((deleted_count, committed_versions))
}

async fn flush_oblog_delete_chunk(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    guard: &mut strata_node::oblog::OblogOwner,
    mutations: Vec<CommittedMutation>,
    now_us: i64,
) -> Result<DocumentVersion, Status> {
    let kind = if mutations.len() == 1 {
        DocRecordKind::Delete
    } else {
        DocRecordKind::Batch
    };
    let record = DocLogRecord {
        kind,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations,
    };
    commit_and_record_oblog_record(ctx, stateless, guard, &record, now_us).await
}

async fn resolve_dynamic_range_partition(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    start_key: &Bytes,
) -> Result<Arc<MountedPartition>, Status> {
    if let Some(part) = ctx.partitions.find_for_key(ns, ks, start_key).await {
        return Ok(part);
    }
    Err(moved_for_keyspace(
        ctx,
        ns,
        ks,
        format!("no active local partition for {ns}/{ks} covers DeleteRange start_key"),
    )
    .await)
}

fn clamp_request_to_partition(
    req: &DeleteRangeRequest,
    min_key: &Bytes,
    max_key: &Bytes,
) -> DeleteRangeRequest {
    let start_key = if req.start_key.as_ref() < min_key.as_ref() {
        min_key.clone()
    } else {
        req.start_key.clone()
    };
    let end_key = if max_key.is_empty() {
        req.end_key.clone()
    } else if req.end_key.is_empty() || req.end_key.as_ref() > max_key.as_ref() {
        max_key.clone()
    } else {
        req.end_key.clone()
    };
    DeleteRangeRequest {
        start_key,
        end_key,
        max_deletes: req.max_deletes,
    }
}

fn finalize_partition_cursor(
    local_has_more: bool,
    local_next: Option<Bytes>,
    part_max_key: &Bytes,
    req_end_key: &Bytes,
) -> (bool, Bytes) {
    if local_has_more {
        return (true, local_next.unwrap_or_default());
    }
    let continues_next_partition = !part_max_key.is_empty()
        && (req_end_key.is_empty() || part_max_key.as_ref() < req_end_key.as_ref());
    if continues_next_partition {
        (true, part_max_key.clone())
    } else {
        (false, Bytes::new())
    }
}

fn build_delete_range_proto(
    deleted_count: usize,
    has_more: bool,
    next_start_key: Bytes,
    committed_versions: Vec<DocumentVersion>,
    achieved_durability: i32,
) -> v1::DeleteRangeResponse {
    let next_start_key_tuple = if has_more && !next_start_key.is_empty() {
        crate::grpc::convert::encoded_bytes_to_tuple_key(&next_start_key).ok()
    } else {
        None
    };
    v1::DeleteRangeResponse {
        deleted_count: deleted_count as u64,
        has_more,
        next_start_key,
        committed_versions: committed_versions
            .into_iter()
            .map(version_to_proto)
            .collect(),
        achieved_durability,
        next_start_key_tuple,
    }
}

fn record_range_metric(ctx: &ServerContext, partition_id: &str, count: usize) {
    if count > 0 {
        let mono_ms = ctx.env.clock().now().0 / 1_000_000;
        ctx.metrics
            .partition_writes
            .record_write(partition_id, count as u64, mono_ms);
    }
}
