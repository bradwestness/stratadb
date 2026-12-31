//! Multi-partition & split-child `StrataData` execution against [`PartitionRegistry`].

pub(super) mod durability;

use std::sync::Arc;

use bytes::Bytes;
use strata_node::catalog::load_latest_routing;
use strata_node::coord::PartitionState;
use strata_node::doc::{
    BatchMutation, BatchRequest, DeleteRequest, PartitionDocumentStore, PatchRequest, PutRequest,
};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::{MutexGuard, watch};
use tonic::{Response, Status};

use crate::grpc::admin_service::catalog_ops::routing_table_to_proto_partitions;
use crate::grpc::convert::{
    batch_result_to_proto, delete_result_to_proto, patch_result_to_proto, put_result_to_proto,
    stored_doc_to_proto,
};
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, map_doc_error, moved_status, wait_for_shutdown};

use self::durability::{confirm_dynamic_full_durability, lock_and_admit_dynamic_full};

use super::index_scan::map_index_error;
use super::routing_guard::{build_moved_status_for, ensure_active_keyspace_for};
use super::run_store_op_or_cancel;

pub(super) async fn moved_for_keyspace(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    msg: String,
) -> Status {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => None,
        res = load_latest_routing(ctx.env.primary_store(), ctx.generation(), ns, ks) => {
            res.ok().map(|(t, _)| t)
        }
    };
    let (ver, routes) = match loaded {
        Some(table) => (
            table.version.get(),
            routing_table_to_proto_partitions(ctx, &table).unwrap_or_default(),
        ),
        None => (1, Vec::new()),
    };
    moved_status(ver, routes, msg)
}

pub(super) async fn lock_dynamic_store_or_shutdown<'a>(
    ctx: &ServerContext,
    part: &'a MountedPartition,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<MutexGuard<'a, PartitionDocumentStore>, Status> {
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let Some((_, _, store_arc)) = part.as_full() else {
        return Err(Status::internal(format!(
            "partition {} is stateless, expected Full store",
            part.partition_id
        )));
    };
    let guard = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        guard = store_arc.lock() => guard,
    };
    if ctx.is_shutting_down() {
        return Err(Status::unavailable("server shutting down"));
    }
    let owner = guard.owner();
    if owner.head().state == PartitionState::Split || owner.is_stepped_down() {
        let head = owner.head().clone();
        drop(guard);
        return Err(build_moved_status_for(ctx, &part.namespace, &part.keyspace, &head).await);
    }
    Ok(guard)
}

async fn resolve_partition_for_keys(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    keys: &[&[u8]],
) -> Result<Arc<MountedPartition>, Status> {
    let Some(first) = keys.first() else {
        return Err(Status::invalid_argument(
            "request requires at least one key",
        ));
    };
    let Some(part) = ctx.partitions.find_for_key(ns, ks, first).await else {
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!("no active local partition for {ns}/{ks} covers requested key"),
        )
        .await);
    };
    if keys.iter().any(|k| !part.covers_key(k)) {
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!("batch keys span outside partition {}", part.partition_id),
        )
        .await);
    }
    Ok(part)
}

fn batch_op_key(op: &BatchMutation) -> &[u8] {
    match op {
        BatchMutation::Put(p) => &p.key,
        BatchMutation::Patch(p) => &p.key,
        BatchMutation::Delete(d) => &d.key,
    }
}

pub(super) async fn dynamic_get(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    key: Bytes,
    consistency: i32,
) -> Result<Response<v1::GetResponse>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let Some(part) = ctx.partitions.find_for_key(ns, ks, &key).await else {
        if consistency == v1::ReadConsistency::Eventual as i32 {
            if let Some(passive) = ctx.partitions.find_passive_for_key(ns, ks, &key).await {
                return passive_replica_eventual_get(ctx, &passive, &key).await;
            }
            if let Some(wf) = ctx.warm_followers.find_for_key(ns, ks, &key).await {
                return super::warm_follower_read::warm_get_from_mounted(ctx, &wf, key).await;
            }
        }
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!("no active local partition for {ns}/{ks} covers requested key"),
        )
        .await);
    };
    if let Some(stateless) = part.as_stateless() {
        return Ok(Response::new(
            super::oblog::oblog_get(ctx, stateless, key, consistency).await?,
        ));
    }
    dynamic_full_get(ctx, &part, key, consistency).await
}

async fn passive_replica_eventual_get(
    ctx: &ServerContext,
    passive: &crate::grpc::partitions::PassiveFullReplica,
    key: &[u8],
) -> Result<Response<v1::GetResponse>, Status> {
    let log = passive
        .env
        .log_device()
        .ok_or_else(|| Status::unavailable("passive replica log unavailable"))?;
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let now_us = ctx.env.clock().wall().0;
    let read = run_store_op_or_cancel(&mut shutdown_rx, passive.view.capture_at(log, key, now_us))
        .await?
        .map_err(|e| map_doc_error(&e))?
        .ok_or_else(|| Status::unavailable("replica has not applied a committed prefix"))?;
    let read_position = read.position().0;
    let doc = run_store_op_or_cancel(&mut shutdown_rx, read.resolve())
        .await?
        .map_err(|e| map_doc_error(&e))?;
    let proto_doc = doc.map(stored_doc_to_proto).transpose()?;
    Ok(Response::new(v1::GetResponse {
        document: proto_doc,
        read_position,
    }))
}

async fn dynamic_full_get(
    ctx: &ServerContext,
    part: &MountedPartition,
    key: Bytes,
    consistency: i32,
) -> Result<Response<v1::GetResponse>, Status> {
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let mut store = lock_dynamic_store_or_shutdown(ctx, part, &mut shutdown_rx).await?;
    let read = if consistency == v1::ReadConsistency::Eventual as i32 {
        run_store_op_or_cancel(&mut shutdown_rx, store.sync_applied_log())
            .await?
            .map_err(|e| map_doc_error(&e))?;
        let now_us = store.effective_expiry_now_us(env.as_ref());
        store
            .capture_eventual_at(&key, now_us)
            .map_err(|e| map_doc_error(&e))?
    } else {
        run_store_op_or_cancel(&mut shutdown_rx, store.capture_get(env.as_ref(), &key))
            .await?
            .map_err(|e| map_doc_error(&e))?
    };
    drop(store);
    let read_position = read.position().0;
    let doc = run_store_op_or_cancel(&mut shutdown_rx, read.resolve())
        .await?
        .map_err(|e| map_doc_error(&e))?;
    let proto_doc = doc.map(stored_doc_to_proto).transpose()?;
    Ok(Response::new(v1::GetResponse {
        document: proto_doc,
        read_position,
    }))
}

pub(super) async fn dynamic_put(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    durability: v1::Durability,
    req: PutRequest,
    return_previous: bool,
) -> Result<Response<v1::PutResponse>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let part = resolve_partition_for_keys(ctx, ns, ks, &[req.key.as_ref()]).await?;
    if let Some(stateless) = part.as_stateless() {
        return Ok(Response::new(
            super::oblog::oblog_put(ctx, stateless, ns, ks, req, return_previous).await?,
        ));
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let (mut store, mut admission) =
        lock_and_admit_dynamic_full(ctx, &part, durability, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::put_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.put(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))
    };
    admission.observe_post_write(ctx, &part, store.owner());
    drop(store);
    let res = res?;
    let achieved =
        confirm_dynamic_full_durability(ctx, &part, admission, Some(res.version)).await?;
    record_dynamic_write_metric(ctx, &part.partition_id, 1);
    let mut proto = put_result_to_proto(res, return_previous)?;
    proto.achieved_durability = achieved;
    Ok(Response::new(proto))
}

pub(super) async fn dynamic_patch(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    durability: v1::Durability,
    req: PatchRequest,
) -> Result<Response<v1::PatchResponse>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let part = resolve_partition_for_keys(ctx, ns, ks, &[req.key.as_ref()]).await?;
    if let Some(stateless) = part.as_stateless() {
        return Ok(Response::new(
            super::oblog::oblog_patch(ctx, stateless, ns, ks, req).await?,
        ));
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let (mut store, mut admission) =
        lock_and_admit_dynamic_full(ctx, &part, durability, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::patch_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.patch(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))
    };
    admission.observe_post_write(ctx, &part, store.owner());
    drop(store);
    let res = res?;
    let achieved =
        confirm_dynamic_full_durability(ctx, &part, admission, Some(res.version)).await?;
    record_dynamic_write_metric(ctx, &part.partition_id, 1);
    let mut proto = patch_result_to_proto(res)?;
    proto.achieved_durability = achieved;
    Ok(Response::new(proto))
}

pub(super) async fn dynamic_delete(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    durability: v1::Durability,
    req: DeleteRequest,
) -> Result<Response<v1::DeleteResponse>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let part = resolve_partition_for_keys(ctx, ns, ks, &[req.key.as_ref()]).await?;
    if let Some(stateless) = part.as_stateless() {
        return Ok(Response::new(
            super::oblog::oblog_delete(ctx, stateless, ns, ks, req).await?,
        ));
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let (mut store, mut admission) =
        lock_and_admit_dynamic_full(ctx, &part, durability, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::delete_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.delete(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))
    };
    admission.observe_post_write(ctx, &part, store.owner());
    drop(store);
    let res = res?;
    let achieved = confirm_dynamic_full_durability(ctx, &part, admission, res.version).await?;
    record_dynamic_write_metric(ctx, &part.partition_id, 1);
    let mut proto = delete_result_to_proto(res)?;
    proto.achieved_durability = achieved;
    Ok(Response::new(proto))
}

pub(super) async fn dynamic_batch(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    durability: v1::Durability,
    req: BatchRequest,
    return_previous_flags: &[bool],
) -> Result<Response<v1::BatchResponse>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let keys: Vec<&[u8]> = req.ops.iter().map(batch_op_key).collect();
    let part = resolve_partition_for_keys(ctx, ns, ks, &keys).await?;
    if let Some(stateless) = part.as_stateless() {
        return Ok(Response::new(
            super::oblog::oblog_batch(ctx, stateless, ns, ks, req, return_previous_flags).await?,
        ));
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let (mut store, mut admission) =
        lock_and_admit_dynamic_full(ctx, &part, durability, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::batch_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.batch(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))
    };
    admission.observe_post_write(ctx, &part, store.owner());
    drop(store);
    let res = res?;
    let achieved =
        confirm_dynamic_full_durability(ctx, &part, admission, Some(res.version)).await?;
    let ops = u64::try_from(res.results.len().max(1)).unwrap_or(1);
    record_dynamic_write_metric(ctx, &part.partition_id, ops);
    let mut proto = batch_result_to_proto(res, return_previous_flags)?;
    proto.achieved_durability = achieved;
    Ok(Response::new(proto))
}

fn record_dynamic_write_metric(ctx: &ServerContext, partition_id: &str, ops: u64) {
    let mono_ms = ctx.env.clock().now().0 / 1_000_000;
    ctx.metrics
        .partition_writes
        .record_write(partition_id, ops, mono_ms);
}
