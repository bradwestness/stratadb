//! Multi-partition & split-child `StrataData` execution against [`PartitionRegistry`].

use std::sync::Arc;

use bytes::Bytes;
use strata_node::catalog::load_latest_routing;
use strata_node::coord::PartitionState;
use strata_node::doc::{
    BatchMutation, BatchRequest, DeleteRequest, PartitionDocumentStore, PatchRequest, PutRequest,
};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::{MutexGuard, mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use crate::grpc::admin_service::catalog_ops::routing_table_to_proto_partitions;
use crate::grpc::convert::{
    batch_result_to_proto, delete_result_to_proto, patch_result_to_proto, put_result_to_proto,
    stored_doc_to_proto, tuple_key_to_encoded_bytes,
};
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, map_doc_error, moved_status, wait_for_shutdown};

use super::get_many::GetManyStream;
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
        if consistency == v1::ReadConsistency::Eventual as i32
            && let Some(wf) = ctx.warm_followers.find_for_key(ns, ks, &key).await
        {
            return super::warm_follower_read::warm_get_from_mounted(ctx, &wf, key).await;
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
    let mut store = lock_dynamic_store_or_shutdown(ctx, &part, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::put_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))?
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.put(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))?
    };
    drop(store);
    let mono_ms = ctx.env.clock().now().0 / 1_000_000;
    ctx.metrics
        .partition_writes
        .record_write(&part.partition_id, 1, mono_ms);
    Ok(Response::new(put_result_to_proto(res, return_previous)?))
}

pub(super) async fn dynamic_patch(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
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
    let mut store = lock_dynamic_store_or_shutdown(ctx, &part, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::patch_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))?
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.patch(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))?
    };
    drop(store);
    let mono_ms = ctx.env.clock().now().0 / 1_000_000;
    ctx.metrics
        .partition_writes
        .record_write(&part.partition_id, 1, mono_ms);
    Ok(Response::new(patch_result_to_proto(res)?))
}

pub(super) async fn dynamic_delete(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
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
    let mut store = lock_dynamic_store_or_shutdown(ctx, &part, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::delete_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))?
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.delete(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))?
    };
    drop(store);
    let mono_ms = ctx.env.clock().now().0 / 1_000_000;
    ctx.metrics
        .partition_writes
        .record_write(&part.partition_id, 1, mono_ms);
    Ok(Response::new(delete_result_to_proto(res)?))
}

pub(super) async fn dynamic_batch(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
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
    let mut store = lock_dynamic_store_or_shutdown(ctx, &part, &mut shutdown_rx).await?;
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = if let Some(schema) = ctx.index_schemas.local_index_schema(ns, ks) {
        run_store_op_or_cancel(
            &mut force_cancel,
            strata_node::index::batch_with_local_indexes(&mut store, env.as_ref(), &schema, req),
        )
        .await?
        .map_err(|e| map_index_error(&e))?
    } else {
        run_store_op_or_cancel(&mut force_cancel, store.batch(env.as_ref(), req))
            .await?
            .map_err(|e| map_doc_error(&e))?
    };
    drop(store);
    let mono_ms = ctx.env.clock().now().0 / 1_000_000;
    let ops = u64::try_from(res.results.len().max(1)).unwrap_or(1);
    ctx.metrics
        .partition_writes
        .record_write(&part.partition_id, ops, mono_ms);
    Ok(Response::new(batch_result_to_proto(
        res,
        return_previous_flags,
    )?))
}

pub(super) async fn dynamic_get_many(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    req: v1::GetManyRequest,
) -> Result<Response<GetManyStream>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let mut encoded_keys = Vec::with_capacity(req.keys.len());
    for key in &req.keys {
        encoded_keys.push(tuple_key_to_encoded_bytes(Some(key))?);
    }
    let eventual = req.consistency == v1::ReadConsistency::Eventual as i32;
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let mut items = Vec::with_capacity(encoded_keys.len());
    let mut filter_errors = 0_u64;
    for (idx, key_bytes) in encoded_keys.into_iter().enumerate() {
        let (maybe_item, errs) = fetch_dynamic_get_many_item(
            ctx,
            ns,
            ks,
            idx,
            key_bytes,
            req.filter_cel.clone(),
            eventual,
            &mut shutdown_rx,
        )
        .await?;
        filter_errors = filter_errors.saturating_add(errs);
        if let Some(item) = maybe_item {
            items.push(item);
        }
    }
    Ok(build_dynamic_get_many_response(items, filter_errors))
}

#[allow(clippy::too_many_arguments)]
async fn fetch_dynamic_get_many_item(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    idx: usize,
    key_bytes: Bytes,
    filter_cel: Option<String>,
    eventual: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(Option<v1::GetManyItem>, u64), Status> {
    let Some(part) = ctx.partitions.find_for_key(ns, ks, &key_bytes).await else {
        if eventual && let Some(wf) = ctx.warm_followers.find_for_key(ns, ks, &key_bytes).await {
            return super::warm_follower_read::warm_get_many_item(
                ctx,
                &wf,
                idx,
                key_bytes,
                filter_cel.as_deref(),
            )
            .await;
        }
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!("no active local partition for {ns}/{ks} covers requested key"),
        )
        .await);
    };
    let domain_req = strata_node::doc::GetManyRequest {
        keys: vec![key_bytes],
        filter_cel,
    };
    let (res, epoch) = if let Some(stateless) = part.as_stateless() {
        let consistency = if eventual {
            v1::ReadConsistency::Eventual as i32
        } else {
            v1::ReadConsistency::Linearizable as i32
        };
        super::oblog::queries::oblog_get_many(ctx, stateless, &domain_req, consistency).await?
    } else {
        let Some((env, _, _)) = part.as_full() else {
            return Err(Status::internal("unexpected dynamic partition backend"));
        };
        let mut store = lock_dynamic_store_or_shutdown(ctx, &part, shutdown_rx).await?;
        let epoch = store.owner().head().epoch;
        let res = if eventual {
            run_store_op_or_cancel(
                shutdown_rx,
                store.get_many_eventual(env.as_ref(), &domain_req),
            )
            .await?
        } else {
            run_store_op_or_cancel(
                shutdown_rx,
                store.get_many_linearizable(env.as_ref(), &domain_req),
            )
            .await?
        }
        .map_err(|e| map_doc_error(&e))?;
        drop(store);
        (res, epoch)
    };
    let read_pos = Some(crate::grpc::convert::version_to_proto(
        strata_node::doc::DocumentVersion {
            epoch,
            position: res.read_position,
        },
    ));
    let item = match res.entries.into_iter().next() {
        Some(entry) => Some(v1::GetManyItem {
            request_index: u32::try_from(idx).unwrap_or(u32::MAX),
            document: entry.document.map(stored_doc_to_proto).transpose()?,
            read_position: read_pos,
            filter_error: entry.filter_error,
        }),
        None => None,
    };
    Ok((item, res.filter_errors))
}

fn build_dynamic_get_many_response(
    items: Vec<v1::GetManyItem>,
    filter_errors: u64,
) -> Response<GetManyStream> {
    let (tx, rx) = mpsc::channel(items.len().clamp(1, 128));
    tokio::spawn(async move {
        for item in items {
            if tx.send(Ok(item)).await.is_err() {
                break;
            }
        }
    });
    let mut resp: Response<GetManyStream> = Response::new(Box::pin(ReceiverStream::new(rx)));
    if filter_errors > 0
        && let Ok(val) = tonic::metadata::MetadataValue::try_from(filter_errors.to_string())
    {
        resp.metadata_mut().insert("strata-filter-errors", val);
    }
    resp
}
