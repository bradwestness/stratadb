//! Change-Feed (`StrataFeed`) Connect/HTTP-JSON RPC handlers (`Subscribe`, `Checkpoint`,
//! `GetCheckpoints`) and multi-partition target resolution with `Moved` redirects.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use serde_json::{Value, json};
use strata_node::catalog::{RoutingTable, load_latest_routing};
use strata_node::security::AccessLevel;
use strata_proto::v1;
use strata_proto::v1::strata_feed_server::StrataFeed;
use strata_substrate::Env;
use tonic::Status;

use crate::grpc::admin_service::catalog_ops::routing_table_to_proto_partitions;
use crate::grpc::data_service::routing_guard::ensure_active_keyspace_for;
use crate::grpc::feed_service::StrataFeedService;
use crate::grpc::{ServerContext, moved_status, wait_for_shutdown};

use super::HttpAuth;
use super::codec::{
    encode_hex, parse_ks_ref, request_with_auth, tuple_key_to_json, version_to_json,
};
use super::rpc_feed_collect::collect_subscribe_items;

const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;

/// One resolved local or explicitly requested partition target for HTTP `Snapshot`/`Subscribe`/`SSE`.
pub(super) struct PartitionTarget {
    pub(super) partition_id: String,
    pub(super) max_key: Option<Bytes>,
}

/// Resolves target partitions for `(ks, explicit)`.
///
/// - When `explicit` is provided, targets that exact partition (downstream services validate ownership).
/// - When `explicit` is omitted, enforces read auth first, returns all locally mounted active
///   partitions sorted by `min_key`, and returns a structured `Moved` redirect whenever the
///   keyspace is unmounted or spans remote partitions in catalog routing.
pub(super) async fn resolve_partition_targets(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    ks: &v1::KeyspaceRef,
    explicit: Option<&str>,
) -> Result<Vec<PartitionTarget>, Status> {
    if let Some(pid) = explicit.filter(|s| !s.is_empty()) {
        return Ok(vec![PartitionTarget {
            partition_id: pid.to_owned(),
            max_key: None,
        }]);
    }
    ctx.authorize_http_header(
        auth.auth_header,
        auth.peer_cert,
        &ks.namespace,
        Some(&ks.keyspace),
        AccessLevel::Read,
    )
    .await?;

    let mounted = ctx
        .partitions
        .list_for_keyspace(&ks.namespace, &ks.keyspace)
        .await;
    let mut targets: Vec<PartitionTarget> = mounted
        .into_iter()
        .map(|p| PartitionTarget {
            partition_id: p.partition_id.clone(),
            max_key: Some(p.max_key.clone()),
        })
        .collect();
    if targets.is_empty() && ks.namespace == ctx.namespace && ks.keyspace == ctx.keyspace {
        targets.push(PartitionTarget {
            partition_id: ctx.partition_id.clone(),
            max_key: None,
        });
    }

    if targets.is_empty() {
        ensure_active_keyspace_for(ctx, &ks.namespace, &ks.keyspace).await?;
        return Err(moved_or_not_found(ctx, ks).await?);
    }

    if let Some(table) = load_catalog_routing_if_present(ctx, ks).await? {
        let local_ids: BTreeSet<&str> = targets.iter().map(|t| t.partition_id.as_str()).collect();
        let missing_active = table
            .partitions
            .iter()
            .any(|p| !p.sealed && !local_ids.contains(p.partition_id.as_str()));
        if missing_active {
            let routes = routing_table_to_proto_partitions(ctx, &table).unwrap_or_default();
            return Err(moved_status(
                table.version.get(),
                routes,
                format!(
                    "keyspace {}/{} spans remote partitions; specify partition_id per route",
                    ks.namespace, ks.keyspace
                ),
            ));
        }
    }

    Ok(targets)
}

async fn load_catalog_routing_if_present(
    ctx: &ServerContext,
    ks: &v1::KeyspaceRef,
) -> Result<Option<RoutingTable>, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            Err(Status::unavailable("server shutting down"))
        }
        res = load_latest_routing(
            ctx.env.primary_store(),
            DEFAULT_GENERATION,
            &ks.namespace,
            &ks.keyspace,
        ) => Ok(res.ok().map(|(table, _)| table)),
    }
}

async fn moved_or_not_found(ctx: &ServerContext, ks: &v1::KeyspaceRef) -> Result<Status, Status> {
    if let Some(table) = load_catalog_routing_if_present(ctx, ks).await? {
        let routes = routing_table_to_proto_partitions(ctx, &table).unwrap_or_default();
        return Ok(moved_status(
            table.version.get(),
            routes,
            format!(
                "keyspace {}/{} is not hosted on this node",
                ks.namespace, ks.keyspace
            ),
        ));
    }
    Ok(Status::not_found(format!(
        "keyspace {}/{} is not hosted on this node",
        ks.namespace, ks.keyspace
    )))
}

pub(super) fn explicit_subscribe_partition(body: &Value) -> Option<&str> {
    body.get("partition_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            body.get("cursor")
                .and_then(|c| c.get("partition_id"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
}

pub(super) async fn handle_subscribe(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataFeedService::new(Arc::downgrade(ctx));
    let ks = parse_ks_ref(body);
    let targets =
        resolve_partition_targets(ctx, auth, &ks, explicit_subscribe_partition(body)).await?;
    let max_items = body
        .get("max_items")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| {
            body.get("max_batch_size")
                .and_then(Value::as_u64)
                .unwrap_or(100)
        })
        .clamp(1, 1024);
    let max_batch_size = body
        .get("max_batch_size")
        .and_then(Value::as_u64)
        .unwrap_or(max_items)
        .clamp(1, 1024);
    let max_batch_size_u32 = u32::try_from(max_batch_size).unwrap_or(1024);
    let wait_ms = body
        .get("wait_ms")
        .and_then(Value::as_u64)
        .unwrap_or(200)
        .clamp(10, 5_000);
    let consumer_group = body
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    let mut streams = Vec::with_capacity(targets.len());
    for target in &targets {
        let start_from = parse_subscribe_start(body, &target.partition_id)?;
        let req = v1::SubscribeRequest {
            keyspace: Some(ks.clone()),
            consumer_group: consumer_group.clone(),
            partition_id: target.partition_id.clone(),
            start_from: Some(start_from),
            max_batch_size: max_batch_size_u32,
        };
        let stream = svc
            .subscribe_with_boundaries(request_with_auth(req, auth)?)
            .await?
            .into_inner();
        streams.push(stream);
    }

    let single_partition = streams.len() == 1;
    let mut merged = futures::stream::select_all(streams);
    let max_items_usize = usize::try_from(max_items).unwrap_or(1024);
    let collected =
        collect_subscribe_items(&mut merged, max_items_usize, wait_ms, single_partition).await?;
    let safe_cursors: Vec<Value> = collected
        .safe_cursors
        .into_iter()
        .map(|(partition_id, (epoch, position))| {
            json!({
                "partition_id": partition_id,
                "epoch": epoch,
                "position": position,
            })
        })
        .collect();
    Ok(json!({
        "items": collected.items,
        "safe_cursors": safe_cursors,
    }))
}

pub(super) fn parse_subscribe_start(
    body: &Value,
    default_partition: &str,
) -> Result<v1::subscribe_request::StartFrom, Status> {
    if body.get("from_beginning").and_then(Value::as_bool) == Some(true) {
        return Ok(v1::subscribe_request::StartFrom::FromBeginning(true));
    }
    if body.get("from_latest").and_then(Value::as_bool) == Some(true) {
        return Ok(v1::subscribe_request::StartFrom::FromLatest(true));
    }
    if body.get("from_checkpoint").and_then(Value::as_bool) == Some(true) {
        return Ok(v1::subscribe_request::StartFrom::FromCheckpoint(true));
    }
    if let Some(cur) = body.get("cursor").and_then(Value::as_object) {
        let pid = cur
            .get("partition_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_partition)
            .to_owned();
        let epoch = cur.get("epoch").and_then(Value::as_u64).unwrap_or(0);
        let position = cur.get("position").and_then(Value::as_u64).unwrap_or(0);
        return Ok(v1::subscribe_request::StartFrom::Cursor(v1::FeedCursor {
            partition_id: pid,
            epoch,
            position,
        }));
    }
    Err(Status::invalid_argument(
        "subscribe requires from_beginning, from_latest, from_checkpoint, or cursor",
    ))
}

pub(super) async fn handle_checkpoint(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataFeedService::new(Arc::downgrade(ctx));
    let cursors_arr = body
        .get("cursors")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("missing cursors array"))?;
    let mut cursors = Vec::with_capacity(cursors_arr.len());
    for raw in cursors_arr {
        cursors.push(v1::FeedCursor {
            partition_id: raw
                .get("partition_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
            epoch: raw.get("epoch").and_then(Value::as_u64).unwrap_or(0),
            position: raw.get("position").and_then(Value::as_u64).unwrap_or(0),
        });
    }
    let req = v1::CheckpointRequest {
        keyspace: Some(parse_ks_ref(body)),
        consumer_group: body
            .get("consumer_group")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        cursors,
    };
    let resp = svc
        .checkpoint(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({ "updated_count": resp.updated_count }))
}

pub(super) async fn handle_get_checkpoints(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataFeedService::new(Arc::downgrade(ctx));
    let req = v1::GetCheckpointsRequest {
        keyspace: Some(parse_ks_ref(body)),
        consumer_group: body
            .get("consumer_group")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
    };
    let resp = svc
        .get_checkpoints(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let cursors: Vec<Value> = resp
        .cursors
        .into_iter()
        .map(|c| {
            json!({
                "partition_id": c.partition_id,
                "epoch": c.epoch,
                "position": c.position,
            })
        })
        .collect();
    Ok(json!({ "cursors": cursors }))
}

pub(super) fn subscribe_item_to_json(item: v1::SubscribeItem) -> Value {
    match item.item {
        Some(v1::subscribe_item::Item::Change(ch)) => {
            let cursor = ch.cursor.map(|c| {
                json!({
                    "partition_id": c.partition_id,
                    "epoch": c.epoch,
                    "position": c.position,
                })
            });
            let (kind, payload) = match ch.kind {
                Some(v1::change_event::Kind::Upsert(u)) => (
                    "upsert",
                    json!({
                        "old_json": u.old_json.as_deref().and_then(|b| serde_json::from_slice::<Value>(b).ok()),
                        "new_json": serde_json::from_slice::<Value>(&u.new_json).unwrap_or(Value::Null),
                        "version": u.version.map(version_to_json),
                    }),
                ),
                Some(v1::change_event::Kind::Delete(d)) => (
                    "delete",
                    json!({
                        "old_json": serde_json::from_slice::<Value>(&d.old_json).unwrap_or(Value::Null),
                        "version": d.version.map(version_to_json),
                        "reason": d.reason,
                    }),
                ),
                None => ("unknown", Value::Null),
            };
            json!({
                "type": "change",
                "cursor": cursor,
                "key": ch.key.as_ref().map_or_else(Vec::new, tuple_key_to_json),
                "encoded_key": encode_hex(&ch.encoded_key),
                "committed_at_micros": ch.committed_at_micros,
                "kind": kind,
                "payload": payload,
            })
        }
        Some(v1::subscribe_item::Item::Sealed(s)) => json!({
            "type": "sealed",
            "partition_id": s.partition_id,
            "split_at_position": s.split_at_position,
            "child_partition_ids": s.child_partition_ids,
        }),
        Some(v1::subscribe_item::Item::Heartbeat(hb)) => json!({
            "type": "heartbeat",
            "cursor": {
                "partition_id": hb.partition_id,
                "epoch": hb.epoch,
                "position": hb.position,
            }
        }),
        None => json!({ "type": "empty" }),
    }
}
