//! Change-Feed (`StrataFeed`) Connect/HTTP-JSON RPC handlers (`Subscribe`, `Checkpoint`,
//! `GetCheckpoints`) with full `Authorization` header forwarding.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_feed_server::StrataFeed;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::feed_service::StrataFeedService;

use super::HttpAuth;
use super::codec::{
    encode_hex, parse_ks_ref, request_with_auth, tuple_key_to_json, version_to_json,
};

pub(super) async fn handle_subscribe(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataFeedService::new(Arc::downgrade(ctx));
    let partition_id = body
        .get("partition_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.partition_id)
        .to_owned();
    let start_from = parse_subscribe_start(body, &partition_id)?;
    let max_batch_size = body
        .get("max_batch_size")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(100);
    let max_items = body
        .get("max_items")
        .and_then(Value::as_u64)
        .unwrap_or(u64::from(max_batch_size))
        .clamp(1, 1024);
    let wait_ms = body
        .get("wait_ms")
        .and_then(Value::as_u64)
        .unwrap_or(200)
        .clamp(10, 5_000);
    let req = v1::SubscribeRequest {
        keyspace: Some(parse_ks_ref(body)),
        consumer_group: body
            .get("consumer_group")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        partition_id,
        start_from: Some(start_from),
        max_batch_size,
    };
    let mut stream = svc
        .subscribe(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let items = collect_subscribe_items(&mut stream, max_items, wait_ms).await?;
    Ok(json!({ "items": items }))
}

async fn collect_subscribe_items<S>(
    stream: &mut S,
    max_items: u64,
    wait_ms: u64,
) -> Result<Vec<Value>, Status>
where
    S: futures::Stream<Item = Result<v1::SubscribeItem, Status>> + Unpin,
{
    let mut items = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
    for _ in 0..max_items {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() && !items.is_empty() {
            break;
        }
        let next =
            tokio::time::timeout(remaining.max(Duration::from_millis(1)), stream.next()).await;
        match next {
            Ok(Some(Ok(item))) => {
                let is_sealed = matches!(item.item, Some(v1::subscribe_item::Item::Sealed(_)));
                items.push(subscribe_item_to_json(item));
                if is_sealed {
                    break;
                }
            }
            Ok(Some(Err(status))) => return Err(status),
            Ok(None) | Err(_) => break,
        }
    }
    Ok(items)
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
