//! HTTP/JSON and SSE gateway handlers for `StrataData::History`, `StrataData::Aggregate`,
//! and `StrataFeed::Watch`.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures::StreamExt;
use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::strata_feed_server::StrataFeed;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::data_service::StrataDataService;
use crate::grpc::feed_service::StrataFeedService;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::codec::{
    encode_hex, parse_consistency, parse_ks_ref, parse_pattern, parse_tuple_key, request_with_auth,
    status_to_http, tuple_key_to_json, version_to_json,
};
use super::rpc_feed::{explicit_subscribe_partition, resolve_partition_targets};
use super::sse::{heartbeat_payload, sse_headers};
use super::wire::{run_timed_write, write_http_response};
use super::{HttpAuth, HttpResponse};

const WATCH_SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);

pub(super) async fn handle_history(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::HistoryRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        as_of_micros: body.get("as_of_micros").and_then(Value::as_i64),
        since_micros: body.get("since_micros").and_then(Value::as_i64),
        limit: body
            .get("limit")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(100),
        reverse: body
            .get("reverse")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc
        .history(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let entries: Vec<Value> = resp
        .entries
        .into_iter()
        .map(|entry| {
            json!({
                "version": entry.version.map(version_to_json),
                "committed_at_micros": entry.committed_at_micros,
                "deleted": entry.deleted,
                "json": entry.json.as_deref().and_then(|b| serde_json::from_slice::<Value>(b).ok()),
                "expires_at_micros": entry.expires_at_micros,
                "delete_reason": entry.delete_reason,
            })
        })
        .collect();
    Ok(json!({
        "entries": entries,
        "read_position": resp.read_position,
    }))
}

pub(super) async fn handle_aggregate(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let group_by: Vec<String> = body
        .get("group_by")
        .and_then(Value::as_array)
        .map_or_default(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        });
    let metrics_arr = body
        .get("metrics")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("aggregate requires metrics array"))?;
    let mut metrics = Vec::with_capacity(metrics_arr.len());
    for raw in metrics_arr {
        metrics.push(parse_aggregate_spec(raw)?);
    }
    let req = v1::AggregateRequest {
        keyspace: Some(parse_ks_ref(body)),
        pattern: Some(parse_pattern(body.get("pattern"))?),
        filter_cel: body
            .get("filter_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        group_by,
        metrics,
        consistency: parse_consistency(body.get("consistency"))?,
        include_metrics: body
            .get("include_metrics")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        partition_id: body
            .get("partition_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
    };
    let resp = svc
        .aggregate(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let buckets: Vec<Value> = resp
        .buckets
        .into_iter()
        .map(|b| {
            let mut vals = serde_json::Map::with_capacity(b.values.len());
            let mut counts = serde_json::Map::with_capacity(b.values.len());
            for (k, v) in b.values {
                let jv = match v.value {
                    Some(v1::aggregate_value::Value::IntValue(i)) => json!(i),
                    Some(v1::aggregate_value::Value::FloatValue(f)) => json!(f),
                    Some(v1::aggregate_value::Value::IsNull(_)) | None => Value::Null,
                };
                counts.insert(k.clone(), json!(v.sample_count));
                vals.insert(k, jv);
            }
            json!({
                "group_values": b.group_values,
                "values": Value::Object(vals),
                "sample_counts": Value::Object(counts),
                "matched_docs": b.matched_docs,
            })
        })
        .collect();
    Ok(json!({
        "buckets": buckets,
        "total_matched_docs": resp.total_matched_docs,
        "filter_errors": resp.filter_errors,
        "metrics": resp.metrics.map(|m| json!({
            "keys_examined": m.keys_examined,
            "docs_returned": m.docs_returned,
            "seeks": m.seeks,
            "sst_blocks_read": m.sst_blocks_read,
            "cache_hits": m.cache_hits,
            "execution_micros": m.execution_micros,
            "used_index": m.used_index,
            "index_name": m.index_name,
        })),
    }))
}

pub(super) async fn handle_watch_batch(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataFeedService::new(Arc::downgrade(ctx));
    let reqs = build_watch_requests(ctx, auth, body).await?;
    let max_items = body
        .get("max_items")
        .and_then(Value::as_u64)
        .unwrap_or(100)
        .clamp(1, 1024);
    let wait_ms = body
        .get("wait_ms")
        .and_then(Value::as_u64)
        .unwrap_or(200)
        .clamp(10, 5_000);
    let max_items_usize = usize::try_from(max_items).unwrap_or(1024);

    let mut streams = Vec::with_capacity(reqs.len());
    for req in reqs {
        let stream = svc
            .watch_with_boundaries(request_with_auth(req, auth)?)
            .await?
            .into_inner();
        streams.push(stream);
    }
    let mut merged = futures::stream::select_all(streams);
    let mut items = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
    loop {
        if items.len() >= max_items_usize {
            break;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let next = tokio::time::timeout(deadline - now, merged.next()).await;
        match next {
            Ok(Some(Ok(item))) => {
                let is_heartbeat = matches!(item.item, Some(v1::watch_item::Item::Heartbeat(_)));
                items.push(watch_item_to_json(item));
                if is_heartbeat && !items.is_empty() {
                    break;
                }
            }
            Ok(Some(Err(status))) => return Err(status),
            Ok(None) | Err(_) => break,
        }
    }
    Ok(json!({ "items": items }))
}

pub(super) async fn serve_watch_sse<S: AsyncWrite + Unpin>(
    stream: &mut S,
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    req_origin: Option<&str>,
    body_bytes: &[u8],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let body: Value = match serde_json::from_slice(body_bytes) {
        Ok(v) => v,
        Err(err) => {
            let resp = HttpResponse::json(
                400,
                "Bad Request",
                &json!({ "code": "InvalidArgument", "message": err.to_string() }),
            );
            return write_http_response(
                stream,
                &resp,
                &ctx.cors_allowed_origins,
                req_origin,
                shutdown_rx,
            )
            .await;
        }
    };
    let max_events = body
        .get("max_items")
        .and_then(Value::as_u64)
        .filter(|&n| n > 0);
    let mut merged = match open_watch_streams(ctx, auth, &body).await {
        Ok(s) => s,
        Err(status) => {
            return write_http_response(
                stream,
                &status_to_http(&status),
                &ctx.cors_allowed_origins,
                req_origin,
                shutdown_rx,
            )
            .await;
        }
    };
    let header = sse_headers(&ctx.cors_allowed_origins, req_origin);
    let init_frame = format!("event: heartbeat\ndata: {}\n\n", heartbeat_payload(ctx));
    run_timed_write(shutdown_rx, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(init_frame.as_bytes()).await?;
        stream.flush().await
    })
    .await?;

    let mut emitted = 0_u64;
    loop {
        if *shutdown_rx.borrow() || max_events.is_some_and(|cap| emitted >= cap) {
            break;
        }
        let next = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => break,
            () = tokio::time::sleep(WATCH_SSE_HEARTBEAT_INTERVAL) => {
                let hb = format!("event: heartbeat\ndata: {}\n\n", heartbeat_payload(ctx));
                run_timed_write(shutdown_rx, async {
                    stream.write_all(hb.as_bytes()).await?;
                    stream.flush().await
                }).await?;
                continue;
            }
            item = merged.next() => item,
        };
        let Some(item_res) = next else {
            break;
        };
        if !write_watch_sse_item(stream, item_res, &mut emitted, shutdown_rx).await {
            break;
        }
    }
    Ok(())
}

async fn open_watch_streams(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<futures::stream::SelectAll<crate::grpc::watch_service::WatchStream>, Status> {
    let reqs = build_watch_requests(ctx, auth, body).await?;
    let svc = StrataFeedService::new(Arc::downgrade(ctx));
    let mut watch_streams = Vec::with_capacity(reqs.len());
    for req in reqs {
        let resp = svc.watch(request_with_auth(req, auth)?).await?;
        watch_streams.push(resp.into_inner());
    }
    Ok(futures::stream::select_all(watch_streams))
}

async fn write_watch_sse_item<S: AsyncWrite + Unpin>(
    stream: &mut S,
    item_res: std::result::Result<v1::WatchItem, Status>,
    emitted: &mut u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    match item_res {
        Ok(item) => {
            let event_name = match &item.item {
                Some(v1::watch_item::Item::Event(_)) => "watch",
                Some(v1::watch_item::Item::Sealed(_)) => "sealed",
                Some(v1::watch_item::Item::Heartbeat(_)) => "heartbeat",
                Some(v1::watch_item::Item::InitialSyncComplete(_)) => "initial_sync_complete",
                None => "message",
            };
            let payload = watch_item_to_json(item);
            let frame = format!("event: {event_name}\ndata: {payload}\n\n");
            let wrote = run_timed_write(shutdown_rx, async {
                stream.write_all(frame.as_bytes()).await?;
                stream.flush().await
            })
            .await
            .is_ok();
            if event_name != "heartbeat" {
                *emitted = emitted.saturating_add(1);
            }
            wrote
        }
        Err(status) => {
            let err_json = json!({
                "code": format!("{:?}", status.code()),
                "message": status.message(),
            });
            let frame = format!("event: error\ndata: {err_json}\n\n");
            let _ = run_timed_write(shutdown_rx, async {
                stream.write_all(frame.as_bytes()).await?;
                stream.flush().await
            })
            .await;
            false
        }
    }
}

async fn build_watch_requests(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Vec<v1::WatchRequest>, Status> {
    let ks = parse_ks_ref(body);
    let targets =
        resolve_partition_targets(ctx, auth, &ks, explicit_subscribe_partition(body)).await?;
    let pattern = parse_pattern(body.get("pattern"))?;
    let filter_cel = body
        .get("filter_cel")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let include_initial = body
        .get("include_initial")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let max_batch_size = body
        .get("max_batch_size")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(100);
    Ok(targets
        .into_iter()
        .map(|target| v1::WatchRequest {
            keyspace: Some(ks.clone()),
            pattern: Some(pattern.clone()),
            filter_cel: filter_cel.clone(),
            partition_id: target.partition_id,
            include_initial,
            max_batch_size,
        })
        .collect())
}

fn parse_aggregate_spec(raw: &Value) -> Result<v1::AggregateSpec, Status> {
    let alias = raw
        .get("alias")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let op_str = raw
        .get("op")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_uppercase();
    let op = match op_str.as_str() {
        "COUNT" | "AGGREGATE_OP_COUNT" => v1::AggregateOp::Count,
        "SUM" | "AGGREGATE_OP_SUM" => v1::AggregateOp::Sum,
        "MIN" | "AGGREGATE_OP_MIN" => v1::AggregateOp::Min,
        "MAX" | "AGGREGATE_OP_MAX" => v1::AggregateOp::Max,
        "AVG" | "AGGREGATE_OP_AVG" => v1::AggregateOp::Avg,
        _ => {
            return Err(Status::invalid_argument(format!(
                "unsupported aggregate op {op_str:?}"
            )));
        }
    };
    let field_path = raw
        .get("field_path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    Ok(v1::AggregateSpec {
        alias,
        op: op as i32,
        field_path,
    })
}

fn watch_item_to_json(item: v1::WatchItem) -> Value {
    match item.item {
        Some(v1::watch_item::Item::Event(ev)) => {
            let transition = match v1::WatchTransition::try_from(ev.transition) {
                Ok(v1::WatchTransition::Entered) => "ENTERED",
                Ok(v1::WatchTransition::Updated) => "UPDATED",
                Ok(v1::WatchTransition::Left) => "LEFT",
                _ => "UNSPECIFIED",
            };
            json!({
                "type": "event",
                "transition": transition,
                "cursor": ev.cursor.map(|c| json!({
                    "partition_id": c.partition_id,
                    "epoch": c.epoch,
                    "position": c.position,
                })),
                "key": ev.key.as_ref().map_or_else(Vec::new, tuple_key_to_json),
                "encoded_key": encode_hex(&ev.encoded_key),
                "committed_at_micros": ev.committed_at_micros,
                "old_json": ev.old_json.as_deref().and_then(|b| serde_json::from_slice::<Value>(b).ok()),
                "new_json": ev.new_json.as_deref().and_then(|b| serde_json::from_slice::<Value>(b).ok()),
                "version": ev.version.map(version_to_json),
            })
        }
        Some(v1::watch_item::Item::Sealed(s)) => json!({
            "type": "sealed",
            "partition_id": s.partition_id,
            "split_at_position": s.split_at_position,
            "child_partition_ids": s.child_partition_ids,
        }),
        Some(v1::watch_item::Item::Heartbeat(hb)) => json!({
            "type": "heartbeat",
            "cursor": {
                "partition_id": hb.partition_id,
                "epoch": hb.epoch,
                "position": hb.position,
            },
        }),
        Some(v1::watch_item::Item::InitialSyncComplete(v)) => json!({
            "type": "initial_sync_complete",
            "initial_sync_complete": v,
        }),
        None => json!({ "type": "empty" }),
    }
}
