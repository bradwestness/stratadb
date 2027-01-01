//! Connect / HTTP-JSON handlers for brokerless competing-consumer scaling
//! (`StrataFeed/{ConsumePull,ConsumeAck,ConsumeNack,ConsumeExtendLease,ConsumeRelease}`).

use std::sync::Arc;

use serde_json::{Value, json};
use strata_node::feed::{DispatchMode, NackOutcome};
use strata_node::security::AccessLevel;
use strata_proto::peer_codec::validate_identifier;
use strata_proto::v1;
use strata_substrate::{Clock, Env, LogPosition};
use tonic::Status;

use crate::grpc::consume_service::{
    DispatcherKey, MAX_DELIVERY_IDS_PER_RPC, ManagedDispatcher, RequestedConsumeConfig,
    ensure_local_partition_owner, leased_record_to_proto, truncate_reason,
};
use crate::grpc::data_service::routing_guard::ensure_active_keyspace_for;
use crate::grpc::feed_proto::ensure_partition_belongs_to_keyspace;
use crate::grpc::feed_service::ensure_hosted_keyspace_or_moved;
use crate::grpc::{ServerContext, TrackedRpcContext, map_feed_error, map_proto_error};

use super::HttpAuth;
use super::codec::{encode_hex, tuple_key_to_json, version_to_json};

pub(super) async fn handle_consume_pull(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    if ctx.is_draining() {
        return Err(Status::unavailable("node is draining"));
    }
    let (_tracked, key, worker_id, managed) = resolve_http_dispatcher(ctx, auth, body, true)
        .await?
        .ok_or_else(|| Status::internal("pull must open dispatcher"))?;

    let max_records = match body.get("max_records") {
        None | Some(Value::Null) => 32usize,
        Some(v) => {
            let n = v.as_u64().ok_or_else(|| {
                Status::invalid_argument("max_records must be a positive integer")
            })?;
            if n == 0 || n > 1024 {
                return Err(Status::invalid_argument("max_records must be in 1..=1024"));
            }
            usize::try_from(n).unwrap_or(1024)
        }
    };

    let snap = ctx
        .dispatchers
        .refresh_and_flush_dlq(ctx, &key, &managed)
        .await?;
    let now = ctx.env.clock().now();
    let (records, drained) = {
        let mut disp = managed.dispatcher.lock().await;
        let pulled = disp.pull(&worker_id, max_records, now);
        let drained = disp.drained_lineage().cloned();
        (pulled, drained)
    };
    let pulled_ids: Vec<u64> = records.iter().map(|r| r.delivery_id).collect();
    let tip = LogPosition(snap.tip_position);
    let snap = match ctx
        .dispatchers
        .persist_and_record_metrics(ctx, &key, &managed, tip)
        .await
    {
        Ok(s) => s,
        Err(st) => {
            if !pulled_ids.is_empty() {
                let mut disp = managed.dispatcher.lock().await;
                let _ = disp.release_deliveries(&worker_id, &pulled_ids, false);
                ctx.dispatchers
                    .update_metrics_mirror(&key, disp.metrics(tip));
            }
            return Err(st);
        }
    };

    let records_json: Vec<Value> = records
        .into_iter()
        .map(|r| leased_proto_to_json(&leased_record_to_proto(ctx, r)))
        .collect();
    let sealed_json = drained.map(|ev| {
        json!({
            "partition_id": ev.partition_id,
            "split_at_position": ev.seal_position.0,
            "child_partition_ids": ev.child_partition_ids,
        })
    });
    Ok(json!({
        "records": records_json,
        "sealed": sealed_json,
        "acked_floor": snap.acked_floor,
        "lag_entries": snap.lag_entries,
        "in_flight": snap.in_flight,
    }))
}

pub(super) async fn handle_consume_ack(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let delivery_ids = parse_delivery_ids(body)?;
    let Some((_tracked, key, worker_id, managed)) =
        resolve_http_dispatcher(ctx, auth, body, false).await?
    else {
        return Ok(json!({ "acked_count": 0, "acked_floor": 0, "lag_entries": 0 }));
    };
    let outcome = {
        let mut disp = managed.dispatcher.lock().await;
        disp.ack(&worker_id, &delivery_ids)
            .map_err(|e| map_feed_error(&e))?
    };
    let snap = ctx
        .dispatchers
        .refresh_and_flush_dlq(ctx, &key, &managed)
        .await?;
    managed.notify.notify_waiters();
    Ok(json!({
        "acked_count": outcome.acked_count,
        "acked_floor": snap.acked_floor,
        "lag_entries": snap.lag_entries,
    }))
}

pub(super) async fn handle_consume_nack(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let delivery_id = body
        .get("delivery_id")
        .and_then(Value::as_u64)
        .ok_or_else(|| Status::invalid_argument("missing delivery_id"))?;
    let reason = truncate_reason(body.get("reason").and_then(Value::as_str).unwrap_or(""));
    let terminal = body
        .get("terminal")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let Some((_tracked, key, worker_id, managed)) =
        resolve_http_dispatcher(ctx, auth, body, false).await?
    else {
        return Ok(json!({ "outcome": "stale", "attempts": 0 }));
    };
    let outcome = {
        let mut disp = managed.dispatcher.lock().await;
        disp.nack(&worker_id, delivery_id, reason, terminal)
    };
    let _ = ctx
        .dispatchers
        .refresh_and_flush_dlq(ctx, &key, &managed)
        .await?;
    managed.notify.notify_waiters();
    let (kind, attempts) = match outcome {
        NackOutcome::Stale => ("stale", 0),
        NackOutcome::Requeued { attempts } => ("requeued", attempts),
        NackOutcome::PendingDeadLetter { attempts } => ("dead_lettered", attempts),
    };
    Ok(json!({ "outcome": kind, "attempts": attempts }))
}

pub(super) async fn handle_consume_extend_lease(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let delivery_ids = parse_delivery_ids(body)?;
    let Some((_tracked, _, worker_id, managed)) =
        resolve_http_dispatcher(ctx, auth, body, false).await?
    else {
        return Ok(json!({ "extended_count": 0 }));
    };
    let now = ctx.env.clock().now();
    let extended_count = {
        let mut disp = managed.dispatcher.lock().await;
        let _ = disp.reclaim_expired(now);
        disp.extend_lease(&worker_id, &delivery_ids, now)
    };
    Ok(json!({ "extended_count": extended_count }))
}

pub(super) async fn handle_consume_release(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let graceful = body
        .get("graceful")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let Some((_tracked, key, worker_id, managed)) =
        resolve_http_dispatcher(ctx, auth, body, false).await?
    else {
        return Ok(json!({ "released_count": 0 }));
    };
    let released_count = {
        let mut disp = managed.dispatcher.lock().await;
        disp.release_worker(&worker_id, !graceful)
    };
    let _ = ctx
        .dispatchers
        .refresh_and_flush_dlq(ctx, &key, &managed)
        .await?;
    managed.notify.notify_waiters();
    Ok(json!({ "released_count": released_count }))
}

type ResolvedHttpDispatcher = (
    TrackedRpcContext,
    DispatcherKey,
    String,
    Arc<ManagedDispatcher>,
);

fn parse_http_dispatcher_target(
    ctx: &ServerContext,
    body: &Value,
) -> Result<(DispatcherKey, v1::KeyspaceRef, String), Status> {
    let ks_obj = body.get("keyspace");
    let ns = ks_obj
        .and_then(|k| k.get("namespace"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.namespace)
        .to_owned();
    let ks = ks_obj
        .and_then(|k| k.get("keyspace"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.keyspace)
        .to_owned();
    let consumer_group = body
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("");
    let partition_id = body
        .get("partition_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.partition_id);
    let worker_id = body.get("worker_id").and_then(Value::as_str).unwrap_or("");
    validate_identifier("namespace", &ns).map_err(|e| map_proto_error(&e))?;
    validate_identifier("keyspace", &ks).map_err(|e| map_proto_error(&e))?;
    validate_identifier("consumer_group", consumer_group).map_err(|e| map_proto_error(&e))?;
    validate_identifier("partition_id", partition_id).map_err(|e| map_proto_error(&e))?;
    validate_identifier("worker_id", worker_id).map_err(|e| map_proto_error(&e))?;
    let ks_ref = v1::KeyspaceRef {
        namespace: ns.clone(),
        keyspace: ks.clone(),
    };
    let key = DispatcherKey {
        namespace: ns,
        keyspace: ks,
        consumer_group: consumer_group.to_owned(),
        partition_id: partition_id.to_owned(),
    };
    Ok((key, ks_ref, worker_id.to_owned()))
}

async fn resolve_http_dispatcher(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
    open_if_missing: bool,
) -> Result<Option<ResolvedHttpDispatcher>, Status> {
    let tracked = ctx
        .track_rpc()
        .ok_or_else(|| Status::unavailable("server shutting down"))?;
    let (key, ks_ref, worker_id) = parse_http_dispatcher_target(ctx, body)?;

    ctx.authorize_http_header(
        auth.auth_header,
        auth.peer_cert,
        &key.namespace,
        Some(&key.keyspace),
        AccessLevel::Read,
    )
    .await?;
    if !ctx
        .partitions
        .has_keyspace(&key.namespace, &key.keyspace)
        .await
    {
        ensure_hosted_keyspace_or_moved(ctx, Some(&ks_ref), &key.namespace, &key.keyspace).await?;
    }
    ensure_partition_belongs_to_keyspace(ctx, &key.namespace, &key.keyspace, &key.partition_id)
        .await?;
    ensure_active_keyspace_for(ctx, &key.namespace, &key.keyspace).await?;
    let _owner = ensure_local_partition_owner(ctx, &key).await?;

    if !open_if_missing {
        return Ok(ctx
            .dispatchers
            .get_existing(&key)
            .await
            .map(|m| (tracked, key, worker_id, m)));
    }
    let req_cfg = parse_http_consume_config(body)?;
    let managed = ctx.dispatchers.get_or_open(ctx, &key, req_cfg).await?;
    Ok(Some((tracked, key, worker_id, managed)))
}

fn parse_http_consume_config(body: &Value) -> Result<RequestedConsumeConfig, Status> {
    let mode = match body.get("mode") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => match s.as_str() {
            "key_sticky" | "KEY_STICKY" | "CONSUME_MODE_KEY_STICKY" => {
                Some(DispatchMode::KeySticky)
            }
            "unordered" | "UNORDERED" | "CONSUME_MODE_UNORDERED" => Some(DispatchMode::Unordered),
            other => {
                return Err(Status::invalid_argument(format!(
                    "unrecognized consume mode {other:?}"
                )));
            }
        },
        Some(_) => {
            return Err(Status::invalid_argument(
                "mode must be a string (KEY_STICKY or UNORDERED)",
            ));
        }
    };
    let req_cfg = RequestedConsumeConfig {
        mode,
        visibility_timeout_ms: body
            .get("visibility_timeout_ms")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0),
        max_delivery_attempts: body
            .get("max_delivery_attempts")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(0),
    };
    req_cfg.validate()?;
    Ok(req_cfg)
}

fn parse_delivery_ids(body: &Value) -> Result<Vec<u64>, Status> {
    let arr = body
        .get("delivery_ids")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("missing delivery_ids array"))?;
    if arr.len() > MAX_DELIVERY_IDS_PER_RPC {
        return Err(Status::invalid_argument(format!(
            "delivery_ids count {} exceeds max {MAX_DELIVERY_IDS_PER_RPC}",
            arr.len()
        )));
    }
    arr.iter()
        .map(|v| {
            v.as_u64()
                .ok_or_else(|| Status::invalid_argument("delivery_ids must contain u64 values"))
        })
        .collect()
}

fn leased_proto_to_json(ev: &v1::LeasedChangeEvent) -> Value {
    let change = ev.change.as_ref().map(|c| {
        let kind = match c.kind.as_ref() {
            Some(v1::change_event::Kind::Upsert(u)) => json!({
                "upsert": {
                    "old_json": u.old_json.as_ref().and_then(|b| serde_json::from_slice::<Value>(b).ok()),
                    "new_json": serde_json::from_slice::<Value>(&u.new_json).unwrap_or(Value::Null),
                    "version": u.version.map(version_to_json),
                }
            }),
            Some(v1::change_event::Kind::Delete(d)) => json!({
                "delete": {
                    "old_json": serde_json::from_slice::<Value>(&d.old_json).unwrap_or(Value::Null),
                    "version": d.version.map(version_to_json),
                    "reason": d.reason,
                }
            }),
            None => Value::Null,
        };
        json!({
            "cursor": c.cursor.as_ref().map(|cur| json!({
                "partition_id": cur.partition_id,
                "epoch": cur.epoch,
                "position": cur.position,
            })),
            "key": c.key.as_ref().map(tuple_key_to_json),
            "encoded_key": encode_hex(&c.encoded_key),
            "encoded_key_hex": encode_hex(&c.encoded_key),
            "committed_at_micros": c.committed_at_micros,
            "kind": kind,
        })
    });
    json!({
        "delivery_id": ev.delivery_id,
        "op_index": ev.op_index,
        "attempt": ev.attempt,
        "lease_expires_at_ms": ev.lease_expires_at_ms,
        "change": change,
    })
}
