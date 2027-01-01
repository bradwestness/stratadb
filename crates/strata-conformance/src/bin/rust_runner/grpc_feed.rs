//! Change-feed and live-query (`Watch`, `Subscribe`, `Checkpoint`, `GetCheckpoints`) handlers
//! for the native Rust conformance runner backed by [`StrataClient`].

use std::time::Duration;

use serde_json::{Value, json};
use strata_conformance::protocol::RunnerResponse;
use stratadb_client::{
    FeedItemEvent, FeedStartMode, KeyspaceRef, OnPositionExpired, StrataClient, WatchItemEvent,
    WatchOptions, WatchTransitionKind,
};

use super::codec::{key_elems_to_json, map_client_error, parse_simple_pattern};

pub(crate) async fn try_handle(
    client: &StrataClient,
    ks: &KeyspaceRef,
    op: &str,
    args: &Value,
) -> Option<RunnerResponse> {
    let resp = match op {
        "watch" => handle_watch(client, ks, args).await,
        "subscribe" => handle_subscribe(client, ks, args).await,
        "checkpoint" => handle_checkpoint(client, ks, args).await,
        "get_checkpoints" => handle_get_checkpoints(client, ks, args).await,
        _ => return None,
    };
    Some(resp)
}

async fn handle_watch(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let pattern = parse_simple_pattern(args.get("pattern"));
    let max_items =
        usize::try_from(args.get("max_items").and_then(Value::as_u64).unwrap_or(10)).unwrap_or(10);
    let wait_ms = args.get("wait_ms").and_then(Value::as_u64).unwrap_or(150);
    let opts = WatchOptions {
        filter_cel: args
            .get("filter_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        include_initial: args
            .get("include_initial")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        ..WatchOptions::default()
    };
    let mut stream = match client.watch(ks, &pattern, opts).await {
        Ok(s) => s,
        Err(e) => return map_client_error(&e, 1),
    };
    let mut items = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms.max(50));
    while items.len() < max_items {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            break;
        }
        match tokio::time::timeout(rem, stream.next_item()).await {
            Ok(Ok(Some(WatchItemEvent::Event(ev)))) => {
                let transition = match ev.transition {
                    WatchTransitionKind::Entered => "ENTERED",
                    WatchTransitionKind::Updated => "UPDATED",
                    WatchTransitionKind::Left => "LEFT",
                    _ => "UNKNOWN",
                };
                items.push(json!({
                    "type": "event",
                    "transition": transition,
                    "key": key_elems_to_json(&ev.key),
                    "new_json": ev.new_json.as_deref()
                        .and_then(|b| serde_json::from_slice::<Value>(b).ok()),
                }));
            }
            Ok(Ok(Some(WatchItemEvent::InitialSyncComplete))) => {
                items.push(json!({ "type": "initial_sync_complete" }));
                break;
            }
            Ok(Ok(Some(_))) => {}
            Ok(Ok(None)) | Err(_) => break,
            Ok(Err(e)) => return map_client_error(&e, 1),
        }
    }
    RunnerResponse::success(json!({ "items": items }), 1)
}

async fn handle_subscribe(client: &StrataClient, ks: &KeyspaceRef, args: &Value) -> RunnerResponse {
    let group = args
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("default");
    let start_mode = if args
        .get("from_checkpoint")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        FeedStartMode::FromCheckpoint
    } else if args
        .get("from_beginning")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        FeedStartMode::Beginning
    } else {
        FeedStartMode::Now
    };
    let max_items =
        usize::try_from(args.get("max_items").and_then(Value::as_u64).unwrap_or(50)).unwrap_or(50);
    let wait_ms = args.get("wait_ms").and_then(Value::as_u64).unwrap_or(2_500);

    let mut sub = match client
        .subscribe(ks, group, start_mode, OnPositionExpired::Stop, 64)
        .await
    {
        Ok(s) => s,
        Err(e) => return map_client_error(&e, 1),
    };
    let mut items = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms.max(100));
    while items.len() < max_items {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            break;
        }
        match tokio::time::timeout(rem, sub.next_event()).await {
            Ok(Ok(Some(FeedItemEvent::Change(ev)))) => {
                items.push(json!({
                    "cursor": {
                        "partition_id": ev.partition_id,
                        "epoch": ev.epoch,
                        "position": ev.position,
                    },
                    "key": key_elems_to_json(&ev.key),
                    "is_delete": ev.is_delete,
                    "new_json": ev.new_json.as_deref()
                        .and_then(|b| serde_json::from_slice::<Value>(b).ok()),
                }));
            }
            Ok(Ok(Some(FeedItemEvent::Heartbeat { .. }))) => {
                if !items.is_empty() {
                    break;
                }
            }
            Ok(Ok(Some(FeedItemEvent::Lineage { .. } | _))) => {}
            Ok(Ok(None)) | Err(_) => break,
            Ok(Err(e)) => return map_client_error(&e, sub.open_attempts().max(1)),
        }
    }
    RunnerResponse::success(json!({ "items": items }), sub.open_attempts().max(1))
}

async fn handle_checkpoint(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let group = args
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("default");
    let cursors: Vec<(String, u64, u64)> = args
        .get("cursors")
        .and_then(Value::as_array)
        .map_or_default(|arr| {
            arr.iter()
                .map(|c| {
                    let pid = c
                        .get("partition_id")
                        .and_then(Value::as_str)
                        .unwrap_or("p0")
                        .to_owned();
                    let epoch = c.get("epoch").and_then(Value::as_u64).unwrap_or(1);
                    let pos = c.get("position").and_then(Value::as_u64).unwrap_or(0);
                    (pid, epoch, pos)
                })
                .collect()
        });
    match client.checkpoint(ks, group, &cursors).await {
        Ok(updated_count) => RunnerResponse::success(json!({ "updated_count": updated_count }), 1),
        Err(e) => map_client_error(&e, 1),
    }
}

async fn handle_get_checkpoints(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &Value,
) -> RunnerResponse {
    let group = args
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("default");
    match client.get_checkpoints(ks, group).await {
        Ok(list) => {
            let cursors: Vec<Value> = list
                .into_iter()
                .map(|(pid, epoch, position)| {
                    json!({ "partition_id": pid, "epoch": epoch, "position": position })
                })
                .collect();
            RunnerResponse::success(json!({ "cursors": cursors }), 1)
        }
        Err(e) => map_client_error(&e, 1),
    }
}
