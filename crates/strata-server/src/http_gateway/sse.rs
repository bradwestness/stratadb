//! Continuous Server-Sent Events (SSE) streaming for `GET /v1/events` and
//! `POST /strata.v1.StrataFeed/Subscribe` (`Accept: text/event-stream`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use futures::StreamExt;
use serde_json::Value;
use strata_proto::v1;
use strata_proto::v1::strata_feed_server::StrataFeed;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;

use crate::grpc::feed_service::StrataFeedService;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::codec::{parse_ks_ref, request_with_auth, status_to_http};
use super::rpc_feed::{
    explicit_subscribe_partition, parse_subscribe_start, resolve_partition_targets,
    subscribe_item_to_json,
};
use super::wire::{HttpRequest, append_cors_headers, run_timed_write, write_http_response};
use super::{HttpAuth, HttpResponse};

const SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
/// Maximum number of partitions a single SSE fan-out stream may subscribe to concurrently.
const MAX_SSE_FANOUT_PARTITIONS: usize = 32;

fn parse_query_params(path: &str) -> BTreeMap<String, String> {
    let Some((_, query)) = path.split_once('?') else {
        return BTreeMap::new();
    };
    let mut out = BTreeMap::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && !k.is_empty()
        {
            out.insert(k.to_owned(), v.to_owned());
        }
    }
    out
}

async fn write_sse_status<S: AsyncWrite + Unpin>(
    stream: &mut S,
    ctx: &ServerContext,
    req_origin: Option<&str>,
    status: &tonic::Status,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    write_http_response(
        stream,
        &status_to_http(status),
        &ctx.cors_allowed_origins,
        req_origin,
        shutdown_rx,
    )
    .await
}

pub(super) async fn serve_sse_events<S: AsyncWrite + Unpin>(
    stream: &mut S,
    ctx: &Arc<ServerContext>,
    req: &HttpRequest,
    auth: HttpAuth<'_>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let query = parse_query_params(&req.path);
    let continuous = req.wants_sse()
        || query.get("stream").is_some_and(|v| v == "true" || v == "1")
        || query.contains_key("namespace")
        || query.contains_key("keyspace")
        || query.contains_key("partition_id");
    let req_origin = req.origin_header.as_deref();
    if !continuous {
        if let Err(status) = ctx
            .authorize_http_header(
                auth.auth_header,
                auth.peer_cert,
                &ctx.namespace,
                Some(&ctx.keyspace),
                strata_node::security::AccessLevel::Read,
            )
            .await
        {
            return write_sse_status(stream, ctx, req_origin, &status, shutdown_rx).await;
        }
        return write_one_shot_heartbeat_sse(stream, ctx, req_origin, shutdown_rx).await;
    }
    let ns = query
        .get("namespace")
        .filter(|s| !s.is_empty())
        .map_or(ctx.namespace.as_str(), String::as_str)
        .to_owned();
    let ks = query
        .get("keyspace")
        .filter(|s| !s.is_empty())
        .map_or(ctx.keyspace.as_str(), String::as_str)
        .to_owned();
    if let Err(status) = ctx
        .authorize_http_header(
            auth.auth_header,
            auth.peer_cert,
            &ns,
            Some(&ks),
            strata_node::security::AccessLevel::Read,
        )
        .await
    {
        return write_sse_status(stream, ctx, req_origin, &status, shutdown_rx).await;
    }
    let ks_ref = v1::KeyspaceRef {
        namespace: ns,
        keyspace: ks,
    };
    let targets = match resolve_partition_targets(
        ctx,
        auth,
        &ks_ref,
        query.get("partition_id").map(String::as_str),
    )
    .await
    {
        Ok(t) => t,
        Err(status) => {
            return write_sse_status(stream, ctx, req_origin, &status, shutdown_rx).await;
        }
    };
    let start_from = if query
        .get("from_beginning")
        .is_some_and(|v| v == "true" || v == "1")
    {
        v1::subscribe_request::StartFrom::FromBeginning(true)
    } else {
        v1::subscribe_request::StartFrom::FromLatest(true)
    };
    let max_events = query
        .get("max_events")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0);
    let consumer_group = query
        .get("consumer_group")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| "sse_events".to_owned());
    let sub_reqs: Vec<v1::SubscribeRequest> = targets
        .into_iter()
        .map(|target| v1::SubscribeRequest {
            keyspace: Some(ks_ref.clone()),
            consumer_group: consumer_group.clone(),
            partition_id: target.partition_id,
            start_from: Some(start_from.clone()),
            max_batch_size: 100,
        })
        .collect();
    stream_feed_over_sse(
        stream,
        ctx,
        auth,
        req_origin,
        sub_reqs,
        max_events,
        shutdown_rx,
    )
    .await
}

pub(super) async fn serve_subscribe_sse<S: AsyncWrite + Unpin>(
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
                &serde_json::json!({ "code": "InvalidArgument", "message": err.to_string() }),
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
    let ks = parse_ks_ref(&body);
    let targets = match resolve_partition_targets(
        ctx,
        auth,
        &ks,
        explicit_subscribe_partition(&body),
    )
    .await
    {
        Ok(t) => t,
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
    let max_events = body
        .get("max_items")
        .and_then(Value::as_u64)
        .filter(|&n| n > 0);
    let consumer_group = body
        .get("consumer_group")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let max_batch_size = body
        .get("max_batch_size")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(100);
    let mut reqs = Vec::with_capacity(targets.len());
    for target in targets {
        let start_from = match parse_subscribe_start(&body, &target.partition_id) {
            Ok(s) => s,
            Err(status) => {
                let resp = status_to_http(&status);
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
        reqs.push(v1::SubscribeRequest {
            keyspace: Some(ks.clone()),
            consumer_group: consumer_group.clone(),
            partition_id: target.partition_id,
            start_from: Some(start_from),
            max_batch_size,
        });
    }
    stream_feed_over_sse(stream, ctx, auth, req_origin, reqs, max_events, shutdown_rx).await
}

async fn write_one_shot_heartbeat_sse<S: AsyncWrite + Unpin>(
    stream: &mut S,
    ctx: &Arc<ServerContext>,
    req_origin: Option<&str>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let header = sse_headers(&ctx.cors_allowed_origins, req_origin);
    let payload = heartbeat_payload(ctx);
    let frame = format!("event: heartbeat\ndata: {payload}\n\n");
    run_timed_write(shutdown_rx, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(frame.as_bytes()).await?;
        stream.flush().await
    })
    .await?;
    let _ = tokio::time::timeout(Duration::from_millis(50), wait_for_shutdown(shutdown_rx)).await;
    Ok(())
}

async fn stream_feed_over_sse<S: AsyncWrite + Unpin>(
    stream: &mut S,
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    req_origin: Option<&str>,
    reqs: Vec<v1::SubscribeRequest>,
    max_events: Option<u64>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    if reqs.len() > MAX_SSE_FANOUT_PARTITIONS {
        let status = tonic::Status::resource_exhausted(format!(
            "SSE fan-out exceeds maximum of {MAX_SSE_FANOUT_PARTITIONS} partitions; specify partition_id"
        ));
        return write_sse_status(stream, ctx, req_origin, &status, shutdown_rx).await;
    }
    let svc = StrataFeedService::new(Arc::downgrade(ctx));
    let single_partition = reqs.len() == 1;
    let mut feed_streams = Vec::with_capacity(reqs.len());
    for req in reqs {
        let tonic_req = match request_with_auth(req, auth) {
            Ok(r) => r,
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
        match svc.subscribe(tonic_req).await {
            Ok(resp) => feed_streams.push(resp.into_inner()),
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
        }
    }
    let mut feed_stream = futures::stream::select_all(feed_streams);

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
        let Some(item_res) =
            next_sse_item_or_heartbeat(stream, ctx, &mut feed_stream, shutdown_rx).await?
        else {
            break;
        };
        if !write_sse_item_result(
            stream,
            item_res,
            &mut emitted,
            single_partition,
            shutdown_rx,
        )
        .await
        {
            break;
        }
    }
    Ok(())
}

async fn next_sse_item_or_heartbeat<S, F>(
    stream: &mut S,
    ctx: &Arc<ServerContext>,
    feed_stream: &mut F,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Option<std::result::Result<v1::SubscribeItem, tonic::Status>>>
where
    S: AsyncWrite + Unpin,
    F: futures::Stream<Item = std::result::Result<v1::SubscribeItem, tonic::Status>> + Unpin,
{
    loop {
        let next = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => return Ok(None),
            () = tokio::time::sleep(SSE_HEARTBEAT_INTERVAL) => {
                let hb = format!("event: heartbeat\ndata: {}\n\n", heartbeat_payload(ctx));
                run_timed_write(shutdown_rx, async {
                    stream.write_all(hb.as_bytes()).await?;
                    stream.flush().await
                }).await?;
                continue;
            }
            item = feed_stream.next() => item,
        };
        return Ok(next);
    }
}

async fn write_sse_item_result<S: AsyncWrite + Unpin>(
    stream: &mut S,
    item_res: std::result::Result<v1::SubscribeItem, tonic::Status>,
    emitted: &mut u64,
    single_partition: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    match item_res {
        Ok(item) => {
            let is_sealed = matches!(item.item, Some(v1::subscribe_item::Item::Sealed(_)));
            let event_name = match &item.item {
                Some(v1::subscribe_item::Item::Change(_)) => "change",
                Some(v1::subscribe_item::Item::Sealed(_)) => "sealed",
                Some(v1::subscribe_item::Item::Heartbeat(_)) => "heartbeat",
                None => "message",
            };
            let json_val = subscribe_item_to_json(item);
            let frame = format!("event: {event_name}\ndata: {json_val}\n\n");
            let wrote = run_timed_write(shutdown_rx, async {
                stream.write_all(frame.as_bytes()).await?;
                stream.flush().await
            })
            .await
            .is_ok();
            if event_name != "heartbeat" {
                *emitted = emitted.saturating_add(1);
            }
            wrote && !(single_partition && is_sealed)
        }
        Err(status) => {
            let err_json = serde_json::json!({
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

pub(super) fn sse_headers(allowed_origins: &[String], req_origin: Option<&str>) -> String {
    let mut out = String::from(
        "HTTP/1.1 200 OK\r\n\
         Content-Type: text/event-stream\r\n\
         Cache-Control: no-cache\r\n",
    );
    append_cors_headers(&mut out, allowed_origins, req_origin);
    out.push_str("Connection: close\r\n\r\n");
    out
}

pub(super) fn heartbeat_payload(ctx: &ServerContext) -> Value {
    serde_json::json!({
        "node_id": ctx.node_id,
        "zone": ctx.zone,
        "partition_id": ctx.partition_id,
        "ready": ctx.is_ready() && !ctx.is_draining(),
        "draining": ctx.is_draining(),
    })
}
