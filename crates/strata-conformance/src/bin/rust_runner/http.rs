//! Connect / HTTP-JSON transport helper with auth refresh, retry, and fail-closed checks for the Rust runner.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use strata_conformance::protocol::RunnerResponse;
use stratadb_client::{KeyspaceRef, MAX_CLIENT_DOC_BYTES, generate_uuidv7};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Clone, Default)]
pub(crate) struct HttpAuthState {
    pub bearer_token: Option<String>,
    pub refresh_tokens: Arc<Vec<String>>,
    pub refresh_idx: Arc<AtomicUsize>,
}

impl HttpAuthState {
    pub(crate) fn current_token(&self) -> Option<String> {
        if !self.refresh_tokens.is_empty() {
            let idx = self
                .refresh_idx
                .load(Ordering::Relaxed)
                .min(self.refresh_tokens.len() - 1);
            return Some(self.refresh_tokens[idx].clone());
        }
        self.bearer_token.clone()
    }

    pub(crate) fn can_refresh(&self) -> bool {
        self.refresh_tokens.len() > 1
    }

    pub(crate) fn advance_token(&self) -> Option<String> {
        if self.refresh_tokens.is_empty() {
            return None;
        }
        let max_idx = self.refresh_tokens.len() - 1;
        let next = self
            .refresh_idx
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some((cur + 1).min(max_idx))
            })
            .map_or(max_idx, |prev| (prev + 1).min(max_idx));
        Some(self.refresh_tokens[next].clone())
    }
}

pub(crate) async fn handle_http_op(
    base_url: &str,
    ks: &KeyspaceRef,
    max_retries: u32,
    auth: &HttpAuthState,
    op: &str,
    args: &Value,
) -> RunnerResponse {
    if matches!(op, "put" | "patch")
        && let Some(ttl) = args.get("ttl_seconds")
        && ttl.as_u64().is_none_or(|v| v == 0)
    {
        return RunnerResponse::failure(
            "InvalidArgument",
            "INVALID_TTL",
            "ttl_seconds must be an integer >= 1",
            false,
            1,
        );
    }
    if op == "put" {
        let payload_len =
            serde_json::to_vec(args.get("json").unwrap_or(&Value::Null)).map_or(0, |b| b.len());
        if payload_len > MAX_CLIENT_DOC_BYTES {
            return RunnerResponse::failure(
                "LimitExceeded",
                "DOCUMENT_TOO_LARGE",
                "document exceeds 2 MiB limit",
                false,
                1,
            );
        }
    }
    let Some(path) = op_to_connect_path(op) else {
        return RunnerResponse::failure("InvalidArgument", "UNKNOWN_OP", op, false, 1);
    };
    let mut payload = args.clone();
    if let Some(obj) = payload.as_object_mut() {
        if matches!(op, "list_keyspaces") {
            obj.entry("namespace")
                .or_insert_with(|| Value::String(ks.namespace.clone()));
        } else if !matches!(op, "create_keyspace") {
            obj.entry("keyspace")
                .or_insert_with(|| json!({ "namespace": ks.namespace, "keyspace": ks.keyspace }));
        }
        if matches!(op, "put" | "patch" | "delete" | "batch")
            && !obj.contains_key("idempotency_key")
        {
            obj.insert(
                "idempotency_key".to_owned(),
                Value::String(generate_uuidv7()),
            );
        }
    }
    http_post_with_retry(base_url, path, &payload, max_retries, auth).await
}

const OP_PATHS: &[(&str, &str)] = &[
    ("health", "/strata.v1.StrataAdmin/Health"),
    ("get_routing", "/strata.v1.StrataAdmin/GetRouting"),
    (
        "describe_keyspace",
        "/strata.v1.StrataAdmin/DescribeKeyspace",
    ),
    ("create_keyspace", "/strata.v1.StrataAdmin/CreateKeyspace"),
    ("list_keyspaces", "/strata.v1.StrataAdmin/ListKeyspaces"),
    ("drop_keyspace", "/strata.v1.StrataAdmin/DropKeyspace"),
    ("undrop_keyspace", "/strata.v1.StrataAdmin/UndropKeyspace"),
    ("ensure_consumer", "/strata.v1.StrataAdmin/EnsureConsumer"),
    ("list_consumers", "/strata.v1.StrataAdmin/ListConsumers"),
    ("drop_consumer", "/strata.v1.StrataAdmin/DropConsumer"),
    ("get_index_advice", "/strata.v1.StrataAdmin/GetIndexAdvice"),
    ("put", "/strata.v1.StrataData/Put"),
    ("get", "/strata.v1.StrataData/Get"),
    ("get_as_of", "/strata.v1.StrataData/Get"),
    ("get_many", "/strata.v1.StrataData/GetMany"),
    ("patch", "/strata.v1.StrataData/Patch"),
    ("delete", "/strata.v1.StrataData/Delete"),
    ("batch", "/strata.v1.StrataData/Batch"),
    ("scan", "/strata.v1.StrataData/Scan"),
    ("explain", "/strata.v1.StrataData/Explain"),
    ("snapshot", "/strata.v1.StrataData/Snapshot"),
    ("history", "/strata.v1.StrataData/History"),
    ("aggregate", "/strata.v1.StrataData/Aggregate"),
    ("subscribe", "/strata.v1.StrataFeed/Subscribe"),
    ("watch", "/strata.v1.StrataFeed/Watch"),
    ("checkpoint", "/strata.v1.StrataFeed/Checkpoint"),
    ("get_checkpoints", "/strata.v1.StrataFeed/GetCheckpoints"),
];

fn op_to_connect_path(op: &str) -> Option<&'static str> {
    OP_PATHS
        .iter()
        .find_map(|(name, path)| (*name == op).then_some(*path))
}

async fn http_post_with_retry(
    base_url: &str,
    path: &str,
    payload: &Value,
    max_retries: u32,
    auth: &HttpAuthState,
) -> RunnerResponse {
    let mut attempts = 0_u32;
    let mut auth_refreshed = false;
    let mut pending_token: Option<String> = None;
    loop {
        attempts = attempts.saturating_add(1);
        let token = pending_token.take().or_else(|| auth.current_token());
        match http_post_once(base_url, path, payload, token.as_deref()).await {
            Ok((200, val)) => return check_http_success(val, attempts),
            Ok((401, _)) if auth.can_refresh() && !auth_refreshed => {
                auth_refreshed = true;
                pending_token = auth.advance_token();
            }
            Ok((status, val)) => {
                if matches!(status, 429 | 503) && attempts <= max_retries {
                    let delay_ms = extract_retry_after_ms(&val).unwrap_or(10);
                    tokio::time::sleep(Duration::from_millis(delay_ms.min(200))).await;
                    continue;
                }
                return map_http_failure(status, &val, attempts);
            }
            Err(err) => {
                if attempts <= max_retries {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
                return RunnerResponse::failure(
                    "Unavailable",
                    "CONNECTION_ERROR",
                    err.to_string(),
                    true,
                    attempts,
                );
            }
        }
    }
}

fn check_http_success(val: Value, attempts: u32) -> RunnerResponse {
    if val.get("mode").and_then(Value::as_str) == Some("UNSPECIFIED") {
        return RunnerResponse::failure(
            "Internal",
            "UNSPECIFIED_ENUM",
            "server returned UNSPECIFIED enum value",
            false,
            attempts,
        );
    }
    RunnerResponse::success(val, attempts)
}

fn extract_retry_after_ms(val: &Value) -> Option<u64> {
    val.get("retry_after_ms")
        .and_then(Value::as_u64)
        .or_else(|| {
            val.get("metadata")
                .and_then(|m| m.get("retry_after_ms"))
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
        })
}

fn map_http_failure(status: u16, val: &Value, attempts: u32) -> RunnerResponse {
    let reason = val.get("reason").and_then(Value::as_str).unwrap_or("");
    let kind = match (status, reason) {
        (410, _) | (_, "POSITION_EXPIRED") => "PositionExpired",
        (409, "IDEMPOTENCY_CONFLICT") => "IdempotencyConflict",
        (409 | 412, "CONDITION_FAILED") => "ConditionFailed",
        (409, _) => "VersionConflict",
        (412, _) => "PatchFailed",
        (404, "KEYSPACE_DROPPED") => "KeyspaceDropped",
        (404, "KEYSPACE_NOT_FOUND") => "KeyspaceNotFound",
        (404, _) => "NotFound",
        (400, "LIMIT_EXCEEDED") => "LimitExceeded",
        (400, _) => "InvalidArgument",
        (401, _) => "Unauthenticated",
        (403, _) => "PermissionDenied",
        (429, _) => "RateLimited",
        (503, _) => "Unavailable",
        _ => "Internal",
    };
    let msg = val
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("request failed");
    RunnerResponse::failure(kind, reason, msg, false, attempts)
}

async fn http_post_once(
    base_url: &str,
    path: &str,
    payload: &Value,
    bearer_token: Option<&str>,
) -> Result<(u16, Value)> {
    let host_port = base_url
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/');
    let mut stream = TcpStream::connect(host_port)
        .await
        .with_context(|| format!("connect {host_port}"))?;
    let body = serde_json::to_vec(payload)?;
    let auth_header = bearer_token.map_or_default(|tok| format!("Authorization: Bearer {tok}\r\n"));
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\n{auth_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(req.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.flush().await?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8_lossy(&raw);
    let (head, resp_body) = text
        .split_once("\r\n\r\n")
        .context("malformed HTTP response")?;
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(500);
    let val: Value = serde_json::from_str(resp_body).unwrap_or(Value::Null);
    Ok((status, val))
}
