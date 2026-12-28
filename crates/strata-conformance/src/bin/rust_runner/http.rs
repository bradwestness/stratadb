//! Connect / HTTP-JSON transport helper with retry + fail-closed checks for the Rust runner.

use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use strata_conformance::protocol::RunnerResponse;
use stratadb_client::{KeyspaceRef, MAX_CLIENT_DOC_BYTES, generate_uuidv7};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub(crate) async fn handle_http_op(
    base_url: &str,
    ks: &KeyspaceRef,
    max_retries: u32,
    op: &str,
    args: &Value,
) -> RunnerResponse {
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
        obj.entry("keyspace")
            .or_insert_with(|| json!({ "namespace": ks.namespace, "keyspace": ks.keyspace }));
        if matches!(op, "put" | "patch" | "delete") && !obj.contains_key("idempotency_key") {
            obj.insert(
                "idempotency_key".to_owned(),
                Value::String(generate_uuidv7()),
            );
        }
    }
    http_post_with_retry(base_url, path, &payload, max_retries).await
}

fn op_to_connect_path(op: &str) -> Option<&'static str> {
    Some(match op {
        "health" => "/strata.v1.StrataAdmin/Health",
        "get_routing" => "/strata.v1.StrataAdmin/GetRouting",
        "put" => "/strata.v1.StrataData/Put",
        "get" => "/strata.v1.StrataData/Get",
        "get_many" => "/strata.v1.StrataData/GetMany",
        "patch" => "/strata.v1.StrataData/Patch",
        "delete" => "/strata.v1.StrataData/Delete",
        "scan" => "/strata.v1.StrataData/Scan",
        "explain" => "/strata.v1.StrataData/Explain",
        _ => return None,
    })
}

async fn http_post_with_retry(
    base_url: &str,
    path: &str,
    payload: &Value,
    max_retries: u32,
) -> RunnerResponse {
    let mut attempts = 0_u32;
    loop {
        attempts = attempts.saturating_add(1);
        match http_post_once(base_url, path, payload).await {
            Ok((200, val)) => return check_http_success(val, attempts),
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
    val.get("metadata")
        .and_then(|m| m.get("retry_after_ms"))
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<u64>().ok())
}

fn map_http_failure(status: u16, val: &Value, attempts: u32) -> RunnerResponse {
    let reason = val.get("reason").and_then(Value::as_str).unwrap_or("");
    let kind = match (status, reason) {
        (409, "IDEMPOTENCY_CONFLICT") => "IdempotencyConflict",
        (409, _) => "VersionConflict",
        (412, "CONDITION_FAILED") => "ConditionFailed",
        (412, _) => "PatchFailed",
        (404, _) => "NotFound",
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

async fn http_post_once(base_url: &str, path: &str, payload: &Value) -> Result<(u16, Value)> {
    let host_port = base_url
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/');
    let mut stream = TcpStream::connect(host_port)
        .await
        .with_context(|| format!("connect {host_port}"))?;
    let body = serde_json::to_vec(payload)?;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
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
