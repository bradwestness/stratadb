//! HTTP/1.1 CORS header resolution and timed response writing for the `strata-server` gateway.

use std::fmt::Write as _;
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;

use crate::grpc::wait_for_shutdown;

use super::super::HttpResponse;
use super::HTTP_WRITE_TIMEOUT;

/// Resolves the `Access-Control-Allow-Origin` header value against `allowed_origins`.
///
/// An empty allowlist defaults to same-origin (no `Access-Control-Allow-Origin` header emitted).
/// When an explicit allowlist is configured, only matching origins (or `*` if explicitly listed)
/// are emitted.
pub(in crate::http_gateway) fn resolve_cors_origin<'a>(
    allowed_origins: &[String],
    request_origin: Option<&'a str>,
) -> Option<&'a str> {
    if allowed_origins.is_empty() {
        return None;
    }
    if allowed_origins.iter().any(|o| o == "*") {
        return Some("*");
    }
    let origin = request_origin.map(str::trim).filter(|s| !s.is_empty())?;
    allowed_origins
        .iter()
        .any(|allowed| allowed == origin)
        .then_some(origin)
}

pub(in crate::http_gateway) fn append_cors_headers(
    header: &mut String,
    allowed_origins: &[String],
    request_origin: Option<&str>,
) {
    if let Some(origin) = resolve_cors_origin(allowed_origins, request_origin) {
        let _ = write!(header, "Access-Control-Allow-Origin: {origin}\r\n");
        if origin != "*" {
            header.push_str("Vary: Origin\r\n");
        }
    }
}

pub(in crate::http_gateway) async fn run_timed_write<F: Future<Output = std::io::Result<()>>>(
    shutdown_rx: &mut watch::Receiver<bool>,
    op: F,
) -> Result<()> {
    run_timed_write_with_timeout(shutdown_rx, HTTP_WRITE_TIMEOUT, op).await
}

pub(in crate::http_gateway) async fn run_timed_write_with_timeout<
    F: Future<Output = std::io::Result<()>>,
>(
    shutdown_rx: &mut watch::Receiver<bool>,
    timeout: Duration,
    op: F,
) -> Result<()> {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => anyhow::bail!("HTTP gateway shutting down"),
        res = tokio::time::timeout(timeout, op) => match res {
            Ok(io_res) => {
                io_res?;
                Ok(())
            }
            Err(_) => anyhow::bail!("HTTP write timed out"),
        }
    }
}

pub(in crate::http_gateway) async fn write_cors_preflight<S: AsyncWrite + Unpin>(
    stream: &mut S,
    allowed_origins: &[String],
    request_origin: Option<&str>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut raw = String::from("HTTP/1.1 204 No Content\r\n");
    append_cors_headers(&mut raw, allowed_origins, request_origin);
    raw.push_str(
        "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type, Authorization, Accept, Connect-Protocol-Version, X-Grpc-Web\r\n\
         Content-Length: 0\r\n\
         Connection: close\r\n\r\n",
    );
    run_timed_write(shutdown_rx, async {
        stream.write_all(raw.as_bytes()).await?;
        stream.flush().await
    })
    .await
}

pub(in crate::http_gateway) async fn write_http_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    resp: &HttpResponse,
    allowed_origins: &[String],
    request_origin: Option<&str>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut header = format!(
        "HTTP/1.1 {} {}\r\n\
         Content-Type: {}\r\n\
         Content-Length: {}\r\n",
        resp.status,
        resp.reason,
        resp.content_type,
        resp.body.len()
    );
    append_cors_headers(&mut header, allowed_origins, request_origin);
    header.push_str("Access-Control-Expose-Headers: Strata-Filter-Errors\r\n");
    for (k, v) in &resp.extra_headers {
        header.push_str(k);
        header.push_str(": ");
        header.push_str(v);
        header.push_str("\r\n");
    }
    header.push_str("Connection: close\r\n\r\n");
    run_timed_write(shutdown_rx, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(&resp.body).await?;
        stream.flush().await
    })
    .await
}

impl HttpResponse {
    pub(in crate::http_gateway) fn unsupported_media_type() -> Self {
        Self::json(
            415,
            "Unsupported Media Type",
            &serde_json::json!({
                "code": "InvalidArgument",
                "reason": "UNSUPPORTED_MEDIA_TYPE",
                "message": "POST RPCs require Content-Type: application/json",
            }),
        )
    }

    pub(in crate::http_gateway) fn gateway_timeout() -> Self {
        Self::json(
            504,
            "Gateway Timeout",
            &serde_json::json!({
                "code": "DeadlineExceeded",
                "reason": "GATEWAY_TIMEOUT",
                "message": "HTTP gateway RPC exceeded execution timeout",
            }),
        )
    }
}
