//! Bounded HTTP/1.1 wire parsing, incremental body reading, and timed response writing for
//! the `strata-server` HTTP/JSON + Connect + SSE gateway.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::watch;

use crate::grpc::{ServerContext, wait_for_shutdown};

use super::HttpResponse;

/// Maximum accepted HTTP request body size (`4 MiB`).
pub(super) const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Maximum accepted HTTP request header section bytes (`32 KiB`).
const MAX_HTTP_HEADER_BYTES: usize = 32 * 1024;

/// Maximum upfront body allocation before growing incrementally as payload bytes arrive (`8 KiB`).
const INITIAL_HTTP_BODY_CAP: usize = 8 * 1024;

/// Chunk size for incremental HTTP request body reads.
const HTTP_BODY_CHUNK_BYTES: usize = 8 * 1024;

/// Maximum time allowed to read an HTTP request's headers and body.
pub(super) const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum time allowed to flush an HTTP response to the client socket.
pub(super) const HTTP_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct HttpRequest {
    pub(super) method: String,
    pub(super) path: String,
    pub(super) auth_header: Option<String>,
    pub(super) body: Vec<u8>,
}

async fn read_line_bounded<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
    max_bytes: usize,
) -> std::result::Result<Option<String>, String> {
    let mut buf = Vec::new();
    let mut limited = reader.take((max_bytes.saturating_add(1)) as u64);
    let n = limited
        .read_until(b'\n', &mut buf)
        .await
        .map_err(|e| format!("failed to read HTTP header: {e}"))?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > max_bytes {
        return Err("HTTP headers exceed limit".to_owned());
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|_| "HTTP header is not valid UTF-8".to_owned())
}

fn apply_header_line(
    line: &str,
    content_length: &mut Option<usize>,
    auth_header: &mut Option<String>,
) -> std::result::Result<(), String> {
    let Some((k, v)) = line.split_once(':') else {
        return Ok(());
    };
    let key = k.trim();
    let val = v.trim();
    if key.eq_ignore_ascii_case("content-length") {
        if content_length.is_some() {
            return Err("duplicate Content-Length header".to_owned());
        }
        let parsed = val
            .parse::<usize>()
            .map_err(|_| "invalid Content-Length header".to_owned())?;
        *content_length = Some(parsed);
    } else if key.eq_ignore_ascii_case("authorization") {
        if auth_header.is_some() {
            return Err("multiple Authorization headers are not permitted".to_owned());
        }
        *auth_header = Some(val.to_owned());
    }
    Ok(())
}

pub(super) async fn read_http_request<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
) -> std::result::Result<Option<HttpRequest>, String> {
    let Some(request_line) = read_line_bounded(reader, MAX_HTTP_HEADER_BYTES).await? else {
        return Ok(None);
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("/").to_owned();

    let mut content_length: Option<usize> = None;
    let mut auth_header: Option<String> = None;
    let mut remaining = MAX_HTTP_HEADER_BYTES.saturating_sub(request_line.len());
    loop {
        let Some(line) = read_line_bounded(reader, remaining.max(1)).await? else {
            break;
        };
        if line == "\r\n" || line == "\n" {
            break;
        }
        if line.len() > remaining {
            return Err("HTTP headers exceed limit".to_owned());
        }
        remaining = remaining.saturating_sub(line.len());
        apply_header_line(&line, &mut content_length, &mut auth_header)?;
    }

    let body_len = content_length.unwrap_or(0);
    if body_len > MAX_HTTP_BODY_BYTES {
        return Err(format!("HTTP body exceeds {MAX_HTTP_BODY_BYTES} bytes"));
    }
    let body = read_body_incremental(reader, body_len).await?;
    Ok(Some(HttpRequest {
        method,
        path,
        auth_header,
        body,
    }))
}

async fn read_body_incremental<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
    body_len: usize,
) -> std::result::Result<Vec<u8>, String> {
    if body_len == 0 {
        return Ok(Vec::new());
    }
    let mut body = Vec::with_capacity(body_len.min(INITIAL_HTTP_BODY_CAP));
    let mut limited = reader.take(body_len as u64);
    let mut chunk = [0_u8; HTTP_BODY_CHUNK_BYTES];
    while body.len() < body_len {
        let n = limited
            .read(&mut chunk)
            .await
            .map_err(|e| format!("incomplete HTTP body: {e}"))?;
        if n == 0 {
            return Err("incomplete HTTP body: unexpected EOF".to_owned());
        }
        body.extend_from_slice(&chunk[..n]);
    }
    Ok(body)
}

async fn run_timed_write<F: Future<Output = std::io::Result<()>>>(
    shutdown_rx: &mut watch::Receiver<bool>,
    op: F,
) -> Result<()> {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => Ok(()),
        res = tokio::time::timeout(HTTP_WRITE_TIMEOUT, op) => {
            if let Ok(io_res) = res {
                io_res?;
            }
            Ok(())
        }
    }
}

pub(super) async fn write_cors_preflight<S: AsyncWrite + Unpin>(
    stream: &mut S,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let raw = concat!(
        "HTTP/1.1 204 No Content\r\n",
        "Access-Control-Allow-Origin: *\r\n",
        "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n",
        "Access-Control-Allow-Headers: Content-Type, Authorization, Connect-Protocol-Version, X-Grpc-Web\r\n",
        "Content-Length: 0\r\n",
        "Connection: close\r\n\r\n"
    );
    run_timed_write(shutdown_rx, async {
        stream.write_all(raw.as_bytes()).await?;
        stream.flush().await
    })
    .await
}

pub(super) async fn write_http_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    resp: &HttpResponse,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut header = format!(
        "HTTP/1.1 {} {}\r\n\
         Content-Type: {}\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Expose-Headers: Strata-Filter-Errors\r\n",
        resp.status,
        resp.reason,
        resp.content_type,
        resp.body.len()
    );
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

pub(super) async fn serve_sse_events<S: AsyncWrite + Unpin>(
    stream: &mut S,
    ctx: &Arc<ServerContext>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let header = concat!(
        "HTTP/1.1 200 OK\r\n",
        "Content-Type: text/event-stream\r\n",
        "Cache-Control: no-cache\r\n",
        "Access-Control-Allow-Origin: *\r\n",
        "Connection: close\r\n\r\n"
    );
    let payload = serde_json::json!({
        "node_id": ctx.node_id,
        "zone": ctx.zone,
        "partition_id": ctx.partition_id,
        "ready": ctx.is_ready(),
    });
    let frame = format!("event: heartbeat\ndata: {payload}\n\n");
    run_timed_write(shutdown_rx, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(frame.as_bytes()).await?;
        stream.flush().await
    })
    .await?;

    // Wait briefly for shutdown or close cleanly so SSE clients receive the initial event.
    let _ = tokio::time::timeout(Duration::from_millis(50), wait_for_shutdown(shutdown_rx)).await;
    Ok(())
}
