//! Bounded HTTP/1.1 wire parsing, incremental body reading, and timed response writing for
//! the `strata-server` HTTP/JSON + Connect + SSE gateway.

use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::watch;

use crate::grpc::wait_for_shutdown;

use super::HttpResponse;

/// Maximum accepted HTTP request body size (`4 MiB`).
pub(super) const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_HTTP_HEADER_BYTES: usize = 32 * 1024;
const INITIAL_HTTP_BODY_CAP: usize = 8 * 1024;
const HTTP_BODY_CHUNK_BYTES: usize = 8 * 1024;
pub(super) const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const HTTP_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct HttpRequest {
    pub(super) method: String,
    pub(super) path: String,
    pub(super) auth_header: Option<String>,
    pub(super) accept_header: Option<String>,
    pub(super) body: Vec<u8>,
}

impl HttpRequest {
    pub(super) fn wants_sse(&self) -> bool {
        self.accept_header
            .as_deref()
            .is_some_and(|v| v.to_ascii_lowercase().contains("text/event-stream"))
    }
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
    accept_header: &mut Option<String>,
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
    } else if key.eq_ignore_ascii_case("accept") {
        *accept_header = Some(val.to_owned());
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
    let mut accept_header: Option<String> = None;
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
        apply_header_line(
            &line,
            &mut content_length,
            &mut auth_header,
            &mut accept_header,
        )?;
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
        accept_header,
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

pub(super) async fn run_timed_write<F: Future<Output = std::io::Result<()>>>(
    shutdown_rx: &mut watch::Receiver<bool>,
    op: F,
) -> Result<()> {
    run_timed_write_with_timeout(shutdown_rx, HTTP_WRITE_TIMEOUT, op).await
}

pub(super) async fn run_timed_write_with_timeout<F: Future<Output = std::io::Result<()>>>(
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

pub(super) async fn write_cors_preflight<S: AsyncWrite + Unpin>(
    stream: &mut S,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let raw = concat!(
        "HTTP/1.1 204 No Content\r\n",
        "Access-Control-Allow-Origin: *\r\n",
        "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n",
        "Access-Control-Allow-Headers: Content-Type, Authorization, Accept, Connect-Protocol-Version, X-Grpc-Web\r\n",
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn run_timed_write_returns_err_on_timeout_and_shutdown() {
        let (_tx, mut rx) = watch::channel(false);
        let err = run_timed_write_with_timeout(&mut rx, Duration::from_millis(10), async {
            std::future::pending::<std::io::Result<()>>().await
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("timed out"));

        let (tx2, mut rx2) = watch::channel(true);
        let err2 = run_timed_write_with_timeout(&mut rx2, Duration::from_secs(1), async {
            std::future::pending::<std::io::Result<()>>().await
        })
        .await
        .unwrap_err();
        drop(tx2);
        assert!(err2.to_string().contains("shutting down"));
    }
}
