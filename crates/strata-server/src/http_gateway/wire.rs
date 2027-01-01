//! Bounded HTTP/1.1 wire parsing (including `Transfer-Encoding: chunked`), incremental body
//! reading, configurable CORS response headers, and timed response writing for the
//! `strata-server` HTTP/JSON + Connect + SSE gateway.

use std::fmt::Write as _;
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::watch;

use crate::grpc::wait_for_shutdown;

use super::HttpResponse;

/// Maximum accepted HTTP request body size (`4 MiB`).
pub(super) const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_HTTP_HEADER_BYTES: usize = 32 * 1024;
const MAX_CHUNK_LINE_BYTES: usize = 1024;
const MAX_TRAILER_BYTES: usize = 8 * 1024;
const INITIAL_HTTP_BODY_CAP: usize = 8 * 1024;
const HTTP_BODY_CHUNK_BYTES: usize = 8 * 1024;
pub(super) const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const HTTP_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct HttpRequest {
    pub(super) method: String,
    pub(super) path: String,
    pub(super) auth_header: Option<String>,
    pub(super) accept_header: Option<String>,
    pub(super) origin_header: Option<String>,
    pub(super) body: Vec<u8>,
}

impl HttpRequest {
    pub(super) fn wants_sse(&self) -> bool {
        self.accept_header
            .as_deref()
            .is_some_and(|v| v.to_ascii_lowercase().contains("text/event-stream"))
    }
}

#[derive(Debug)]
pub(super) struct HttpReadError {
    pub(super) status: u16,
    pub(super) reason: &'static str,
    pub(super) code: &'static str,
    pub(super) message: String,
}

impl HttpReadError {
    fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            status: 400,
            reason: "Bad Request",
            code: "InvalidArgument",
            message: msg.into(),
        }
    }

    fn payload_too_large(msg: impl Into<String>) -> Self {
        Self {
            status: 413,
            reason: "Payload Too Large",
            code: "InvalidArgument",
            message: msg.into(),
        }
    }

    fn not_implemented(msg: impl Into<String>) -> Self {
        Self {
            status: 501,
            reason: "Not Implemented",
            code: "Unimplemented",
            message: msg.into(),
        }
    }
}

#[derive(Default)]
struct ParsedHeaders {
    content_length: Option<usize>,
    transfer_encoding: Option<String>,
    auth_header: Option<String>,
    accept_header: Option<String>,
    origin_header: Option<String>,
    seen_host: bool,
}

async fn read_line_bounded<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
    max_bytes: usize,
) -> std::result::Result<Option<String>, HttpReadError> {
    let mut buf = Vec::new();
    let mut limited = reader.take((max_bytes.saturating_add(1)) as u64);
    let n = limited
        .read_until(b'\n', &mut buf)
        .await
        .map_err(|e| HttpReadError::bad_request(format!("failed to read HTTP header: {e}")))?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > max_bytes {
        return Err(HttpReadError::bad_request("HTTP headers exceed limit"));
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|_| HttpReadError::bad_request("HTTP header is not valid UTF-8"))
}

fn apply_header_line(
    line: &str,
    headers: &mut ParsedHeaders,
) -> std::result::Result<(), HttpReadError> {
    let stripped = line.trim_end_matches(['\r', '\n']);
    let Some((k, v)) = stripped.split_once(':') else {
        return Err(HttpReadError::bad_request("malformed HTTP header line"));
    };
    if k.is_empty() || k.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(HttpReadError::bad_request("invalid HTTP header name"));
    }
    let key = k;
    let val = v.trim();
    if key.eq_ignore_ascii_case("content-length") {
        if headers.content_length.is_some() {
            return Err(HttpReadError::bad_request(
                "duplicate Content-Length header",
            ));
        }
        let parsed = val
            .parse::<usize>()
            .map_err(|_| HttpReadError::bad_request("invalid Content-Length header"))?;
        headers.content_length = Some(parsed);
    } else if key.eq_ignore_ascii_case("transfer-encoding") {
        if let Some(existing) = headers.transfer_encoding.as_mut() {
            existing.push(',');
            existing.push_str(val);
        } else {
            headers.transfer_encoding = Some(val.to_owned());
        }
    } else if key.eq_ignore_ascii_case("authorization") {
        if headers.auth_header.is_some() {
            return Err(HttpReadError::bad_request(
                "multiple Authorization headers are not permitted",
            ));
        }
        headers.auth_header = Some(val.to_owned());
    } else if key.eq_ignore_ascii_case("accept") {
        headers.accept_header = Some(val.to_owned());
    } else if key.eq_ignore_ascii_case("origin") {
        headers.origin_header = Some(val.to_owned());
    } else if key.eq_ignore_ascii_case("host") {
        if headers.seen_host {
            return Err(HttpReadError::bad_request("duplicate Host header"));
        }
        headers.seen_host = true;
    }
    Ok(())
}

pub(super) async fn read_http_request<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
) -> std::result::Result<Option<HttpRequest>, HttpReadError> {
    let Some(request_line) = read_line_bounded(reader, MAX_HTTP_HEADER_BYTES).await? else {
        return Ok(None);
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("/").to_owned();

    let mut headers = ParsedHeaders::default();
    let mut remaining = MAX_HTTP_HEADER_BYTES.saturating_sub(request_line.len());
    loop {
        let Some(line) = read_line_bounded(reader, remaining.max(1)).await? else {
            break;
        };
        if line == "\r\n" || line == "\n" {
            break;
        }
        if line.len() > remaining {
            return Err(HttpReadError::bad_request("HTTP headers exceed limit"));
        }
        remaining = remaining.saturating_sub(line.len());
        apply_header_line(&line, &mut headers)?;
    }

    let body = read_request_body(reader, &headers).await?;
    Ok(Some(HttpRequest {
        method,
        path,
        auth_header: headers.auth_header,
        accept_header: headers.accept_header,
        origin_header: headers.origin_header,
        body,
    }))
}

async fn read_request_body<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
    headers: &ParsedHeaders,
) -> std::result::Result<Vec<u8>, HttpReadError> {
    if let Some(te) = headers.transfer_encoding.as_deref() {
        if headers.content_length.is_some() {
            return Err(HttpReadError::bad_request(
                "Content-Length and Transfer-Encoding cannot both be present",
            ));
        }
        if te.trim().eq_ignore_ascii_case("chunked") {
            return read_chunked_body_bounded(reader).await;
        }
        return Err(HttpReadError::not_implemented(format!(
            "unsupported Transfer-Encoding: {te}"
        )));
    }
    let body_len = headers.content_length.unwrap_or(0);
    if body_len > MAX_HTTP_BODY_BYTES {
        return Err(HttpReadError::payload_too_large(format!(
            "HTTP body exceeds {MAX_HTTP_BODY_BYTES} bytes"
        )));
    }
    read_body_incremental(reader, body_len).await
}

async fn read_chunked_body_bounded<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
) -> std::result::Result<Vec<u8>, HttpReadError> {
    let mut body = Vec::new();
    loop {
        let Some(size_line) = read_line_bounded(reader, MAX_CHUNK_LINE_BYTES).await? else {
            return Err(HttpReadError::bad_request(
                "incomplete chunked body: unexpected EOF",
            ));
        };
        let raw_size = size_line
            .trim_end_matches(['\r', '\n'])
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        if raw_size.is_empty() || !raw_size.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(HttpReadError::bad_request("invalid chunked transfer size"));
        }
        let chunk_len = usize::from_str_radix(raw_size, 16)
            .map_err(|_| HttpReadError::bad_request("invalid chunked transfer size"))?;
        if chunk_len == 0 {
            drain_chunked_trailers(reader).await?;
            return Ok(body);
        }
        let next_len = body.len().saturating_add(chunk_len);
        if next_len > MAX_HTTP_BODY_BYTES {
            return Err(HttpReadError::payload_too_large(format!(
                "HTTP chunked body exceeds {MAX_HTTP_BODY_BYTES} bytes"
            )));
        }
        let chunk = read_body_incremental(reader, chunk_len).await?;
        body.extend_from_slice(&chunk);
        let Some(crlf) = read_line_bounded(reader, 2).await? else {
            return Err(HttpReadError::bad_request("missing chunk terminator"));
        };
        if crlf != "\r\n" && crlf != "\n" {
            return Err(HttpReadError::bad_request("invalid chunk terminator"));
        }
    }
}

async fn drain_chunked_trailers<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
) -> std::result::Result<(), HttpReadError> {
    let mut remaining = MAX_TRAILER_BYTES;
    loop {
        let Some(line) = read_line_bounded(reader, remaining.max(2)).await? else {
            return Err(HttpReadError::bad_request(
                "incomplete chunked trailers: unexpected EOF",
            ));
        };
        if line == "\r\n" || line == "\n" {
            return Ok(());
        }
        if line.len() > remaining {
            return Err(HttpReadError::bad_request("HTTP trailers exceed limit"));
        }
        remaining = remaining.saturating_sub(line.len());
    }
}

async fn read_body_incremental<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
    body_len: usize,
) -> std::result::Result<Vec<u8>, HttpReadError> {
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
            .map_err(|e| HttpReadError::bad_request(format!("incomplete HTTP body: {e}")))?;
        if n == 0 {
            return Err(HttpReadError::bad_request(
                "incomplete HTTP body: unexpected EOF",
            ));
        }
        body.extend_from_slice(&chunk[..n]);
    }
    Ok(body)
}

/// Resolves the `Access-Control-Allow-Origin` header value against `allowed_origins`.
///
/// An empty allowlist preserves the backwards-compatible wildcard (`*`). When an explicit
/// allowlist is configured, only matching origins (or `*` if explicitly listed) are emitted.
pub(super) fn resolve_cors_origin<'a>(
    allowed_origins: &[String],
    request_origin: Option<&'a str>,
) -> Option<&'a str> {
    if allowed_origins.is_empty() || allowed_origins.iter().any(|o| o == "*") {
        return Some("*");
    }
    let origin = request_origin.map(str::trim).filter(|s| !s.is_empty())?;
    allowed_origins
        .iter()
        .any(|allowed| allowed == origin)
        .then_some(origin)
}

pub(super) fn append_cors_headers(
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

pub(super) async fn write_http_response<S: AsyncWrite + Unpin>(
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

    #[tokio::test]
    async fn chunked_request_decodes_and_rejects_smuggling_and_unknown_te() {
        let raw = b"POST /test HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
        let mut reader = BufReader::new(&raw[..]);
        let req = read_http_request(&mut reader)
            .await
            .unwrap()
            .expect("request");
        assert_eq!(req.body, b"hello world");

        let both = b"POST /test HTTP/1.1\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n";
        let mut r2 = BufReader::new(&both[..]);
        let err2 = read_http_request(&mut r2).await.err().unwrap();
        assert_eq!(err2.status, 400);

        let gzip = b"POST /test HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n";
        let mut r3 = BufReader::new(&gzip[..]);
        let err3 = read_http_request(&mut r3).await.err().unwrap();
        assert_eq!(err3.status, 501);

        let dup_host = b"GET /healthz HTTP/1.1\r\nHost: a.example\r\nHost: b.example\r\n\r\n";
        let mut r4 = BufReader::new(&dup_host[..]);
        let err4 = read_http_request(&mut r4).await.err().unwrap();
        assert_eq!(err4.status, 400);
        assert!(err4.message.contains("duplicate Host"));
    }

    #[test]
    fn resolve_cors_origin_enforces_allowlist_and_defaults_to_wildcard() {
        assert_eq!(
            resolve_cors_origin(&[], Some("https://a.example")),
            Some("*")
        );
        let allow = vec!["https://app.example".to_owned()];
        assert_eq!(
            resolve_cors_origin(&allow, Some("https://app.example")),
            Some("https://app.example")
        );
        assert_eq!(
            resolve_cors_origin(&allow, Some("https://evil.example")),
            None
        );
        assert_eq!(resolve_cors_origin(&allow, None), None);
    }
}
