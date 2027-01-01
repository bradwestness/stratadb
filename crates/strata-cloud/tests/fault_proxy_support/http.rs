//! Minimal HTTP/1.1 frame parser & forwarder for the fault-injecting test proxy.

use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const MAX_HEADER_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct HttpRequest {
    pub method: String,
    pub target: String,
    pub version: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub(crate) struct HttpResponse {
    pub status_line: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

pub(crate) async fn read_http_request(stream: &mut TcpStream) -> io::Result<Option<HttpRequest>> {
    let Some((head, leftover)) = read_head_bytes(stream).await? else {
        return Ok(None);
    };
    let head_str = std::str::from_utf8(&head)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 request headers"))?;
    let mut lines = head_str.split("\r\n");
    let req_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing request line"))?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let version = parts.next().unwrap_or("HTTP/1.1").to_owned();
    let headers = parse_headers(lines);

    if has_expect_100(&headers) {
        stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        stream.flush().await?;
    }

    let body = read_body(stream, &headers, leftover, false).await?;
    Ok(Some(HttpRequest {
        method,
        target,
        version,
        headers,
        body,
    }))
}

pub(crate) async fn forward_to_upstream(
    upstream_addr: &str,
    req: &HttpRequest,
) -> io::Result<HttpResponse> {
    let mut up = TcpStream::connect(upstream_addr).await?;
    let mut wire = format!("{} {} {}\r\n", req.method, req.target, req.version).into_bytes();
    for (k, v) in &req.headers {
        let lower = k.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection" | "expect" | "transfer-encoding" | "content-length"
        ) {
            continue;
        }
        wire.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
    }
    if !req.body.is_empty() || matches!(req.method.as_str(), "PUT" | "POST") {
        wire.extend_from_slice(format!("Content-Length: {}\r\n", req.body.len()).as_bytes());
    }
    wire.extend_from_slice(b"Connection: close\r\n\r\n");
    wire.extend_from_slice(&req.body);
    up.write_all(&wire).await?;
    up.flush().await?;
    read_http_response(&mut up, req.method.eq_ignore_ascii_case("HEAD")).await
}

fn response_body_slice(resp: &HttpResponse, no_body: bool, truncate_body: Option<usize>) -> &[u8] {
    if no_body {
        return &[];
    }
    match truncate_body {
        Some(limit) => &resp.body[..limit.min(resp.body.len())],
        None => &resp.body,
    }
}

fn should_skip_response_header(name: &str, strip_upstream_cl: bool) -> bool {
    let lower = name.to_ascii_lowercase();
    matches!(lower.as_str(), "connection" | "transfer-encoding")
        || (strip_upstream_cl && lower == "content-length")
}

pub(crate) async fn write_http_response(
    stream: &mut TcpStream,
    resp: &HttpResponse,
    is_head: bool,
    truncate_body: Option<usize>,
    rewrite_content_length: bool,
) -> io::Result<()> {
    let no_body = is_head || status_has_no_body(&resp.status_line);
    let rewrite_cl = rewrite_content_length && !no_body;
    let strip_upstream_cl =
        status_forbids_content_length(&resp.status_line) || rewrite_cl || is_chunked(&resp.headers);
    let body_slice = response_body_slice(resp, no_body, truncate_body);

    let mut wire = format!("{}\r\n", resp.status_line).into_bytes();
    for (k, v) in &resp.headers {
        if !should_skip_response_header(k, strip_upstream_cl) {
            wire.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
        }
    }
    if !no_body && (strip_upstream_cl || !has_header(&resp.headers, "content-length")) {
        let advertised_len = if rewrite_cl {
            body_slice.len()
        } else {
            resp.body.len()
        };
        wire.extend_from_slice(format!("Content-Length: {advertised_len}\r\n").as_bytes());
    }
    wire.extend_from_slice(b"Connection: close\r\n\r\n");
    wire.extend_from_slice(body_slice);
    stream.write_all(&wire).await?;
    stream.flush().await
}

pub(crate) async fn write_synthetic_status(stream: &mut TcpStream, status: u16) -> io::Result<()> {
    let reason = match status {
        408 => "Request Timeout",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let body = format!("injected fault status {status}");
    let wire = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(wire.as_bytes()).await?;
    stream.flush().await
}

async fn read_http_response(stream: &mut TcpStream, is_head: bool) -> io::Result<HttpResponse> {
    let Some((head, leftover)) = read_head_bytes(stream).await? else {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "upstream closed before headers",
        ));
    };
    let head_str = std::str::from_utf8(&head)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 response headers"))?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines
        .next()
        .unwrap_or("HTTP/1.1 502 Bad Gateway")
        .to_owned();
    let headers = parse_headers(lines);
    let body = if is_head || status_has_no_body(&status_line) {
        Vec::new()
    } else {
        read_body(stream, &headers, leftover, true).await?
    };
    Ok(HttpResponse {
        status_line,
        headers,
        body,
    })
}

async fn read_head_bytes<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 4096];
    loop {
        if let Some(pos) = find_crlf_crlf(&buf) {
            let leftover = buf.split_off(pos + 4);
            buf.truncate(pos);
            return Ok(Some((buf, leftover)));
        }
        if buf.len() >= MAX_HEADER_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "headers exceeded limit",
            ));
        }
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "EOF inside headers",
                ))
            };
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn read_body<R: AsyncRead + Unpin>(
    reader: &mut R,
    headers: &[(String, String)],
    leftover: Vec<u8>,
    read_to_eof_fallback: bool,
) -> io::Result<Vec<u8>> {
    if is_chunked(headers) {
        return read_chunked_body(reader, leftover).await;
    }
    if let Some(len) = content_length(headers)? {
        let mut body = leftover;
        if body.len() < len {
            let rem = len - body.len();
            let mut tail = vec![0_u8; rem];
            reader.read_exact(&mut tail).await?;
            body.extend_from_slice(&tail);
        }
        body.truncate(len);
        return Ok(body);
    }
    if read_to_eof_fallback {
        let mut body = leftover;
        reader.read_to_end(&mut body).await?;
        return Ok(body);
    }
    Ok(Vec::new())
}

async fn read_chunked_body<R: AsyncRead + Unpin>(
    reader: &mut R,
    mut buf: Vec<u8>,
) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut tmp = [0_u8; 4096];
    loop {
        while find_crlf(&buf).is_none() {
            let n = reader.read(&mut tmp).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "EOF in chunk size",
                ));
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let line_end = find_crlf(&buf).unwrap_or(0);
        let size_line = std::str::from_utf8(&buf[..line_end])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunk size"))?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex, 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad hex chunk len"))?;
        buf.drain(..line_end + 2);
        if chunk_len == 0 {
            return Ok(out);
        }
        while buf.len() < chunk_len + 2 {
            let n = reader.read(&mut tmp).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "EOF in chunk data",
                ));
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        out.extend_from_slice(&buf[..chunk_len]);
        buf.drain(..chunk_len + 2);
    }
}

fn parse_headers<'a>(lines: impl Iterator<Item = &'a str>) -> Vec<(String, String)> {
    lines
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            Some((k.trim().to_owned(), v.trim().to_owned()))
        })
        .collect()
}

fn has_header(headers: &[(String, String)], name: &str) -> bool {
    headers.iter().any(|(k, _)| k.eq_ignore_ascii_case(name))
}

fn has_expect_100(headers: &[(String, String)]) -> bool {
    headers
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case("expect") && v.eq_ignore_ascii_case("100-continue"))
}

fn is_chunked(headers: &[(String, String)]) -> bool {
    headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked")
    })
}

fn content_length(headers: &[(String, String)]) -> io::Result<Option<usize>> {
    let Some((_, v)) = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
    else {
        return Ok(None);
    };
    v.parse::<usize>()
        .map(Some)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid content-length"))
}

fn status_has_no_body(status_line: &str) -> bool {
    let code = status_line.split_whitespace().nth(1).unwrap_or_default();
    matches!(code, "204" | "304") || code.starts_with('1')
}

fn status_forbids_content_length(status_line: &str) -> bool {
    let code = status_line.split_whitespace().nth(1).unwrap_or_default();
    code == "204" || code.starts_with('1')
}

fn find_crlf_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
