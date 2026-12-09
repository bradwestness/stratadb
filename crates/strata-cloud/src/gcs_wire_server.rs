//! Spec-faithful local HTTP/1.1 GCS XML API emulator for certifying
//! [`crate::CloudObjectStore`] (`--features gcs`) against `OS1`–`OS11`,
//! including atomic `x-goog-if-generation-match` preconditions,
//! `x-goog-generation` + `ETag` response headers, `Range` / `416` reads,
//! idempotent `DELETE` (`204`/`404`), XML `list-type=2` listing, and
//! 64 MiB `OS11` uploads.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const MAX_BODY_BYTES: usize = 80 * 1024 * 1024;
const LAST_MODIFIED_HTTP: &str = "Tue, 08 Dec 2026 00:00:00 GMT";
const LAST_MODIFIED_ISO: &str = "2026-12-08T00:00:00Z";

#[derive(Clone)]
struct StoredObject {
    body: Bytes,
    generation: u64,
    etag: String,
}

struct BucketState {
    bucket: String,
    next_generation: u64,
    objects: BTreeMap<String, StoredObject>,
}

pub(crate) struct GcsXmlEmulator {
    pub(crate) base_url: String,
    handle: JoinHandle<()>,
}

impl GcsXmlEmulator {
    pub(crate) async fn start(bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback GCS emulator");
        let addr = listener.local_addr().expect("local addr");
        let state = Arc::new(Mutex::new(BucketState {
            bucket: bucket.to_owned(),
            next_generation: 1_700_000_000_000_000,
            objects: BTreeMap::new(),
        }));

        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let st = Arc::clone(&state);
                tokio::spawn(async move {
                    serve_connection(stream, st).await;
                });
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            handle,
        }
    }
}

impl Drop for GcsXmlEmulator {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

struct HttpRequest {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Bytes,
}

async fn read_request(stream: &mut TcpStream) -> Option<HttpRequest> {
    let mut raw = Vec::with_capacity(4096);
    let mut buf = [0u8; 8192];
    let header_end = loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if raw.len() > 64 * 1024 {
            return None;
        }
        let n = stream.read(&mut buf).await.ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
    };

    let head = String::from_utf8_lossy(&raw[..header_end - 4]);
    let mut lines = head.split("\r\n");
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();

    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }

    if headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        stream
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await
            .ok()?;
    }

    let content_len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if content_len > MAX_BODY_BYTES {
        return None;
    }

    let mut body = Vec::with_capacity(content_len);
    body.extend_from_slice(&raw[header_end..]);
    while body.len() < content_len {
        let remaining = content_len - body.len();
        let to_read = remaining.min(64 * 1024);
        let start = body.len();
        body.resize(start + to_read, 0);
        let n = stream.read(&mut body[start..]).await.ok()?;
        if n == 0 {
            return None;
        }
        body.truncate(start + n);
    }
    body.truncate(content_len);

    Some(HttpRequest {
        method,
        target,
        headers,
        body: Bytes::from(body),
    })
}

async fn serve_connection(mut stream: TcpStream, state: Arc<Mutex<BucketState>>) {
    let Some(req) = read_request(&mut stream).await else {
        return;
    };
    let response = dispatch_request(&req, &state);
    let _ = stream.write_all(&response).await;
    let _ = stream.shutdown().await;
}

fn dispatch_request(req: &HttpRequest, state: &Arc<Mutex<BucketState>>) -> Vec<u8> {
    let (raw_path, raw_query) = req
        .target
        .split_once('?')
        .map_or((req.target.as_str(), ""), |(p, q)| (p, q));
    let trimmed = raw_path.strip_prefix('/').unwrap_or(raw_path);
    let (bucket_enc, key_enc) = match trimmed.split_once('/') {
        Some((b, k)) => (b, Some(k)),
        None => (trimmed, None),
    };
    let bucket = percent_decode(bucket_enc, false);
    {
        let guard = state.lock().expect("lock bucket state");
        if bucket != guard.bucket {
            return build_response("404 Not Found", &[], b"NoSuchBucket");
        }
    }

    match (req.method.as_str(), key_enc) {
        ("GET", None | Some("")) => handle_list(raw_query, state),
        ("PUT", Some(k)) => handle_put(&percent_decode(k, false), req, state),
        ("HEAD", Some(k)) => handle_get_or_head(&percent_decode(k, false), req, state, true),
        ("GET", Some(k)) => handle_get_or_head(&percent_decode(k, false), req, state, false),
        ("DELETE", Some(k)) => handle_delete(&percent_decode(k, false), state),
        _ => build_response("405 Method Not Allowed", &[], b""),
    }
}

fn handle_put(key: &str, req: &HttpRequest, state: &Arc<Mutex<BucketState>>) -> Vec<u8> {
    let mut guard = state.lock().expect("lock bucket state");
    if let Some(cond) = req.headers.get("x-goog-if-generation-match") {
        let Ok(expected) = cond.parse::<u64>() else {
            return build_response(
                "400 Bad Request",
                &[],
                b"invalid x-goog-if-generation-match",
            );
        };
        let actual = guard.objects.get(key).map_or(0, |o| o.generation);
        if actual != expected {
            return build_response("412 Precondition Failed", &[], b"PreconditionFailed");
        }
    }

    guard.next_generation += 1;
    let generation = guard.next_generation;
    let etag = format!("\"gen-{generation}-{}\"", req.body.len());
    guard.objects.insert(
        key.to_owned(),
        StoredObject {
            body: req.body.clone(),
            generation,
            etag: etag.clone(),
        },
    );

    let gen_str = generation.to_string();
    build_response(
        "200 OK",
        &[
            ("ETag", etag.as_str()),
            ("x-goog-generation", gen_str.as_str()),
            ("Last-Modified", LAST_MODIFIED_HTTP),
        ],
        b"",
    )
}

fn handle_get_or_head(
    key: &str,
    req: &HttpRequest,
    state: &Arc<Mutex<BucketState>>,
    is_head: bool,
) -> Vec<u8> {
    let obj = {
        let guard = state.lock().expect("lock bucket state");
        guard.objects.get(key).cloned()
    };
    let Some(obj) = obj else {
        return build_response("404 Not Found", &[], b"");
    };

    let gen_str = obj.generation.to_string();
    if is_head {
        let len_str = obj.body.len().to_string();
        return build_head_response(&[
            ("Content-Length", len_str.as_str()),
            ("ETag", obj.etag.as_str()),
            ("x-goog-generation", gen_str.as_str()),
            ("Last-Modified", LAST_MODIFIED_HTTP),
        ]);
    }

    if let Some(range_hdr) = req.headers.get("range")
        && let Some((start, end_inclusive)) = parse_byte_range(range_hdr)
    {
        let total = obj.body.len();
        if total == 0 || start >= total || start > end_inclusive {
            let cr = format!("bytes */{total}");
            return build_response(
                "416 Range Not Satisfiable",
                &[("Content-Range", cr.as_str())],
                b"",
            );
        }
        let clamped_end = end_inclusive.min(total - 1);
        let slice = &obj.body[start..=clamped_end];
        let cr = format!("bytes {start}-{clamped_end}/{total}");
        return build_response(
            "206 Partial Content",
            &[
                ("Content-Range", cr.as_str()),
                ("ETag", obj.etag.as_str()),
                ("x-goog-generation", gen_str.as_str()),
                ("Last-Modified", LAST_MODIFIED_HTTP),
            ],
            slice,
        );
    }

    build_response(
        "200 OK",
        &[
            ("ETag", obj.etag.as_str()),
            ("x-goog-generation", gen_str.as_str()),
            ("Last-Modified", LAST_MODIFIED_HTTP),
        ],
        &obj.body,
    )
}

fn handle_delete(key: &str, state: &Arc<Mutex<BucketState>>) -> Vec<u8> {
    let removed = state
        .lock()
        .expect("lock bucket state")
        .objects
        .remove(key)
        .is_some();
    if removed {
        build_response("204 No Content", &[], b"")
    } else {
        build_response("404 Not Found", &[], b"")
    }
}

fn handle_list(raw_query: &str, state: &Arc<Mutex<BucketState>>) -> Vec<u8> {
    let mut prefix = String::new();
    let mut start_after = None;
    for pair in raw_query.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match percent_decode(k, true).as_str() {
            "prefix" => prefix = percent_decode(v, true),
            "start-after" => start_after = Some(percent_decode(v, true)),
            _ => {}
        }
    }

    let guard = state.lock().expect("lock bucket state");
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>",
    );
    for (key, obj) in &guard.objects {
        if !prefix.is_empty() && !key.starts_with(&prefix) {
            continue;
        }
        if let Some(ref after) = start_after
            && key.as_str() <= after.as_str()
        {
            continue;
        }
        let esc_key = xml_escape(key);
        let esc_etag = xml_escape(&obj.etag);
        xml.push_str("<Contents><Key>");
        xml.push_str(&esc_key);
        xml.push_str("</Key><LastModified>");
        xml.push_str(LAST_MODIFIED_ISO);
        xml.push_str("</LastModified><ETag>");
        xml.push_str(&esc_etag);
        xml.push_str("</ETag><Size>");
        xml.push_str(&obj.body.len().to_string());
        xml.push_str("</Size></Contents>");
    }
    xml.push_str("</ListBucketResult>");
    build_response(
        "200 OK",
        &[("Content-Type", "application/xml")],
        xml.as_bytes(),
    )
}

fn parse_byte_range(header: &str) -> Option<(usize, usize)> {
    let spec = header.strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    let start: usize = start_s.parse().ok()?;
    let end: usize = if end_s.is_empty() {
        usize::MAX
    } else {
        end_s.parse().ok()?
    };
    Some((start, end))
}

fn build_response(status: &str, headers: &[(&str, &str)], body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(256 + body.len());
    out.extend_from_slice(format!("HTTP/1.1 {status}\r\n").as_bytes());
    out.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
    out.extend_from_slice(b"Connection: close\r\n");
    for (k, v) in headers {
        out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body);
    out
}

fn build_head_response(headers: &[(&str, &str)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(b"HTTP/1.1 200 OK\r\nConnection: close\r\n");
    for (k, v) in headers {
        out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
    }
    out.extend_from_slice(b"\r\n");
    out
}

fn percent_decode(input: &str, plus_as_space: bool) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(if plus_as_space && bytes[i] == b'+' {
            b' '
        } else {
            bytes[i]
        });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn xml_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
