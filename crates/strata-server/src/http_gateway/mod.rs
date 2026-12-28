//! Connect / HTTP-JSON + Server-Sent Events (SSE) gateway and lightweight built-in web
//! document inspector for `strata-server`.
//!
//! Dispatches `POST /strata.v1.StrataData/<Method>` and `POST /strata.v1.StrataAdmin/<Method>`
//! directly against [`ServerContext`]'s live gRPC service implementations with CORS headers,
//! structured JSON error envelopes, `GET /healthz`, `GET /v1/events` (SSE), and `GET /`
//! (web inspector UI).

mod codec;
mod inspector;
mod rpc;
mod rpc_admin;
mod rpc_feed;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::grpc::ServerContext;

/// Maximum accepted HTTP request body size (`4 MiB`).
const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;

/// Maximum accepted HTTP request header section bytes (`32 KiB`).
const MAX_HTTP_HEADER_BYTES: usize = 32 * 1024;

/// Handle to a running HTTP/JSON + Connect + SSE gateway bound to a [`ServerContext`].
pub struct HttpGatewayHandle {
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl HttpGatewayHandle {
    /// Binds and starts the HTTP/JSON + SSE gateway on `listen_addr` (e.g. `"127.0.0.1:0"`).
    pub async fn start(listen_addr: &str, ctx: Arc<ServerContext>) -> Result<Self> {
        let listener = TcpListener::bind(listen_addr)
            .await
            .with_context(|| format!("bind HTTP gateway on {listen_addr}"))?;
        let local_addr = listener.local_addr().context("query HTTP local_addr")?;
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let conn_ctx = Arc::clone(&ctx);
                        let conn_rx = shutdown_rx.clone();
                        tokio::spawn(async move {
                            let _ = handle_connection(stream, conn_ctx, conn_rx).await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            shutdown_tx,
            task: Some(task),
        })
    }

    /// Returns the bound local socket address.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the `http://<addr>` base URL for clients and browsers.
    #[must_use]
    pub fn base_url(&self) -> String {
        format!("http://{}", self.local_addr)
    }

    /// Stops accepting new connections and waits for the gateway task to exit.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

struct HttpRequest {
    method: String,
    path: String,
    auth_header: Option<String>,
    body: Vec<u8>,
}

pub(super) struct HttpResponse {
    pub(super) status: u16,
    pub(super) reason: &'static str,
    pub(super) content_type: &'static str,
    pub(super) extra_headers: Vec<(String, String)>,
    pub(super) body: Vec<u8>,
}

impl HttpResponse {
    pub(super) fn json(status: u16, reason: &'static str, value: &serde_json::Value) -> Self {
        Self::json_with_headers(status, reason, value, Vec::new())
    }

    pub(super) fn json_with_headers(
        status: u16,
        reason: &'static str,
        value: &serde_json::Value,
        extra_headers: Vec<(String, String)>,
    ) -> Self {
        Self {
            status,
            reason,
            content_type: "application/json; charset=utf-8",
            extra_headers,
            body: serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec()),
        }
    }

    pub(super) fn html(body: &'static str) -> Self {
        Self {
            status: 200,
            reason: "OK",
            content_type: "text/html; charset=utf-8",
            extra_headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        }
    }
}

async fn handle_connection(
    stream: TcpStream,
    ctx: Arc<ServerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let mut reader = BufReader::new(stream);
    let req =
        match tokio::time::timeout(Duration::from_secs(10), read_http_request(&mut reader)).await {
            Ok(Ok(Some(req))) => req,
            Ok(Ok(None)) | Err(_) => return Ok(()),
            Ok(Err(msg)) => {
                let mut stream = reader.into_inner();
                let resp = HttpResponse::json(
                    400,
                    "Bad Request",
                    &serde_json::json!({
                        "code": "INVALID_ARGUMENT",
                        "reason": "BAD_HTTP_REQUEST",
                        "message": msg,
                    }),
                );
                write_http_response(&mut stream, &resp).await?;
                return Ok(());
            }
        };
    let mut stream = reader.into_inner();

    if req.method == "OPTIONS" {
        write_cors_preflight(&mut stream).await?;
        return Ok(());
    }
    if req.method == "GET" && req.path.starts_with("/v1/events") {
        if let Err(status) = ctx
            .authorize_http_header(
                req.auth_header.as_deref(),
                &ctx.namespace,
                Some(&ctx.keyspace),
                strata_node::security::AccessLevel::Read,
            )
            .await
        {
            let resp = codec::status_to_http(&status);
            write_http_response(&mut stream, &resp).await?;
            return Ok(());
        }
        serve_sse_events(&mut stream, &ctx, &mut shutdown_rx).await?;
        return Ok(());
    }

    let resp = route_request(&ctx, &req).await;
    write_http_response(&mut stream, &resp).await
}

async fn route_request(ctx: &Arc<ServerContext>, req: &HttpRequest) -> HttpResponse {
    let path_only = req.path.split('?').next().unwrap_or(&req.path);
    match (req.method.as_str(), path_only) {
        ("GET", "/" | "/index.html") => HttpResponse::html(inspector::INSPECTOR_HTML),
        ("GET", "/healthz") => rpc::handle_healthz(ctx),
        ("POST", path) => {
            rpc::dispatch_connect_json(ctx, path, req.auth_header.as_deref(), &req.body).await
        }
        _ => HttpResponse::json(
            404,
            "Not Found",
            &serde_json::json!({
                "code": "NOT_FOUND",
                "reason": "ROUTE_NOT_FOUND",
                "message": format!("no route for {} {}", req.method, path_only)
            }),
        ),
    }
}

async fn read_line_bounded(
    reader: &mut BufReader<TcpStream>,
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

async fn read_http_request(
    reader: &mut BufReader<TcpStream>,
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
    let mut body = vec![0_u8; body_len];
    if body_len > 0 {
        reader
            .read_exact(&mut body)
            .await
            .map_err(|e| format!("incomplete HTTP body: {e}"))?;
    }
    Ok(Some(HttpRequest {
        method,
        path,
        auth_header,
        body,
    }))
}

async fn write_cors_preflight(stream: &mut TcpStream) -> Result<()> {
    let raw = concat!(
        "HTTP/1.1 204 No Content\r\n",
        "Access-Control-Allow-Origin: *\r\n",
        "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n",
        "Access-Control-Allow-Headers: Content-Type, Authorization, Connect-Protocol-Version, X-Grpc-Web\r\n",
        "Content-Length: 0\r\n",
        "Connection: close\r\n\r\n"
    );
    stream.write_all(raw.as_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

async fn write_http_response(stream: &mut TcpStream, resp: &HttpResponse) -> Result<()> {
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
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(&resp.body).await?;
    stream.flush().await?;
    Ok(())
}

async fn serve_sse_events(
    stream: &mut TcpStream,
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
    stream.write_all(header.as_bytes()).await?;
    let payload = serde_json::json!({
        "node_id": ctx.node_id,
        "zone": ctx.zone,
        "partition_id": ctx.partition_id,
        "ready": ctx.is_ready(),
    });
    let frame = format!("event: heartbeat\ndata: {payload}\n\n");
    stream.write_all(frame.as_bytes()).await?;
    stream.flush().await?;

    // Wait briefly for shutdown or close cleanly so SSE clients receive the initial event.
    let _ = tokio::time::timeout(Duration::from_millis(50), shutdown_rx.changed()).await;
    Ok(())
}
