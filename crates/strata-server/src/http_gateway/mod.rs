//! Connect / HTTP-JSON + Server-Sent Events (SSE) gateway and lightweight built-in web
//! document inspector for `strata-server`.
//!
//! Dispatches `POST /strata.v1.StrataData/<Method>` and `POST /strata.v1.StrataAdmin/<Method>`
//! directly against [`ServerContext`]'s live gRPC service implementations with CORS headers,
//! structured JSON error envelopes, `GET /healthz`, `GET /readyz`, `GET /metrics`,
//! `GET /v1/events` (SSE), and `GET /` (web inspector UI).

mod codec;
mod codec_parse;
mod error_codec;
mod inspector;
mod metrics;
mod rpc;
mod rpc_admin;
mod rpc_consume;
mod rpc_feed;
mod rpc_feed_collect;
mod rpc_ops;
mod rpc_query_ext;
mod rpc_range;
mod rpc_snapshot;
mod sse;
mod wire;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsAcceptor;

use crate::grpc::auth::mtls_subject_from_der;
use crate::grpc::{ServerContext, wait_for_shutdown};

use self::rpc_query_ext::serve_watch_sse;
use self::sse::{serve_sse_events, serve_subscribe_sse};
use self::wire::{
    HTTP_READ_TIMEOUT, HttpReadError, HttpRequest, read_http_request, write_cors_preflight,
    write_http_response,
};

/// Maximum cumulative HTTP-JSON response payload budget (`8 MiB`, matching `MAX_DATA_MESSAGE_BYTES`).
pub(super) const MAX_HTTP_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Maximum wall-clock execution time for a single unary HTTP-JSON RPC before returning `504`.
const HTTP_RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum number of concurrent HTTP/HTTPS connections admitted by the gateway.
const MAX_HTTP_CONNECTIONS: usize = 512;

/// Dedicated concurrency sub-quota for long-lived SSE streams so probes (`/healthz`, `/readyz`,
/// `/metrics`) and unary RPCs always retain headroom even under heavy SSE load.
const MAX_SSE_CONNECTIONS: usize = 128;

/// Maximum time allowed for a client TLS handshake before closing the socket.
const HTTP_TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum time [`HttpGatewayHandle::shutdown`] waits for in-flight HTTP connections to drain
/// before aborting remaining tasks so `Arc<ServerContext>` and journal locks are always released.
const HTTP_SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Backoff after a transient `listener.accept()` error so the gateway never exits permanently.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// Separated HTTP `Authorization` header and verified TLS client-certificate subject.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct HttpAuth<'a> {
    pub(super) auth_header: Option<&'a str>,
    pub(super) peer_cert: Option<&'a str>,
    pub(super) gateway_url: Option<&'a str>,
}

/// Handle to a running HTTP/JSON + Connect + SSE gateway bound to a [`ServerContext`].
pub struct HttpGatewayHandle {
    local_addr: SocketAddr,
    tls_enabled: bool,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl HttpGatewayHandle {
    /// Binds and starts the HTTP/JSON + SSE gateway on `listen_addr` (e.g. `"127.0.0.1:0"`).
    pub async fn start(listen_addr: &str, ctx: Arc<ServerContext>) -> Result<Self> {
        Self::start_with_tls(listen_addr, ctx, None).await
    }

    /// Binds and starts the HTTP/JSON + SSE gateway with optional TLS / mTLS (`TlsAcceptor`).
    pub async fn start_with_tls(
        listen_addr: &str,
        ctx: Arc<ServerContext>,
        tls: Option<TlsAcceptor>,
    ) -> Result<Self> {
        let listener = TcpListener::bind(listen_addr)
            .await
            .with_context(|| format!("bind HTTP gateway on {listen_addr}"))?;
        let local_addr = listener.local_addr().context("query HTTP local_addr")?;
        Ok(Self::start_bound_with_tls(listener, local_addr, ctx, tls))
    }

    /// Starts the gateway on an already-bound [`TcpListener`] (infallible once bound).
    pub(crate) fn start_bound_with_tls(
        listener: TcpListener,
        local_addr: SocketAddr,
        ctx: Arc<ServerContext>,
        tls: Option<TlsAcceptor>,
    ) -> Self {
        let tls_enabled = tls.is_some();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(run_accept_loop(listener, local_addr, ctx, tls, shutdown_rx));
        Self {
            local_addr,
            tls_enabled,
            shutdown_tx,
            task: Some(task),
        }
    }

    /// Returns the bound local socket address.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the `http://<addr>` or `https://<addr>` base URL for clients and browsers.
    #[must_use]
    pub fn base_url(&self) -> String {
        let scheme = if self.tls_enabled { "https" } else { "http" };
        format!("{scheme}://{}", self.local_addr)
    }

    /// Stops accepting new connections, drains/aborts active connection tasks within a strict
    /// bound so all `Arc<ServerContext>` clones are released, and waits for the gateway task.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for HttpGatewayHandle {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn run_accept_loop(
    listener: TcpListener,
    local_addr: SocketAddr,
    ctx: Arc<ServerContext>,
    tls: Option<TlsAcceptor>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let conn_limit = Arc::new(Semaphore::new(MAX_HTTP_CONNECTIONS));
    let sse_limit = Arc::new(Semaphore::new(MAX_SSE_CONNECTIONS));
    let mut connections: JoinSet<()> = JoinSet::new();
    let scheme = if tls.is_some() { "https" } else { "http" };
    let gateway_url: Arc<str> = Arc::from(rpc_admin::build_gateway_url(
        scheme,
        local_addr,
        &ctx.advertise_addr,
    ));

    loop {
        while connections.try_join_next().is_some() {}
        let permit = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            res = Arc::clone(&conn_limit).acquire_owned() => match res {
                Ok(p) => p,
                Err(_) => break,
            }
        };
        let accepted = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => break,
            res = listener.accept() => res,
        };
        let (stream, _) = match accepted {
            Ok(pair) => pair,
            Err(err) => {
                drop(permit);
                tracing::warn!(error = %err, "HTTP gateway accept error; backing off");
                tokio::select! {
                    biased;
                    () = wait_for_shutdown(&mut shutdown_rx) => break,
                    () = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => continue,
                }
            }
        };
        let conn_ctx = Arc::clone(&ctx);
        let conn_rx = shutdown_rx.clone();
        let conn_tls = tls.clone();
        let conn_sse = Arc::clone(&sse_limit);
        let conn_gateway_url = Arc::clone(&gateway_url);
        connections.spawn(async move {
            let _permit = permit;
            let _ = accept_and_serve(
                stream,
                conn_tls,
                conn_gateway_url,
                conn_ctx,
                conn_sse,
                conn_rx,
            )
            .await;
        });
    }

    drain_connection_tasks(&mut connections).await;
}

async fn drain_connection_tasks(connections: &mut JoinSet<()>) {
    let drain = async { while connections.join_next().await.is_some() {} };
    if tokio::time::timeout(HTTP_SHUTDOWN_DRAIN_TIMEOUT, drain)
        .await
        .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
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

    pub(super) fn html(body: &str) -> Self {
        Self {
            status: 200,
            reason: "OK",
            content_type: "text/html; charset=utf-8",
            extra_headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        }
    }
}

async fn accept_and_serve(
    stream: tokio::net::TcpStream,
    tls: Option<TlsAcceptor>,
    gateway_url: Arc<str>,
    ctx: Arc<ServerContext>,
    sse_limit: Arc<Semaphore>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    if let Some(acceptor) = tls {
        let tls_stream = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => return Ok(()),
            res = tokio::time::timeout(HTTP_TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)) => {
                match res {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => return Err(e.into()),
                    Err(_) => return Ok(()),
                }
            }
        };
        let mtls_subject = tls_stream
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|certs| certs.first())
            .map(|cert| mtls_subject_from_der(cert.as_ref()));
        handle_connection(
            tls_stream,
            mtls_subject,
            &gateway_url,
            ctx,
            sse_limit,
            shutdown_rx,
        )
        .await
    } else {
        handle_connection(stream, None, &gateway_url, ctx, sse_limit, shutdown_rx).await
    }
}

async fn read_request_with_shutdown<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<std::result::Result<HttpRequest, HttpReadError>> {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => None,
        res = tokio::time::timeout(HTTP_READ_TIMEOUT, read_http_request(reader)) => match res {
            Ok(Ok(Some(req))) => Some(Ok(req)),
            Ok(Ok(None)) | Err(_) => None,
            Ok(Err(err)) => Some(Err(err)),
        }
    }
}

async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    mtls_subject: Option<String>,
    gateway_url: &str,
    ctx: Arc<ServerContext>,
    sse_limit: Arc<Semaphore>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let mut reader = BufReader::new(stream);
    let req = match read_request_with_shutdown(&mut reader, &mut shutdown_rx).await {
        Some(Ok(req)) => req,
        None => return Ok(()),
        Some(Err(err)) => {
            let mut stream = reader.into_inner();
            let resp = HttpResponse::json(
                err.status,
                err.reason,
                &serde_json::json!({
                    "code": err.code,
                    "reason": "BAD_HTTP_REQUEST",
                    "message": err.message,
                }),
            );
            return write_http_response(
                &mut stream,
                &resp,
                &ctx.cors_allowed_origins,
                None,
                &mut shutdown_rx,
            )
            .await;
        }
    };
    let mut stream = reader.into_inner();
    let req_origin = req.origin_header.as_deref();
    let auth = HttpAuth {
        auth_header: req.auth_header.as_deref(),
        peer_cert: mtls_subject.as_deref(),
        gateway_url: Some(gateway_url),
    };

    if req.method == "OPTIONS" {
        return write_cors_preflight(
            &mut stream,
            &ctx.cors_allowed_origins,
            req_origin,
            &mut shutdown_rx,
        )
        .await;
    }
    if req.method == "POST" && !req.has_json_content_type() {
        return write_http_response(
            &mut stream,
            &HttpResponse::unsupported_media_type(),
            &ctx.cors_allowed_origins,
            req_origin,
            &mut shutdown_rx,
        )
        .await;
    }
    if let Some(res) =
        try_serve_sse_route(&mut stream, &ctx, &req, auth, &sse_limit, &mut shutdown_rx).await
    {
        return res;
    }

    let resp = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => return Ok(()),
        timed = tokio::time::timeout(HTTP_RPC_TIMEOUT, route_request(&ctx, &req, auth)) => {
            timed.unwrap_or_else(|_| HttpResponse::gateway_timeout())
        }
    };
    write_http_response(
        &mut stream,
        &resp,
        &ctx.cors_allowed_origins,
        req_origin,
        &mut shutdown_rx,
    )
    .await
}

async fn try_serve_sse_route<S: AsyncWrite + Unpin>(
    stream: &mut S,
    ctx: &Arc<ServerContext>,
    req: &HttpRequest,
    auth: HttpAuth<'_>,
    sse_limit: &Arc<Semaphore>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<Result<()>> {
    let path_only = req.path.split('?').next().unwrap_or(&req.path);
    let route = if req.method == "GET" && req.path.starts_with("/v1/events") {
        0
    } else if req.method == "POST"
        && path_only == "/strata.v1.StrataFeed/Subscribe"
        && req.wants_sse()
    {
        1
    } else if req.method == "POST" && path_only == "/strata.v1.StrataFeed/Watch" && req.wants_sse()
    {
        2
    } else {
        return None;
    };
    let req_origin = req.origin_header.as_deref();
    let Ok(_sse_permit) = Arc::clone(sse_limit).try_acquire_owned() else {
        return Some(
            write_sse_limit_exceeded(stream, &ctx.cors_allowed_origins, req_origin, shutdown_rx)
                .await,
        );
    };
    let res = match route {
        0 => serve_sse_events(stream, ctx, req, auth, shutdown_rx).await,
        1 => serve_subscribe_sse(stream, ctx, auth, req_origin, &req.body, shutdown_rx).await,
        _ => serve_watch_sse(stream, ctx, auth, req_origin, &req.body, shutdown_rx).await,
    };
    Some(res)
}

async fn write_sse_limit_exceeded<S: AsyncWrite + Unpin>(
    stream: &mut S,
    allowed_origins: &[String],
    request_origin: Option<&str>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<()> {
    let resp = HttpResponse::json(
        503,
        "Service Unavailable",
        &serde_json::json!({
            "code": "ResourceExhausted",
            "reason": "SSE_CONNECTION_LIMIT",
            "message": "maximum concurrent SSE stream limit reached",
        }),
    );
    write_http_response(stream, &resp, allowed_origins, request_origin, shutdown_rx).await
}

async fn route_request(
    ctx: &Arc<ServerContext>,
    req: &HttpRequest,
    auth: HttpAuth<'_>,
) -> HttpResponse {
    let path_only = req.path.split('?').next().unwrap_or(&req.path);
    match (req.method.as_str(), path_only) {
        ("GET", "/" | "/index.html") => inspector::handle_console(ctx),
        ("GET", "/favicon.ico") => inspector::handle_icon(ctx),
        ("GET", p) if p.starts_with("/assets/") => inspector::handle_static_asset(ctx, p),
        ("GET", "/v1/console/catalog") => inspector::handle_catalog(ctx, auth).await,
        ("GET", "/v1/console/cluster") => inspector::handle_cluster(ctx, auth).await,
        ("GET", "/healthz") => rpc::handle_healthz(ctx),
        ("HEAD", "/healthz") => head_only(rpc::handle_healthz(ctx)),
        ("GET", "/readyz") => metrics::handle_readyz(ctx),
        ("HEAD", "/readyz") => head_only(metrics::handle_readyz(ctx)),
        ("GET", "/metrics") => metrics::handle_metrics(ctx, auth).await,
        ("POST", path) => rpc::dispatch_connect_json(ctx, path, auth, &req.body).await,
        _ => HttpResponse::json(
            404,
            "Not Found",
            &serde_json::json!({
                "code": "NotFound",
                "reason": "ROUTE_NOT_FOUND",
                "message": format!("no route for {} {}", req.method, path_only)
            }),
        ),
    }
}

fn head_only(mut resp: HttpResponse) -> HttpResponse {
    resp.body.clear();
    resp
}
