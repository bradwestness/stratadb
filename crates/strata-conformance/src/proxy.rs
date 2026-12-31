//! Fault-injecting HTTP/1.1 reverse proxy for SDK conformance scenarios (`specs/conformance.md`).
//!
//! Rewrites `GetRouting` responses so returned node addresses route back through the
//! proxy, tracks request hits, and injects queued one-shot faults (`DropConnection`,
//! `DelayMs`, `InjectStatus`, `RewriteUnspecifiedEnum`).

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

const MAX_PROXY_BODY_BYTES: usize = 8 * 1024 * 1024;
const MAX_PROXY_HEADER_BYTES: usize = 64 * 1024;

/// One-shot fault action applied to the next matching proxied request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProxyFault {
    /// Immediately close the client TCP socket without sending a response.
    DropConnection,
    /// Delay forwarding the request to the upstream server by `delay_ms`.
    DelayMs(u64),
    /// Short-circuit the request with an injected HTTP status and Strata JSON error body.
    InjectStatus {
        http_status: u16,
        code: String,
        reason: String,
        retry_after_ms: Option<u64>,
    },
    /// Forward to upstream, then rewrite a JSON response field to `"UNSPECIFIED"` (`EX-05`).
    RewriteUnspecifiedEnum { field: String },
    /// Apply `fault` only when the request path contains `path_contains` (leaving it queued
    /// for later requests if another path arrives first, e.g. `GetRouting` before `Subscribe`).
    ForPath {
        path_contains: String,
        fault: Box<Self>,
    },
}

/// Recorded proxy observation metrics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProxyStats {
    pub total_requests: u64,
    pub faults_injected: u64,
    pub routing_rewrites: u64,
    pub last_path: Option<String>,
}

/// Control surface shared by HTTP ([`FaultProxy`]) and gRPC ([`crate::GrpcFaultProxy`])
/// fault-injecting reverse proxies.
pub trait FaultController: Send + Sync {
    /// Queues a one-shot fault for the next intercepted request.
    fn push_fault(&self, fault: ProxyFault);
    /// Clears all queued faults.
    fn clear_faults(&self);
    /// Returns a snapshot of observed proxy request and fault counts.
    fn stats(&self) -> ProxyStats;
}

/// Shared thread-safe fault queue and request counters reused by HTTP and gRPC proxies.
#[derive(Default)]
pub(crate) struct SharedFaultState {
    faults: Mutex<VecDeque<ProxyFault>>,
    stats: Mutex<ProxyStats>,
}

impl SharedFaultState {
    pub(crate) fn push_fault(&self, fault: ProxyFault) {
        self.faults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push_back(fault);
    }

    pub(crate) fn clear_faults(&self) {
        self.faults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    pub(crate) fn pop_fault_for(&self, path: &str) -> Option<ProxyFault> {
        let mut queue = self
            .faults
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let idx = queue.iter().position(|f| match f {
            ProxyFault::ForPath { path_contains, .. } => path.contains(path_contains.as_str()),
            _ => true,
        })?;
        match queue.remove(idx)? {
            ProxyFault::ForPath { fault, .. } => Some(*fault),
            other => Some(other),
        }
    }

    pub(crate) fn record_request(&self, path: &str) {
        let mut s = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s.total_requests = s.total_requests.saturating_add(1);
        s.last_path = Some(path.to_owned());
    }

    pub(crate) fn record_fault(&self) {
        let mut s = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s.faults_injected = s.faults_injected.saturating_add(1);
    }

    pub(crate) fn record_routing_rewrite(&self) {
        let mut s = self
            .stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        s.routing_rewrites = s.routing_rewrites.saturating_add(1);
    }

    pub(crate) fn stats(&self) -> ProxyStats {
        self.stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

struct ProxyState {
    upstream: SocketAddr,
    proxy_addr: SocketAddr,
    shared: SharedFaultState,
}

impl ProxyState {
    fn pop_fault_for(&self, path: &str) -> Option<ProxyFault> {
        self.shared.pop_fault_for(path)
    }

    fn record_request(&self, path: &str) {
        self.shared.record_request(path);
    }

    fn record_fault(&self) {
        self.shared.record_fault();
    }

    fn record_routing_rewrite(&self) {
        self.shared.record_routing_rewrite();
    }
}

/// Running fault-injecting reverse proxy handle.
pub struct FaultProxy {
    state: Arc<ProxyState>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl FaultProxy {
    /// Starts a reverse proxy on `127.0.0.1:0` forwarding to `upstream`.
    pub async fn start(upstream: SocketAddr) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind fault proxy listener")?;
        let proxy_addr = listener.local_addr().context("query proxy local_addr")?;
        let state = Arc::new(ProxyState {
            upstream,
            proxy_addr,
            shared: SharedFaultState::default(),
        });
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let loop_state = Arc::clone(&state);

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown_rx.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let st = Arc::clone(&loop_state);
                        tokio::spawn(async move {
                            let _ = handle_client(stream, st).await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            state,
            shutdown_tx,
            task: Some(task),
        })
    }

    /// Returns the bound proxy socket address.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.state.proxy_addr
    }

    /// Returns the `http://<addr>` base URL of the proxy.
    #[must_use]
    pub fn base_url(&self) -> String {
        format!("http://{}", self.state.proxy_addr)
    }

    /// Queues a one-shot fault for the next intercepted request.
    pub fn push_fault(&self, fault: ProxyFault) {
        self.state.shared.push_fault(fault);
    }

    /// Clears all queued faults.
    pub fn clear_faults(&self) {
        self.state.shared.clear_faults();
    }

    /// Returns a snapshot of observed proxy request and fault counts.
    #[must_use]
    pub fn stats(&self) -> ProxyStats {
        self.state.shared.stats()
    }

    /// Stops accepting connections and waits for the proxy accept loop to exit.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl FaultController for FaultProxy {
    fn push_fault(&self, fault: ProxyFault) {
        Self::push_fault(self, fault);
    }

    fn clear_faults(&self) {
        Self::clear_faults(self);
    }

    fn stats(&self) -> ProxyStats {
        Self::stats(self)
    }
}

struct RawHttpMessage {
    first_line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

async fn handle_client(stream: TcpStream, state: Arc<ProxyState>) -> Result<()> {
    let mut reader = BufReader::new(stream);
    let Some(req) = read_http_message(&mut reader).await? else {
        return Ok(());
    };
    let mut client = reader.into_inner();
    let path = req
        .first_line
        .split_whitespace()
        .nth(1)
        .unwrap_or("/")
        .to_owned();
    state.record_request(&path);

    let fault = state.pop_fault_for(&path);
    let mut rewrite_field = None;
    if let Some(active) = fault {
        state.record_fault();
        match active {
            ProxyFault::DropConnection => return Ok(()),
            ProxyFault::DelayMs(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
            ProxyFault::InjectStatus {
                http_status,
                code,
                reason,
                retry_after_ms,
            } => {
                return write_injected_error(
                    &mut client,
                    http_status,
                    &code,
                    &reason,
                    retry_after_ms,
                )
                .await;
            }
            ProxyFault::RewriteUnspecifiedEnum { field } => {
                rewrite_field = Some(field);
            }
            ProxyFault::ForPath { .. } => {}
        }
    }

    let mut resp = forward_to_upstream(state.upstream, &req).await?;
    if path == "/strata.v1.StrataAdmin/GetRouting" {
        rewrite_routing_body(&mut resp.body, state.proxy_addr, &state);
    }
    if let Some(field) = rewrite_field {
        rewrite_unspecified_field(&mut resp.body, &field);
    }
    write_http_message(&mut client, &resp).await
}

async fn forward_to_upstream(upstream: SocketAddr, req: &RawHttpMessage) -> Result<RawHttpMessage> {
    let mut stream = TcpStream::connect(upstream)
        .await
        .with_context(|| format!("connect upstream {upstream}"))?;
    write_http_message(&mut stream, req).await?;
    let mut reader = BufReader::new(stream);
    read_http_message(&mut reader)
        .await?
        .context("upstream closed connection without response")
}

async fn read_http_message(reader: &mut BufReader<TcpStream>) -> Result<Option<RawHttpMessage>> {
    let mut first_line = String::new();
    let n = reader.read_line(&mut first_line).await?;
    if n == 0 {
        return Ok(None);
    }
    let first_line = first_line.trim_end_matches(['\r', '\n']).to_owned();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    let mut total_hdr = first_line.len();
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line).await?;
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        total_hdr = total_hdr.saturating_add(read);
        if total_hdr > MAX_PROXY_HEADER_BYTES {
            anyhow::bail!("HTTP header exceeds {MAX_PROXY_HEADER_BYTES} bytes");
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_owned();
            let val = v.trim().to_owned();
            if key.eq_ignore_ascii_case("content-length") {
                content_length = val.parse::<usize>().unwrap_or(0);
            }
            headers.push((key, val));
        }
    }
    if content_length > MAX_PROXY_BODY_BYTES {
        anyhow::bail!("HTTP body exceeds {MAX_PROXY_BODY_BYTES} bytes");
    }
    let mut body = vec![0_u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body).await?;
    }
    Ok(Some(RawHttpMessage {
        first_line,
        headers,
        body,
    }))
}

async fn write_http_message(stream: &mut TcpStream, msg: &RawHttpMessage) -> Result<()> {
    let mut head = format!("{}\r\n", msg.first_line);
    for (k, v) in &msg.headers {
        if k.eq_ignore_ascii_case("content-length") || k.eq_ignore_ascii_case("connection") {
            continue;
        }
        head.push_str(k);
        head.push_str(": ");
        head.push_str(v);
        head.push_str("\r\n");
    }
    let _ = write!(head, "Content-Length: {}\r\n", msg.body.len());
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&msg.body).await?;
    stream.flush().await?;
    Ok(())
}

async fn write_injected_error(
    stream: &mut TcpStream,
    http_status: u16,
    code: &str,
    reason: &str,
    retry_after_ms: Option<u64>,
) -> Result<()> {
    let mut meta = serde_json::Map::new();
    if let Some(ms) = retry_after_ms {
        meta.insert("retry_after_ms".to_owned(), Value::String(ms.to_string()));
    }
    let body = serde_json::to_vec(&json!({
        "code": code,
        "reason": reason,
        "message": format!("proxy injected {code}/{reason}"),
        "metadata": meta,
    }))?;
    let header = format!(
        "HTTP/1.1 {http_status} Injected\r\n\
         Content-Type: application/json; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.flush().await?;
    Ok(())
}

fn rewrite_routing_body(body: &mut Vec<u8>, proxy_addr: SocketAddr, state: &ProxyState) {
    let Ok(mut val) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let proxy_url = format!("http://{proxy_addr}");
    if let Some(parts) = val.get_mut("partitions").and_then(Value::as_array_mut) {
        for part in parts {
            if let Some(obj) = part.as_object_mut() {
                obj.insert("owner_addr".to_owned(), Value::String(proxy_url.clone()));
                if let Some(reps) = obj.get_mut("replica_addrs").and_then(Value::as_array_mut) {
                    for rep in reps {
                        *rep = Value::String(proxy_url.clone());
                    }
                }
            }
        }
        if let Ok(encoded) = serde_json::to_vec(&val) {
            *body = encoded;
            state.record_routing_rewrite();
        }
    }
}

fn rewrite_unspecified_field(body: &mut Vec<u8>, field: &str) {
    let Ok(mut val) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    if let Some(obj) = val.as_object_mut() {
        obj.insert(field.to_owned(), Value::String("UNSPECIFIED".to_owned()));
        if let Ok(encoded) = serde_json::to_vec(&val) {
            *body = encoded;
        }
    }
}
