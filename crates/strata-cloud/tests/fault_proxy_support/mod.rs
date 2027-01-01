//! Loopback fault-injecting HTTP/1.1 reverse proxy for live cloud emulator tests.

mod http;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use self::http::{
    HttpRequest, forward_to_upstream, read_http_request, write_http_response,
    write_synthetic_status,
};

#[derive(Clone, Debug)]
pub enum ProxyFault {
    /// Forwards the request so the upstream emulator commits it, then drops the client TCP socket.
    DropAfterForward,
    /// Forwards the request so the upstream emulator commits it, then returns a synthetic HTTP error.
    ReplaceStatusAfterForward(u16),
    /// Returns a synthetic HTTP error without forwarding to upstream (tests retryable reads).
    ShortCircuitStatus(u16),
    /// Forwards the request, advertises full upstream Content-Length, then truncates the body & closes.
    TruncateBody(usize),
    /// Forwards the request, preserves `Content-Range`, but shortens both body and `Content-Length`.
    ShortRangeBody(usize),
}

#[derive(Clone, Debug)]
pub struct FaultRule {
    pub method: String,
    pub path_contains: String,
    pub fault: ProxyFault,
    pub remaining: usize,
}

struct ProxyState {
    upstream_addr: String,
    rules: Mutex<Vec<FaultRule>>,
    client_requests: AtomicUsize,
    upstream_requests: AtomicUsize,
}

/// Running loopback HTTP/1.1 proxy forwarding to a live cloud emulator.
pub struct EmulatorFaultProxy {
    port: u16,
    state: Arc<ProxyState>,
    task: JoinHandle<()>,
}

impl EmulatorFaultProxy {
    pub async fn start(upstream_addr: impl Into<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fault proxy");
        let port = listener.local_addr().expect("proxy addr").port();
        let state = Arc::new(ProxyState {
            upstream_addr: upstream_addr.into(),
            rules: Mutex::new(Vec::new()),
            client_requests: AtomicUsize::new(0),
            upstream_requests: AtomicUsize::new(0),
        });
        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let conn_state = Arc::clone(&accept_state);
                tokio::spawn(async move {
                    let _ = handle_connection(stream, conn_state).await;
                });
            }
        });
        Self { port, state, task }
    }

    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn set_rules(&self, rules: Vec<FaultRule>) {
        *self.state.rules.lock().expect("rules lock") = rules;
    }

    pub fn clear_rules(&self) {
        self.state.rules.lock().expect("rules lock").clear();
    }

    pub fn reset_counts(&self) {
        self.state.client_requests.store(0, Ordering::SeqCst);
        self.state.upstream_requests.store(0, Ordering::SeqCst);
    }

    #[must_use]
    pub fn client_requests(&self) -> usize {
        self.state.client_requests.load(Ordering::SeqCst)
    }

    #[must_use]
    pub fn upstream_requests(&self) -> usize {
        self.state.upstream_requests.load(Ordering::SeqCst)
    }
}

impl Drop for EmulatorFaultProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_connection(mut client: TcpStream, state: Arc<ProxyState>) -> std::io::Result<()> {
    let Some(req) = read_http_request(&mut client).await? else {
        return Ok(());
    };
    state.client_requests.fetch_add(1, Ordering::SeqCst);
    let fault = take_matching_fault(&state.rules, &req);

    if let Some(ProxyFault::ShortCircuitStatus(status)) = fault {
        return write_synthetic_status(&mut client, status).await;
    }

    state.upstream_requests.fetch_add(1, Ordering::SeqCst);
    let resp = forward_to_upstream(&state.upstream_addr, &req).await?;

    let is_head = req.method.eq_ignore_ascii_case("HEAD");
    match fault {
        Some(ProxyFault::DropAfterForward) => Ok(()),
        Some(ProxyFault::ReplaceStatusAfterForward(status)) => {
            write_synthetic_status(&mut client, status).await
        }
        Some(ProxyFault::TruncateBody(limit)) => {
            write_http_response(&mut client, &resp, is_head, Some(limit), false).await
        }
        Some(ProxyFault::ShortRangeBody(limit)) => {
            write_http_response(&mut client, &resp, is_head, Some(limit), true).await
        }
        Some(ProxyFault::ShortCircuitStatus(_)) | None => {
            write_http_response(&mut client, &resp, is_head, None, false).await
        }
    }
}

fn take_matching_fault(rules: &Mutex<Vec<FaultRule>>, req: &HttpRequest) -> Option<ProxyFault> {
    let mut guard = rules.lock().expect("rules lock");
    for rule in guard.iter_mut() {
        if rule.remaining > 0
            && rule.method.eq_ignore_ascii_case(&req.method)
            && req.target.contains(&rule.path_contains)
        {
            rule.remaining -= 1;
            return Some(rule.fault.clone());
        }
    }
    None
}
