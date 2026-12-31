//! Dedicated single-thread HTTP/TLS transport worker for cloud KMS adapters.
//!
//! Enforces HTTPS by default (unless `allow_http = true`), disables redirects, bounds responses
//! to 64 KiB, and runs `reqwest::Client` on a dedicated `current_thread` Tokio worker so
//! synchronous [`strata_node::security::KeyManagementService`] calls never panic or starve
//! callers running inside another Tokio runtime.

use std::sync::{Mutex, Once, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

static CRYPTO_PROVIDER_INIT: Once = Once::new();

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use url::Url;

use crate::KmsError;

/// Default outbound HTTP request timeout for KMS API calls (10 seconds).
pub const DEFAULT_KMS_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum response payload read from any KMS API endpoint (64 KiB).
const MAX_KMS_RESPONSE_BYTES: usize = 64 * 1024;

/// Maximum truncated provider error body included in diagnostics (256 bytes).
const MAX_ERROR_SNIPPET_BYTES: usize = 256;

struct HttpRequestMsg {
    url: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    reply: mpsc::SyncSender<Result<HttpResponseData, KmsError>>,
}

/// Bounded HTTP response returned by [`KmsHttpClient::post_json`].
pub(crate) struct HttpResponseData {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
}

/// Validates a KMS endpoint URL, requiring `https://` unless `allow_http` is enabled.
pub(crate) fn validate_kms_endpoint(raw: &str, allow_http: bool) -> Result<Url, KmsError> {
    let url = Url::parse(raw)
        .map_err(|e| KmsError::Config(format!("invalid KMS endpoint URL {raw:?}: {e}")))?;
    match url.scheme() {
        "https" => {}
        "http" if allow_http => {}
        other => {
            return Err(KmsError::Config(format!(
                "KMS endpoint scheme {other:?} requires HTTPS (set allow_http = true only for local emulators)"
            )));
        }
    }
    if url.host_str().is_none() {
        return Err(KmsError::Config(format!(
            "KMS endpoint URL {raw:?} is missing a host"
        )));
    }
    Ok(url)
}

/// Validates a path segment or resource path against query/fragment/traversal injection.
#[cfg(any(feature = "gcp", feature = "azure", feature = "vault"))]
pub(crate) fn validate_key_resource_path(value: &str, label: &str) -> Result<(), KmsError> {
    if value.trim().is_empty() {
        return Err(KmsError::Config(format!("{label} must be non-empty")));
    }
    if value.contains("..")
        || value.contains('?')
        || value.contains('#')
        || value.contains('\\')
        || value.bytes().any(|b| b.is_ascii_control() || b == b' ')
    {
        return Err(KmsError::Config(format!(
            "{label} contains disallowed path characters"
        )));
    }
    Ok(())
}

/// Thread-safe synchronous HTTP client backed by a dedicated single-thread Tokio worker.
pub(crate) struct KmsHttpClient {
    tx: Mutex<Option<mpsc::Sender<HttpRequestMsg>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl KmsHttpClient {
    /// Starts the dedicated KMS HTTP transport worker with `timeout`.
    pub(crate) fn new(timeout: Duration) -> Result<Self, KmsError> {
        CRYPTO_PROVIDER_INIT.call_once(|| {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
        });
        let (tx, rx) = mpsc::channel::<HttpRequestMsg>();
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        let worker = thread::Builder::new()
            .name("strata-kms-http".to_owned())
            .spawn(move || run_http_worker(timeout, &rx, &init_tx))
            .map_err(|e| KmsError::Transport(format!("spawn KMS HTTP worker: {e}")))?;

        match init_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                tx: Mutex::new(Some(tx)),
                worker: Mutex::new(Some(worker)),
            }),
            Ok(Err(msg)) => {
                let _ = worker.join();
                Err(KmsError::Transport(msg))
            }
            Err(_) => {
                let _ = worker.join();
                Err(KmsError::Transport(
                    "KMS HTTP worker exited before initialization".to_owned(),
                ))
            }
        }
    }

    /// Sends a bounded HTTP POST request and returns `(status, body)` with strict size caps.
    pub(crate) fn post_bytes(
        &self,
        url: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    ) -> Result<HttpResponseData, KmsError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        let msg = HttpRequestMsg {
            url,
            headers,
            body,
            reply: reply_tx,
        };
        {
            let guard = self
                .tx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(sender) = guard.as_ref() else {
                return Err(KmsError::Transport("KMS HTTP worker shut down".to_owned()));
            };
            sender
                .send(msg)
                .map_err(|_| KmsError::Transport("KMS HTTP worker channel closed".to_owned()))?;
        }
        reply_rx
            .recv()
            .map_err(|_| KmsError::Transport("KMS HTTP worker dropped response".to_owned()))?
    }
}

impl Drop for KmsHttpClient {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.tx.lock() {
            let _ = guard.take();
        }
        if let Ok(mut guard) = self.worker.lock()
            && let Some(handle) = guard.take()
        {
            let _ = handle.join();
        }
    }
}

/// Formats a sanitized provider HTTP error (truncating body to prevent log/secret floods).
#[must_use]
pub(crate) fn provider_http_error(status: u16, body: &[u8]) -> KmsError {
    let snippet_len = body.len().min(MAX_ERROR_SNIPPET_BYTES);
    let snippet = String::from_utf8_lossy(&body[..snippet_len])
        .replace(['\r', '\n'], " ")
        .trim()
        .to_owned();
    KmsError::Provider {
        status,
        message: if snippet.is_empty() {
            "empty error response".to_owned()
        } else {
            snippet
        },
    }
}

fn run_http_worker(
    timeout: Duration,
    rx: &mpsc::Receiver<HttpRequestMsg>,
    init_tx: &mpsc::SyncSender<Result<(), String>>,
) {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            let _ = init_tx.send(Err(format!("build KMS tokio runtime: {err}")));
            return;
        }
    };
    let client = match reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(c) => c,
        Err(err) => {
            let _ = init_tx.send(Err(format!("build KMS reqwest client: {err}")));
            return;
        }
    };
    let _ = init_tx.send(Ok(()));

    while let Ok(req) = rx.recv() {
        let res = rt.block_on(execute_post(&client, req.url, req.headers, req.body));
        let _ = req.reply.send(res);
    }
}

async fn execute_post(
    client: &reqwest::Client,
    url: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
) -> Result<HttpResponseData, KmsError> {
    let mut header_map = HeaderMap::new();
    for (k, v) in headers {
        let name = HeaderName::from_bytes(k.as_bytes())
            .map_err(|e| KmsError::Config(format!("invalid HTTP header {k:?}: {e}")))?;
        let val = HeaderValue::from_str(&v)
            .map_err(|e| KmsError::Config(format!("invalid header value for {k:?}: {e}")))?;
        header_map.insert(name, val);
    }

    let mut resp = client
        .post(&url)
        .headers(header_map)
        .body(body)
        .send()
        .await
        .map_err(|e| KmsError::Transport(format!("HTTP POST failed: {e}")))?;
    let status = resp.status().as_u16();
    let mut buf = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| KmsError::Transport(format!("read KMS HTTP body: {e}")))?
    {
        if buf.len().saturating_add(chunk.len()) > MAX_KMS_RESPONSE_BYTES {
            return Err(KmsError::Response(format!(
                "KMS response exceeds {MAX_KMS_RESPONSE_BYTES} bytes"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(HttpResponseData { status, body: buf })
}
