//! Dedicated concurrent HTTP/TLS transport worker for cloud KMS adapters and credential refreshers.
//!
//! Enforces HTTPS by default (unless `allow_http = true`), disables redirects, bounds responses
//! to 64 KiB, runs up to 32 concurrent outbound HTTP calls on a dedicated Tokio worker so
//! synchronous [`strata_node::security::KeyManagementService`] calls never deadlock or serialize,
//! and retries transient transport / HTTP `429` / `5xx` responses with bounded backoff.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, Once, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tokio::sync::{Semaphore, mpsc as tokio_mpsc};
use url::Url;

use crate::KmsError;

static CRYPTO_PROVIDER_INIT: Once = Once::new();

/// Default outbound HTTP request timeout for KMS API calls (10 seconds).
pub const DEFAULT_KMS_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum response payload read from any KMS API endpoint (64 KiB).
const MAX_KMS_RESPONSE_BYTES: usize = 64 * 1024;

/// Maximum truncated provider error body included in diagnostics (256 bytes).
const MAX_ERROR_SNIPPET_BYTES: usize = 256;

/// Maximum concurrent in-flight outbound HTTP calls per [`KmsHttpClient`].
const MAX_CONCURRENT_REQUESTS: usize = 32;

/// Maximum attempts per outbound HTTP request on transient errors (`1` initial + `2` retries).
const MAX_ATTEMPTS: usize = 3;

/// Base backoff duration for transient HTTP retries (`50 ms`, doubling per attempt).
const RETRY_BASE_DELAY: Duration = Duration::from_millis(50);

/// Maximum Retry-After / backoff cap per retry attempt (`2 s`).
const MAX_RETRY_DELAY: Duration = Duration::from_secs(2);

/// Outbound HTTP method supported by [`KmsHttpClient`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HttpMethod {
    Get,
    Post,
    Put,
}

struct HttpRequestMsg {
    method: HttpMethod,
    url: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    reply: mpsc::SyncSender<Result<HttpResponseData, KmsError>>,
}

/// Bounded HTTP response returned by [`KmsHttpClient`].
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
    if url.host_str().is_none() || !url.username().is_empty() || url.password().is_some() {
        return Err(KmsError::Config(format!(
            "KMS endpoint URL {raw:?} must have a host and no userinfo"
        )));
    }
    Ok(url)
}

/// Validates a cloud credential/metadata endpoint URL, requiring either `https://` or `http://`
/// strictly to loopback (`localhost`, `127.0.0.1`, `::1`) or an explicitly allowlisted link-local
/// metadata host (e.g. `169.254.169.254`, `169.254.170.2`, `metadata.google.internal`).
#[cfg(any(feature = "aws", feature = "gcp", feature = "azure"))]
pub(crate) fn validate_metadata_url(
    raw: &str,
    allowed_http_hosts: &[&str],
    label: &str,
) -> Result<Url, KmsError> {
    let url = Url::parse(raw)
        .map_err(|e| KmsError::Credentials(format!("invalid {label} URL {raw:?}: {e}")))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(KmsError::Credentials(format!(
            "{label} URL must not contain userinfo"
        )));
    }
    let host = url
        .host_str()
        .ok_or_else(|| KmsError::Credentials(format!("{label} URL is missing a host")))?;
    match url.scheme() {
        "https" => Ok(url),
        "http" => {
            let trimmed = host.trim_start_matches('[').trim_end_matches(']');
            let is_loopback = trimmed.eq_ignore_ascii_case("localhost")
                || trimmed
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            let is_allowed = allowed_http_hosts
                .iter()
                .any(|h| trimmed.eq_ignore_ascii_case(h));
            if is_loopback || is_allowed {
                Ok(url)
            } else {
                Err(KmsError::Credentials(format!(
                    "{label} refuses plaintext http:// to untrusted host {host:?}"
                )))
            }
        }
        other => Err(KmsError::Credentials(format!(
            "{label} uses unsupported scheme {other:?}"
        ))),
    }
}

/// Verifies `key_id` against an optional configured allowlist before issuing any KMS decrypt call.
pub(crate) fn check_allowed_decrypt_key_id(
    allowed: &BTreeSet<String>,
    key_id: &str,
    provider: &str,
) -> Result<(), KmsError> {
    if !allowed.is_empty() && !allowed.contains(key_id) {
        return Err(KmsError::Config(format!(
            "{provider} decrypt key_id {key_id:?} is not in allowed_decrypt_key_ids"
        )));
    }
    Ok(())
}

#[cfg(any(feature = "gcp", feature = "azure", feature = "vault"))]
fn is_valid_kms_segment(seg: &str) -> bool {
    !seg.is_empty()
        && seg.len() <= 128
        && seg != "."
        && seg != ".."
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Validates a GCP Cloud KMS resource path strictly matching
/// `projects/{project}/locations/{location}/keyRings/{ring}/cryptoKeys/{key}`.
#[cfg(feature = "gcp")]
pub(crate) fn validate_gcp_key_resource(key_id: &str) -> Result<(), KmsError> {
    let parts: Vec<&str> = key_id.split('/').collect();
    if parts.len() != 8
        || parts[0] != "projects"
        || parts[2] != "locations"
        || parts[4] != "keyRings"
        || parts[6] != "cryptoKeys"
        || !is_valid_kms_segment(parts[1])
        || !is_valid_kms_segment(parts[3])
        || !is_valid_kms_segment(parts[5])
        || !is_valid_kms_segment(parts[7])
    {
        return Err(KmsError::Config(
            "GCP KMS key_id must match projects/{project}/locations/{location}/keyRings/{ring}/cryptoKeys/{key}".to_owned(),
        ));
    }
    Ok(())
}

/// Validates an Azure Key Vault key identifier (`{key_name}` or `{key_name}/{key_version}`).
#[cfg(feature = "azure")]
pub(crate) fn validate_azure_key_id(key_id: &str) -> Result<(), KmsError> {
    let parts: Vec<&str> = key_id.split('/').collect();
    if !(1..=2).contains(&parts.len()) || !parts.iter().all(|s| is_valid_kms_segment(s)) {
        return Err(KmsError::Config(
            "Azure Key Vault key_id must match {key_name} or {key_name}/{key_version}".to_owned(),
        ));
    }
    Ok(())
}

/// Validates a `HashiCorp` Vault Transit mount path (1..=4 safe segments).
#[cfg(feature = "vault")]
pub(crate) fn validate_vault_mount(mount: &str) -> Result<(), KmsError> {
    let parts: Vec<&str> = mount.split('/').collect();
    if !(1..=4).contains(&parts.len()) || !parts.iter().all(|s| is_valid_kms_segment(s)) {
        return Err(KmsError::Config(
            "Vault transit mount contains disallowed path characters".to_owned(),
        ));
    }
    Ok(())
}

/// Validates a `HashiCorp` Vault Transit single-segment key name.
#[cfg(feature = "vault")]
pub(crate) fn validate_vault_key_id(key_id: &str) -> Result<(), KmsError> {
    if !is_valid_kms_segment(key_id) {
        return Err(KmsError::Config(
            "Vault transit key_id must be a single safe key segment".to_owned(),
        ));
    }
    Ok(())
}

/// Thread-safe synchronous HTTP client backed by a dedicated concurrent Tokio worker.
pub(crate) struct KmsHttpClient {
    tx: Mutex<Option<tokio_mpsc::UnboundedSender<HttpRequestMsg>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl KmsHttpClient {
    /// Starts the dedicated KMS HTTP transport worker with `timeout`.
    pub(crate) fn new(timeout: Duration) -> Result<Self, KmsError> {
        Self::new_inner(timeout, false)
    }

    /// Creates a client that bypasses environment proxies (`no_proxy()`) for local/link-local
    /// cloud metadata and credential endpoints so `HTTP_PROXY` cannot hijack IMDS/ECS/GCE tokens.
    #[cfg(any(feature = "aws", feature = "gcp", feature = "azure"))]
    pub(crate) fn new_no_proxy(timeout: Duration) -> Result<Self, KmsError> {
        Self::new_inner(timeout, true)
    }

    fn new_inner(timeout: Duration, no_proxy: bool) -> Result<Self, KmsError> {
        CRYPTO_PROVIDER_INIT.call_once(|| {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
        });
        let (tx, rx) = tokio_mpsc::unbounded_channel::<HttpRequestMsg>();
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<(), String>>(1);

        let worker = thread::Builder::new()
            .name("strata-kms-http".to_owned())
            .spawn(move || run_http_worker(timeout, no_proxy, rx, &init_tx))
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

    /// Sends a bounded HTTP POST request and returns `(status, body)` with retries on `429`/`5xx`.
    pub(crate) fn post_bytes(
        &self,
        url: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    ) -> Result<HttpResponseData, KmsError> {
        self.request_bytes(HttpMethod::Post, url, headers, body)
    }

    /// Sends a bounded HTTP GET/POST/PUT request with automatic retries on transient failures.
    pub(crate) fn request_bytes(
        &self,
        method: HttpMethod,
        url: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    ) -> Result<HttpResponseData, KmsError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        let msg = HttpRequestMsg {
            method,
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
    no_proxy: bool,
    mut rx: tokio_mpsc::UnboundedReceiver<HttpRequestMsg>,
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
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if no_proxy {
        builder = builder.no_proxy();
    }
    let client = match builder.build() {
        Ok(c) => c,
        Err(err) => {
            let _ = init_tx.send(Err(format!("build KMS reqwest client: {err}")));
            return;
        }
    };
    let _ = init_tx.send(Ok(()));

    let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS));
    rt.block_on(async move {
        while let Some(req) = rx.recv().await {
            let client = client.clone();
            let sem = Arc::clone(&sem);
            tokio::spawn(async move {
                let res = match sem.acquire_owned().await {
                    Ok(_permit) => {
                        execute_with_retries(&client, req.method, &req.url, &req.headers, &req.body)
                            .await
                    }
                    Err(_) => Err(KmsError::Transport("KMS HTTP worker shut down".to_owned())),
                };
                let _ = req.reply.send(res);
            });
        }
    });
}

fn build_header_map(headers: &[(String, String)]) -> Result<HeaderMap, KmsError> {
    let mut header_map = HeaderMap::new();
    for (k, v) in headers {
        let name = HeaderName::from_bytes(k.as_bytes())
            .map_err(|e| KmsError::Config(format!("invalid HTTP header {k:?}: {e}")))?;
        let val = HeaderValue::from_str(v)
            .map_err(|e| KmsError::Config(format!("invalid header value for {k:?}: {e}")))?;
        header_map.insert(name, val);
    }
    Ok(header_map)
}

const fn is_retryable_status(status: u16) -> bool {
    status == 429 || matches!(status, 500 | 502 | 503 | 504)
}

async fn execute_with_retries(
    client: &reqwest::Client,
    method: HttpMethod,
    url: &str,
    headers: &[(String, String)],
    body: &[u8],
) -> Result<HttpResponseData, KmsError> {
    let header_map = build_header_map(headers)?;
    for attempt in 0..MAX_ATTEMPTS {
        let res = execute_once(client, method, url, header_map.clone(), body).await;
        let retry_delay = match &res {
            Ok((data, retry_after)) if is_retryable_status(data.status) => {
                Some(compute_backoff(attempt, *retry_after))
            }
            Ok((data, _)) => {
                return Ok(HttpResponseData {
                    status: data.status,
                    body: data.body.clone(),
                });
            }
            Err(KmsError::Transport(_)) => Some(compute_backoff(attempt, None)),
            Err(_) => return res.map(|(d, _)| d),
        };
        if attempt + 1 >= MAX_ATTEMPTS {
            return res.map(|(d, _)| d);
        }
        if let Some(delay) = retry_delay {
            tokio::time::sleep(delay).await;
        }
    }
    Err(KmsError::Transport("KMS HTTP retries exhausted".to_owned()))
}

fn compute_backoff(attempt: usize, retry_after: Option<Duration>) -> Duration {
    let exp = RETRY_BASE_DELAY.saturating_mul(1_u32 << attempt.min(4));
    retry_after.unwrap_or(exp).min(MAX_RETRY_DELAY)
}

async fn execute_once(
    client: &reqwest::Client,
    method: HttpMethod,
    url: &str,
    header_map: HeaderMap,
    body: &[u8],
) -> Result<(HttpResponseData, Option<Duration>), KmsError> {
    let builder = match method {
        HttpMethod::Get => client.get(url),
        HttpMethod::Post => client.post(url).body(body.to_vec()),
        HttpMethod::Put => client.put(url).body(body.to_vec()),
    };
    let mut resp = builder
        .headers(header_map)
        .send()
        .await
        .map_err(|e| KmsError::Transport(format!("HTTP {method:?} failed: {e}")))?;
    let status = resp.status().as_u16();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(Duration::from_secs);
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
    Ok((HttpResponseData { status, body: buf }, retry_after))
}
