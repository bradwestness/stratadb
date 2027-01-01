//! Live HTTP JWKS fetcher with 24h periodic background refresh and single-flight rate-limited
//! on-demand refresh on unknown `kid`.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use strata_node::security::{MAX_JWKS_JSON_BYTES, VerificationKey, parse_jwks_json};
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio::task::JoinHandle;

use crate::config::AuthConfig;
use crate::grpc::{ServerContext, wait_for_shutdown};

/// Minimum interval between forced on-demand JWKS refreshes triggered by unknown `kid`s.
pub const UNKNOWN_KID_REFRESH_COOLDOWN: Duration = Duration::from_secs(10);

/// Maximum number of negatively cached unknown `kid`s retained in memory.
const MAX_NEGATIVE_KIDS: usize = 256;

/// Maximum accepted length of a JWT `kid` header before skipping remote JWKS refresh.
const MAX_KID_LEN: usize = 128;

/// HTTP timeout for OIDC discovery and JWKS fetches.
const JWKS_HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum accepted OIDC discovery JSON document size (`128 KiB`).
const MAX_DISCOVERY_JSON_BYTES: usize = 128 * 1024;

/// Maximum upfront buffer capacity before growing incrementally while streaming responses.
const INITIAL_BODY_CAP: usize = 64 * 1024;

#[derive(Debug, Default)]
struct CooldownState {
    last_refresh: Option<Instant>,
    negative_kids: BTreeMap<String, Instant>,
}

/// Live JWKS fetcher handle stored inside [`ServerContext`] to serve single-flight rate-limited
/// unknown-`kid` refreshes alongside the background periodic refresher.
#[derive(Clone, Debug)]
pub struct JwksRefresher {
    jwks_uri: String,
    client: reqwest::Client,
    cooldown: Arc<StdMutex<CooldownState>>,
    refresh_lock: Arc<AsyncMutex<()>>,
}

impl JwksRefresher {
    /// Creates a new HTTP JWKS refresher pointing at `jwks_uri`.
    pub fn new(jwks_uri: String) -> Result<Self> {
        let _ = validate_endpoint_url(&jwks_uri, false, "security.auth.jwks_uri")?;
        let client = build_jwks_http_client()?;
        Ok(Self {
            jwks_uri,
            client,
            cooldown: Arc::new(StdMutex::new(CooldownState::default())),
            refresh_lock: Arc::new(AsyncMutex::new(())),
        })
    }

    /// Resolves the JWKS URI from `auth.jwks_uri`, OIDC discovery
    /// (`{issuer}/.well-known/openid-configuration`), or `{issuer}/.well-known/jwks.json`.
    pub async fn resolve_and_create(auth: &AuthConfig) -> Result<Option<Self>> {
        if let Some(uri) = &auth.jwks_uri {
            return Ok(Some(Self::new(uri.clone())?));
        }
        if auth.static_jwks_path.is_some() {
            return Ok(None);
        }
        let Some(issuer) = auth.issuer.as_deref() else {
            return Ok(None);
        };
        if !(issuer.starts_with("http://") || issuer.starts_with("https://")) {
            return Ok(None);
        }
        let issuer_url = validate_endpoint_url(issuer, false, "security.auth.issuer")?;
        let require_https = issuer_url.scheme() == "https";
        let client = build_jwks_http_client()?;
        let base = issuer.trim_end_matches('/');
        let discovery_url = format!("{base}/.well-known/openid-configuration");
        let jwks_uri =
            match fetch_discovered_jwks_uri(&client, &discovery_url, issuer, require_https).await {
                Ok(uri) => uri,
                Err(_) => format!("{base}/.well-known/jwks.json"),
            };
        Ok(Some(Self {
            jwks_uri,
            client,
            cooldown: Arc::new(StdMutex::new(CooldownState::default())),
            refresh_lock: Arc::new(AsyncMutex::new(())),
        }))
    }

    /// Fetches and parses the remote JWKS document with strict streaming `MAX_JWKS_JSON_BYTES`
    /// bounds and redirects disabled.
    pub async fn fetch_keys(&self) -> Result<BTreeMap<String, VerificationKey>> {
        let resp = self
            .client
            .get(&self.jwks_uri)
            .send()
            .await
            .with_context(|| format!("fetch JWKS from {}", self.jwks_uri))?;
        if !resp.status().is_success() {
            bail!(
                "JWKS endpoint {} returned HTTP {}",
                self.jwks_uri,
                resp.status()
            );
        }
        let body = read_bounded_body(resp, MAX_JWKS_JSON_BYTES, "JWKS").await?;
        let raw = std::str::from_utf8(&body).context("JWKS response is not valid UTF-8")?;
        parse_jwks_json(raw).context("parse remote JWKS JSON")
    }

    /// Performs a serialized periodic refresh and installs non-empty remote keys into `ctx`.
    pub async fn refresh_periodic(&self, ctx: &ServerContext) -> Result<()> {
        let _guard = self.refresh_lock.lock().await;
        let keys = self.fetch_keys().await?;
        if !keys.is_empty() {
            ctx.replace_jwt_keys(keys).await;
        }
        Ok(())
    }

    /// Triggers a single-flight, rate-limited on-demand JWKS refresh on unknown `kid` and installs
    /// any non-empty remote keyset into `ctx` before releasing the lock so concurrent waiters see
    /// the refreshed keys immediately.
    ///
    /// Invalid `kid`s, negatively cached `kid`s, and calls within [`UNKNOWN_KID_REFRESH_COOLDOWN`]
    /// return `Ok(false)` immediately without contending on the outbound HTTP refresh lock.
    pub async fn refresh_on_unknown_kid(&self, ctx: &ServerContext, kid: &str) -> Result<bool> {
        if !is_valid_kid(kid) || self.is_cooldown_active(kid, Instant::now()) {
            return Ok(false);
        }
        let _guard = self.refresh_lock.lock().await;
        if self.is_cooldown_active(kid, Instant::now()) {
            return Ok(false);
        }
        let fetched = self.fetch_keys().await;
        let finished_at = Instant::now();
        self.record_refresh_attempt(finished_at);
        let keys = fetched?;
        let found = keys.contains_key(kid);
        if !keys.is_empty() {
            ctx.replace_jwt_keys(keys).await;
        }
        if !found {
            self.record_negative_kid(kid, finished_at);
        }
        Ok(true)
    }

    fn is_cooldown_active(&self, kid: &str, now: Instant) -> bool {
        let state = self
            .cooldown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state
            .last_refresh
            .is_some_and(|prev| now.duration_since(prev) < UNKNOWN_KID_REFRESH_COOLDOWN)
        {
            return true;
        }
        state
            .negative_kids
            .get(kid)
            .is_some_and(|prev| now.duration_since(*prev) < UNKNOWN_KID_REFRESH_COOLDOWN)
    }

    fn record_refresh_attempt(&self, now: Instant) {
        let mut state = self
            .cooldown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.last_refresh = Some(now);
        state
            .negative_kids
            .retain(|_, ts| now.duration_since(*ts) < UNKNOWN_KID_REFRESH_COOLDOWN);
    }

    fn record_negative_kid(&self, kid: &str, now: Instant) {
        let mut state = self
            .cooldown
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.negative_kids.len() >= MAX_NEGATIVE_KIDS {
            let _ = state.negative_kids.pop_first();
        }
        state.negative_kids.insert(kid.to_owned(), now);
    }
}

fn is_valid_kid(kid: &str) -> bool {
    !kid.is_empty() && kid.len() <= MAX_KID_LEN && kid.bytes().all(|b| b.is_ascii_graphic())
}

fn build_jwks_http_client() -> Result<reqwest::Client> {
    super::ensure_crypto_provider();
    reqwest::Client::builder()
        .timeout(JWKS_HTTP_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build JWKS HTTP client")
}

fn validate_endpoint_url(raw: &str, require_https: bool, label: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(raw).with_context(|| format!("invalid URL for {label}"))?;
    match url.scheme() {
        "https" => Ok(url),
        "http" if !require_https && is_loopback_host(&url) => Ok(url),
        "http" if require_https => {
            bail!("{label} must use https:// (HTTPS downgrade rejected)")
        }
        "http" => {
            bail!("{label} permits http:// only for loopback hosts; use https://")
        }
        scheme => bail!("{label} uses unsupported URL scheme {scheme:?}"),
    }
}

fn is_loopback_host(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let trimmed = host.trim_start_matches('[').trim_end_matches(']');
    trimmed.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

async fn read_bounded_body(
    mut resp: reqwest::Response,
    max_bytes: usize,
    label: &str,
) -> Result<Vec<u8>> {
    if resp.content_length().is_some_and(|n| n > max_bytes as u64) {
        bail!("{label} response exceeds {max_bytes} bytes");
    }
    let initial_cap = resp
        .content_length()
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(4096)
        .min(INITIAL_BODY_CAP);
    let mut body = Vec::with_capacity(initial_cap);
    while let Some(chunk) = resp
        .chunk()
        .await
        .with_context(|| format!("read {label} response chunk"))?
    {
        if body.len().saturating_add(chunk.len()) > max_bytes {
            bail!("{label} response exceeds {max_bytes} bytes");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

async fn fetch_discovered_jwks_uri(
    client: &reqwest::Client,
    url: &str,
    expected_issuer: &str,
    require_https: bool,
) -> Result<String> {
    let resp = client.get(url).send().await?.error_for_status()?;
    let body = read_bounded_body(resp, MAX_DISCOVERY_JSON_BYTES, "OIDC discovery").await?;
    let json: serde_json::Value = serde_json::from_slice(&body)?;
    let discovered_issuer = json
        .get("issuer")
        .and_then(serde_json::Value::as_str)
        .context("OIDC discovery missing issuer")?;
    if discovered_issuer != expected_issuer {
        bail!(
            "OIDC discovery issuer mismatch: expected {expected_issuer:?}, got {discovered_issuer:?}"
        );
    }
    let jwks_uri = json
        .get("jwks_uri")
        .and_then(serde_json::Value::as_str)
        .context("OIDC discovery missing jwks_uri")?;
    let _ = validate_endpoint_url(jwks_uri, require_https, "discovered jwks_uri")?;
    Ok(jwks_uri.to_owned())
}

/// Spawns the periodic background JWKS refresh task (`jwks_refresh_interval_secs`, default 24 h).
pub fn spawn_jwks_refresh_task(
    ctx: Arc<ServerContext>,
    refresher: JwksRefresher,
    interval: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if *shutdown_rx.borrow() {
            return;
        }
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate initial tick (startup already fetched or loaded static keys).
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                _ = ticker.tick() => {}
            }
            if *shutdown_rx.borrow() {
                break;
            }
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown_rx) => break,
                res = refresher.refresh_periodic(&ctx) => {
                    if let Err(err) = res {
                        tracing::warn!(error = %err, "periodic JWKS refresh failed");
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    async fn spawn_raw_http_server(response: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0_u8; 512];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(response.as_bytes()).await;
            }
        });
        format!("http://{addr}")
    }

    #[test]
    fn validates_endpoint_urls_and_blocks_ssrf_or_downgrade() {
        assert!(validate_endpoint_url("https://idp.example.com/jwks", false, "jwks").is_ok());
        assert!(validate_endpoint_url("http://127.0.0.1:8080/jwks", false, "jwks").is_ok());
        assert!(validate_endpoint_url("http://localhost:8080/jwks", false, "jwks").is_ok());
        assert!(validate_endpoint_url("http://[::1]:8080/jwks", false, "jwks").is_ok());
        assert!(validate_endpoint_url("http://169.254.169.254/latest", false, "jwks").is_err());
        assert!(validate_endpoint_url("http://idp.example.com/jwks", false, "jwks").is_err());
        assert!(validate_endpoint_url("http://127.0.0.1:8080/jwks", true, "jwks").is_err());
        assert!(validate_endpoint_url("file:///etc/passwd", false, "jwks").is_err());
    }

    #[tokio::test]
    async fn rejects_http_redirects_and_oversized_jwks_responses() {
        let redir_base = spawn_raw_http_server(
            "HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_owned(),
        )
        .await;
        let refresher = JwksRefresher::new(format!("{redir_base}/jwks.json")).expect("new");
        assert!(refresher.fetch_keys().await.is_err());

        let big_len = MAX_JWKS_JSON_BYTES + 1024;
        let big_base = spawn_raw_http_server(format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {big_len}\r\nConnection: close\r\n\r\n"
        ))
        .await;
        let big_refresher = JwksRefresher::new(format!("{big_base}/jwks.json")).expect("new");
        assert!(big_refresher.fetch_keys().await.is_err());
    }

    #[tokio::test]
    async fn discovery_rejects_issuer_mismatch_and_https_downgrade() {
        let client = build_jwks_http_client().expect("client");

        let mismatch_body =
            r#"{"issuer":"https://evil.example","jwks_uri":"https://idp.example/jwks"}"#;
        let mismatch_base = spawn_raw_http_server(format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{mismatch_body}",
            mismatch_body.len()
        ))
        .await;
        assert!(
            fetch_discovered_jwks_uri(
                &client,
                &format!("{mismatch_base}/.well-known/openid-configuration"),
                "https://idp.example",
                true,
            )
            .await
            .is_err()
        );

        let downgrade_body =
            r#"{"issuer":"https://idp.example","jwks_uri":"http://127.0.0.1:8080/jwks"}"#;
        let downgrade_base = spawn_raw_http_server(format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{downgrade_body}",
            downgrade_body.len()
        ))
        .await;
        assert!(
            fetch_discovered_jwks_uri(
                &client,
                &format!("{downgrade_base}/.well-known/openid-configuration"),
                "https://idp.example",
                true,
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn jwks_refresh_task_exits_promptly_on_dropped_or_preset_shutdown() {
        let env = crate::env::ServerEnv::new(
            crate::env::ConfiguredObjectStore::Memory(
                strata_substrate::memory::MemoryObjectStore::default(),
            ),
            None,
            strata_host::TonicPeerTransport::new(strata_host::TonicTransportConfig::default()),
        );
        let ctx = Arc::new(ServerContext::new(
            "n1".into(),
            "z1".into(),
            "http://127.0.0.1:0".into(),
            "p0".into(),
            "default".into(),
            "default".into(),
            Arc::new(env),
            None,
        ));
        let refresher = JwksRefresher::new("http://127.0.0.1:9/jwks.json".into()).expect("new");

        // Pre-set shutdown exits immediately.
        let (_tx1, rx1) = watch::channel(true);
        let h1 = spawn_jwks_refresh_task(
            Arc::clone(&ctx),
            refresher.clone(),
            Duration::from_secs(60),
            rx1,
        );
        tokio::time::timeout(Duration::from_secs(2), h1)
            .await
            .expect("preset shutdown must exit")
            .expect("join");

        // Dropped shutdown sender must NOT busy-spin.
        let (tx2, rx2) = watch::channel(false);
        let h2 = spawn_jwks_refresh_task(ctx, refresher, Duration::from_secs(60), rx2);
        drop(tx2);
        tokio::time::timeout(Duration::from_secs(2), h2)
            .await
            .expect("dropped shutdown sender must exit")
            .expect("join");
    }
}
