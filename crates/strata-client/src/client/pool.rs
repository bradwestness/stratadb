//! Multi-node gRPC [`Channel`] pool supporting seed fallback (`additional_endpoints`),
//! optional TLS/mTLS transport configuration, and single-flight lazy connection dialing
//! for `Moved` / `NotOwner` partition redirects (`specs/client-behavior.md` §1).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::{OnceCell, RwLock};
use tonic::transport::{Certificate, Channel, ClientTlsConfig as TonicClientTlsConfig, Identity};

use crate::error::ClientError;
use crate::routing::ClientTlsConfig;

/// Lazily dialed, normalized-URI keyed gRPC channel pool shared across [`super::StrataClient`] clones.
pub(crate) struct ChannelPool {
    primary_endpoint: String,
    seed_endpoints: Vec<String>,
    active_seed_idx: AtomicUsize,
    attempt_timeout: Duration,
    tls: Option<ClientTlsConfig>,
    channels: RwLock<BTreeMap<String, Arc<OnceCell<Channel>>>>,
}

impl ChannelPool {
    /// Connects to the first reachable endpoint among `primary` + `additional`, caching its channel.
    pub(crate) async fn connect(
        primary: &str,
        additional: &[String],
        attempt_timeout: Duration,
        tls: Option<ClientTlsConfig>,
    ) -> Result<Self, ClientError> {
        let mut seeds = Vec::with_capacity(1 + additional.len());
        let first = normalize_endpoint(primary, tls.is_some());
        if !first.is_empty() {
            seeds.push(first);
        }
        for ep in additional {
            let norm = normalize_endpoint(ep, tls.is_some());
            if !norm.is_empty() && !seeds.contains(&norm) {
                seeds.push(norm);
            }
        }
        let mut last_err = None;
        for (idx, seed) in seeds.iter().enumerate() {
            match dial_endpoint(seed, attempt_timeout, tls.as_ref()).await {
                Ok(chan) => {
                    let chosen = seed.clone();
                    let cell = Arc::new(OnceCell::new());
                    let _ = cell.set(chan);
                    let mut map = BTreeMap::new();
                    map.insert(chosen.clone(), cell);
                    return Ok(Self {
                        primary_endpoint: chosen,
                        seed_endpoints: seeds,
                        active_seed_idx: AtomicUsize::new(idx),
                        attempt_timeout,
                        tls,
                        channels: RwLock::new(map),
                    });
                }
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err.unwrap_or_else(|| ClientError::InvalidRequest {
            message: "no endpoints configured".to_owned(),
        }))
    }

    /// Returns the currently preferred live seed endpoint URI.
    #[must_use]
    pub(crate) fn primary_endpoint(&self) -> &str {
        let idx = self.active_seed_idx.load(Ordering::Relaxed);
        self.seed_endpoints
            .get(idx)
            .map_or(self.primary_endpoint.as_str(), String::as_str)
    }

    /// Returns seed endpoints ordered starting from the currently preferred live seed.
    #[must_use]
    pub(crate) fn ordered_seeds(&self) -> Vec<String> {
        let len = self.seed_endpoints.len();
        if len == 0 {
            return vec![self.primary_endpoint.clone()];
        }
        let start = self.active_seed_idx.load(Ordering::Relaxed) % len;
        (0..len)
            .map(|offset| self.seed_endpoints[(start + offset) % len].clone())
            .collect()
    }

    /// Promotes `endpoint` as the preferred seed if it is one of the configured seed endpoints.
    pub(crate) fn mark_seed_healthy(&self, endpoint: &str) {
        let norm = normalize_endpoint(endpoint, self.tls.is_some());
        if let Some(idx) = self.seed_endpoints.iter().position(|ep| ep == &norm) {
            self.active_seed_idx.store(idx, Ordering::Relaxed);
        }
    }

    /// Returns a cached [`Channel`] for `addr`, coalescing concurrent dials per endpoint.
    pub(crate) async fn channel_for(&self, addr: &str) -> Result<Channel, ClientError> {
        let norm = normalize_endpoint(addr, self.tls.is_some());
        let key = if norm.is_empty() {
            self.primary_endpoint().to_owned()
        } else {
            norm
        };
        let cell = self.channel_cell(&key).await;
        cell.get_or_try_init(|| dial_endpoint(&key, self.attempt_timeout, self.tls.as_ref()))
            .await
            .cloned()
    }

    async fn channel_cell(&self, key: &str) -> Arc<OnceCell<Channel>> {
        if let Some(existing) = self.channels.read().await.get(key).cloned() {
            return existing;
        }
        let mut guard = self.channels.write().await;
        Arc::clone(
            guard
                .entry(key.to_owned())
                .or_insert_with(|| Arc::new(OnceCell::new())),
        )
    }

    /// Returns the next seed endpoint in round-robin order distinct from `current` (if any).
    #[must_use]
    pub(crate) fn alternate_seed(&self, current: &str) -> Option<String> {
        if self.seed_endpoints.is_empty() {
            return None;
        }
        let norm = normalize_endpoint(current, self.tls.is_some());
        if let Some(idx) = self.seed_endpoints.iter().position(|ep| ep == &norm) {
            if self.seed_endpoints.len() == 1 {
                return None;
            }
            let next_idx = (idx + 1) % self.seed_endpoints.len();
            return Some(self.seed_endpoints[next_idx].clone());
        }
        Some(self.primary_endpoint().to_owned())
    }
}

pub(crate) fn normalize_endpoint(raw: &str, prefer_https: bool) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else if prefer_https {
        format!("https://{trimmed}")
    } else {
        format!("http://{trimmed}")
    }
}

fn build_tonic_tls(cfg: &ClientTlsConfig) -> Result<TonicClientTlsConfig, ClientError> {
    let mut tonic_tls = TonicClientTlsConfig::new().with_webpki_roots();
    if let Some(ca) = &cfg.ca_cert_pem {
        tonic_tls = tonic_tls.ca_certificate(Certificate::from_pem(ca));
    }
    match (&cfg.client_cert_pem, &cfg.client_key_pem) {
        (Some(cert), Some(key)) => {
            tonic_tls = tonic_tls.identity(Identity::from_pem(cert, key));
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(ClientError::InvalidRequest {
                message: "both client_cert_pem and client_key_pem must be configured together"
                    .to_owned(),
            });
        }
        (None, None) => {}
    }
    if let Some(domain) = &cfg.domain_name {
        tonic_tls = tonic_tls.domain_name(domain.clone());
    }
    Ok(tonic_tls)
}

async fn dial_endpoint(
    uri: &str,
    connect_timeout: Duration,
    tls: Option<&ClientTlsConfig>,
) -> Result<Channel, ClientError> {
    if tls.is_some() && !uri.starts_with("https://") {
        return Err(ClientError::InvalidRequest {
            message: format!(
                "refusing plaintext endpoint {uri:?} when TLS is configured; use https://"
            ),
        });
    }
    let mut endpoint = Channel::from_shared(uri.to_owned())
        .map_err(|e| ClientError::InvalidRequest {
            message: format!("invalid endpoint {uri:?}: {e}"),
        })?
        .connect_timeout(connect_timeout);
    if uri.starts_with("https://") || tls.is_some() {
        let tonic_tls = match tls {
            Some(cfg) => build_tonic_tls(cfg)?,
            None => TonicClientTlsConfig::new().with_webpki_roots(),
        };
        endpoint = endpoint
            .tls_config(tonic_tls)
            .map_err(|e| ClientError::InvalidRequest {
                message: format!("invalid TLS config for {uri:?}: {e}"),
            })?;
    }
    endpoint.connect().await.map_err(|e| ClientError::Internal {
        message: format!("connect to {uri:?} failed: {e}"),
    })
}
