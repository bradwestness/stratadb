//! Multi-node gRPC [`Channel`] pool supporting seed fallback (`additional_endpoints`),
//! optional TLS/mTLS transport configuration, and single-flight lazy connection dialing
//! for `Moved` / `NotOwner` partition redirects (`specs/client-behavior.md` §1).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::{OnceCell, RwLock};
use tonic::transport::{
    Certificate, Channel, ClientTlsConfig as TonicClientTlsConfig, Identity, Uri,
};

use crate::error::ClientError;
use crate::routing::ClientTlsConfig;

/// Maximum number of cached endpoint channels retained in a single [`ChannelPool`].
const MAX_CACHED_CHANNELS: usize = 256;

/// Lazily dialed, normalized-URI keyed gRPC channel pool shared across [`super::StrataClient`] clones.
pub(crate) struct ChannelPool {
    primary_endpoint: String,
    seed_endpoints: Vec<String>,
    trusted_hosts: BTreeSet<String>,
    require_tls: bool,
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
        let any_https_seed = primary.trim().to_ascii_lowercase().starts_with("https://")
            || additional
                .iter()
                .any(|ep| ep.trim().to_ascii_lowercase().starts_with("https://"));
        let require_tls = tls.is_some() || any_https_seed;

        let mut seeds = Vec::with_capacity(1 + additional.len());
        let first = normalize_endpoint(primary, require_tls);
        if !first.is_empty() {
            validate_endpoint_uri(&first, require_tls, None)?;
            seeds.push(first);
        }
        for ep in additional {
            let norm = normalize_endpoint(ep, require_tls);
            if !norm.is_empty() && !seeds.contains(&norm) {
                validate_endpoint_uri(&norm, require_tls, None)?;
                seeds.push(norm);
            }
        }
        let trusted_hosts = collect_trusted_hosts(&seeds)?;
        let mut last_err = None;
        for (idx, seed) in seeds.iter().enumerate() {
            match dial_endpoint(seed, attempt_timeout, tls.as_ref(), require_tls).await {
                Ok(chan) => {
                    let chosen = seed.clone();
                    let cell = Arc::new(OnceCell::new());
                    let _ = cell.set(chan);
                    let mut map = BTreeMap::new();
                    map.insert(chosen.clone(), cell);
                    return Ok(Self {
                        primary_endpoint: chosen,
                        seed_endpoints: seeds,
                        trusted_hosts,
                        require_tls,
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
        let norm = normalize_endpoint(endpoint, self.require_tls);
        if let Some(idx) = self.seed_endpoints.iter().position(|ep| ep == &norm) {
            self.active_seed_idx.store(idx, Ordering::Relaxed);
        }
    }

    /// Returns a cached [`Channel`] for `addr`, coalescing concurrent dials per endpoint after
    /// enforcing scheme, TLS non-downgrade, and trusted-host validation.
    pub(crate) async fn channel_for(&self, addr: &str) -> Result<Channel, ClientError> {
        let norm = normalize_endpoint(addr, self.require_tls);
        let key = if norm.is_empty() {
            self.primary_endpoint().to_owned()
        } else {
            validate_endpoint_uri(&norm, self.require_tls, Some(&self.trusted_hosts))?;
            norm
        };
        let cell = self.channel_cell(&key).await;
        cell.get_or_try_init(|| {
            dial_endpoint(
                &key,
                self.attempt_timeout,
                self.tls.as_ref(),
                self.require_tls,
            )
        })
        .await
        .cloned()
    }

    async fn channel_cell(&self, key: &str) -> Arc<OnceCell<Channel>> {
        if let Some(existing) = self.channels.read().await.get(key).cloned() {
            return existing;
        }
        let mut guard = self.channels.write().await;
        if !guard.contains_key(key) && guard.len() >= MAX_CACHED_CHANNELS {
            let evict_key = guard
                .keys()
                .find(|k| !self.seed_endpoints.iter().any(|s| s == *k))
                .cloned();
            if let Some(evict) = evict_key {
                guard.remove(&evict);
            } else {
                return Arc::new(OnceCell::new());
            }
        }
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
        let norm = normalize_endpoint(current, self.require_tls);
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
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.contains("://") {
        trimmed.to_owned()
    } else if prefer_https {
        format!("https://{trimmed}")
    } else {
        format!("http://{trimmed}")
    }
}

fn validate_endpoint_uri(
    uri: &str,
    require_tls: bool,
    trusted_hosts: Option<&BTreeSet<String>>,
) -> Result<String, ClientError> {
    if uri.bytes().any(|b| b.is_ascii_control() || b == b' ') {
        return Err(ClientError::InvalidRequest {
            message: format!("endpoint {uri:?} contains disallowed whitespace or control chars"),
        });
    }
    let parsed: Uri = uri.parse().map_err(|e| ClientError::InvalidRequest {
        message: format!("invalid endpoint URI {uri:?}: {e}"),
    })?;
    validate_uri_scheme(&parsed, uri, require_tls)?;
    let authority = parsed
        .authority()
        .ok_or_else(|| ClientError::InvalidRequest {
            message: format!("endpoint {uri:?} is missing a host"),
        })?;
    if authority.as_str().contains('@')
        || parsed.query().is_some()
        || (!parsed.path().is_empty() && parsed.path() != "/")
    {
        return Err(ClientError::InvalidRequest {
            message: format!("endpoint {uri:?} must not contain userinfo, path, or query"),
        });
    }
    let host = authority.host().to_ascii_lowercase();
    if host.is_empty() {
        return Err(ClientError::InvalidRequest {
            message: format!("endpoint {uri:?} has an empty host"),
        });
    }
    if let Some(allowed) = trusted_hosts
        && !allowed.contains(&host)
    {
        return Err(ClientError::InvalidRequest {
            message: format!("refusing redirect to untrusted host {host:?}"),
        });
    }
    Ok(host)
}

fn validate_uri_scheme(parsed: &Uri, uri: &str, require_tls: bool) -> Result<(), ClientError> {
    let scheme = parsed.scheme_str().map_or_default(str::to_ascii_lowercase);
    if scheme != "http" && scheme != "https" {
        return Err(ClientError::InvalidRequest {
            message: format!("unsupported endpoint scheme {scheme:?}; expected http or https"),
        });
    }
    if require_tls && scheme != "https" {
        return Err(ClientError::InvalidRequest {
            message: format!(
                "refusing plaintext endpoint {uri:?} when TLS is required; use https://"
            ),
        });
    }
    Ok(())
}

fn collect_trusted_hosts(seeds: &[String]) -> Result<BTreeSet<String>, ClientError> {
    let mut hosts = BTreeSet::new();
    for seed in seeds {
        let host = validate_endpoint_uri(seed, false, None)?;
        if matches!(host.as_str(), "localhost" | "127.0.0.1" | "[::1]") {
            hosts.insert("localhost".to_owned());
            hosts.insert("127.0.0.1".to_owned());
            hosts.insert("[::1]".to_owned());
        }
        hosts.insert(host);
    }
    Ok(hosts)
}

fn build_tonic_tls(cfg: &ClientTlsConfig) -> Result<TonicClientTlsConfig, ClientError> {
    let mut tonic_tls = if let Some(ca) = &cfg.ca_cert_pem {
        TonicClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca))
    } else {
        TonicClientTlsConfig::new().with_webpki_roots()
    };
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
    require_tls: bool,
) -> Result<Channel, ClientError> {
    let _ = validate_endpoint_uri(uri, require_tls, None)?;
    let mut endpoint = Channel::from_shared(uri.to_owned())
        .map_err(|e| ClientError::InvalidRequest {
            message: format!("invalid endpoint {uri:?}: {e}"),
        })?
        .connect_timeout(connect_timeout);
    if uri.to_ascii_lowercase().starts_with("https://") || require_tls {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_policy_blocks_tls_downgrade_userinfo_and_untrusted_redirect_hosts() {
        let trusted = collect_trusted_hosts(&["https://db.internal:7000".to_owned()]).unwrap();
        assert_eq!(
            normalize_endpoint("db.internal:7001", true),
            "https://db.internal:7001"
        );
        assert!(validate_endpoint_uri("https://db.internal:7001", true, Some(&trusted)).is_ok());
        assert!(validate_endpoint_uri("http://db.internal:7001", true, Some(&trusted)).is_err());
        assert!(validate_endpoint_uri("https://evil.example:7000", true, Some(&trusted)).is_err());
        assert!(
            validate_endpoint_uri("https://user@db.internal:7000", true, Some(&trusted)).is_err()
        );
        assert!(validate_endpoint_uri("file:///etc/passwd", false, None).is_err());
    }
}
