//! Container health-check probe and OS shutdown-signal helpers for `strata-node`.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};

/// Default HTTP readiness probe endpoint when neither `--url` nor `STRATA_HTTP_ADDR` is set.
pub const DEFAULT_READYZ_URL: &str = "http://127.0.0.1:8080/readyz";

/// Optional TLS / mTLS certificate paths for probing an HTTPS `/readyz` endpoint.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HealthcheckTlsConfig {
    /// PEM CA bundle used to verify the server TLS certificate.
    pub ca_cert_path: Option<PathBuf>,
    /// PEM client certificate chain for mTLS healthchecks.
    pub client_cert_path: Option<PathBuf>,
    /// PEM client private key for mTLS healthchecks.
    pub client_key_path: Option<PathBuf>,
}

impl HealthcheckTlsConfig {
    /// Returns `true` when any TLS option is configured.
    #[must_use]
    pub const fn is_tls_enabled(&self) -> bool {
        self.ca_cert_path.is_some()
            || self.client_cert_path.is_some()
            || self.client_key_path.is_some()
    }
}

/// Derives a loopback `/readyz` probe URL from an optional `STRATA_HTTP_ADDR` bind address.
///
/// Wildcard bind addresses (`0.0.0.0` and `[::]`) are rewritten to their loopback equivalents
/// (`127.0.0.1` and `[::1]`) so container-local health checks work out of the box.
#[must_use]
pub fn default_readyz_url(http_addr: Option<&str>) -> String {
    default_readyz_url_with_scheme(http_addr, false)
}

/// Like [`default_readyz_url`], selecting `https://` when `use_https` is `true` and the bind
/// address does not already include an explicit scheme.
#[must_use]
pub fn default_readyz_url_with_scheme(http_addr: Option<&str>, use_https: bool) -> String {
    let scheme = if use_https { "https" } else { "http" };
    let Some(raw) = http_addr.map(str::trim).filter(|s| !s.is_empty()) else {
        return format!("{scheme}://127.0.0.1:8080/readyz");
    };
    if let Ok(addr) = raw.parse::<SocketAddr>() {
        return match addr {
            SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
                format!("{scheme}://127.0.0.1:{}/readyz", v4.port())
            }
            SocketAddr::V4(v4) => format!("{scheme}://{v4}/readyz"),
            SocketAddr::V6(v6) if v6.ip().is_unspecified() => {
                format!("{scheme}://[::1]:{}/readyz", v6.port())
            }
            SocketAddr::V6(v6) => format!("{scheme}://{v6}/readyz"),
        };
    }
    let normalized = raw.trim_end_matches('/');
    if normalized.starts_with("http://") || normalized.starts_with("https://") {
        format!("{normalized}/readyz")
    } else {
        format!("{scheme}://{normalized}/readyz")
    }
}

/// Probes an HTTP readiness URL (such as `/readyz`) and succeeds iff it returns HTTP 2xx.
pub async fn probe_ready(url: &str, timeout: Duration) -> Result<()> {
    probe_ready_with_tls(url, timeout, &HealthcheckTlsConfig::default()).await
}

/// Probes an HTTP or HTTPS readiness URL with optional custom CA and mTLS client identity.
pub async fn probe_ready_with_tls(
    url: &str,
    timeout: Duration,
    tls: &HealthcheckTlsConfig,
) -> Result<()> {
    crate::security::ensure_crypto_provider();
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if let Some(ca_path) = &tls.ca_cert_path {
        let ca_pem = std::fs::read(ca_path)
            .with_context(|| format!("read healthcheck CA cert {}", ca_path.display()))?;
        let certs = reqwest::Certificate::from_pem_bundle(&ca_pem)
            .with_context(|| format!("parse healthcheck CA cert {}", ca_path.display()))?;
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    match (&tls.client_cert_path, &tls.client_key_path) {
        (Some(cert_path), Some(key_path)) => {
            let mut combined = std::fs::read(cert_path)
                .with_context(|| format!("read healthcheck client cert {}", cert_path.display()))?;
            if !combined.ends_with(b"\n") {
                combined.push(b'\n');
            }
            let key_pem = std::fs::read(key_path)
                .with_context(|| format!("read healthcheck client key {}", key_path.display()))?;
            combined.extend_from_slice(&key_pem);
            let identity = reqwest::Identity::from_pem(&combined)
                .context("parse healthcheck client cert/key PEM identity")?;
            builder = builder.identity(identity);
        }
        (Some(_), None) | (None, Some(_)) => {
            bail!("both --client-cert and --client-key must be supplied together");
        }
        (None, None) => {}
    }
    let client = builder.build().context("build healthcheck HTTP client")?;
    let response = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {url}"))?;
    let status = response.status();
    if !status.is_success() {
        bail!("healthcheck GET {url} returned HTTP {}", status.as_u16());
    }
    Ok(())
}

/// Waits for an OS termination signal (`SIGINT` on all platforms, plus `SIGTERM` on Unix).
///
/// Handling `SIGTERM` explicitly ensures containerized `strata-node` processes running as PID 1
/// drain and exit cleanly on `docker stop` / Testcontainers / .NET Aspire shutdown instead of
/// waiting for `SIGKILL`.
pub async fn wait_for_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut sigterm =
            signal(SignalKind::terminate()).context("install SIGTERM signal handler")?;
        tokio::select! {
            biased;
            res = tokio::signal::ctrl_c() => res.context("wait for SIGINT"),
            _ = sigterm.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.context("wait for Ctrl-C")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RunningNode, dev_config};
    use tempfile::TempDir;

    #[test]
    fn default_readyz_url_rewrites_wildcard_binds_to_loopback() {
        assert_eq!(default_readyz_url(None), DEFAULT_READYZ_URL);
        assert_eq!(default_readyz_url(Some("   ")), DEFAULT_READYZ_URL);
        assert_eq!(
            default_readyz_url(Some("0.0.0.0:8080")),
            "http://127.0.0.1:8080/readyz"
        );
        assert_eq!(
            default_readyz_url(Some("127.0.0.1:9090")),
            "http://127.0.0.1:9090/readyz"
        );
        assert_eq!(
            default_readyz_url(Some("[::]:8081")),
            "http://[::1]:8081/readyz"
        );
        assert_eq!(
            default_readyz_url(Some("localhost:8082")),
            "http://localhost:8082/readyz"
        );
    }

    #[tokio::test]
    async fn probe_ready_succeeds_against_live_in_memory_node_and_supports_head() {
        let dir = TempDir::new().expect("tempdir");
        let mut cfg = dev_config("probe-1".to_owned(), "local".to_owned(), dir.path(), true);
        cfg.network.listen_addr = "127.0.0.1:0".to_owned();
        cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());

        let node = RunningNode::start(cfg).await.expect("start node");
        let http_addr = node.http_addr().expect("http gateway address");
        let readyz = format!("http://{http_addr}/readyz");
        let healthz = format!("http://{http_addr}/healthz");

        probe_ready(&readyz, Duration::from_secs(2))
            .await
            .expect("readyz probe succeeds");

        let client = reqwest::Client::new();
        for url in [&readyz, &healthz] {
            let resp = client.head(url).send().await.expect("HEAD probe");
            assert_eq!(resp.status().as_u16(), 200);
            assert!(resp.bytes().await.expect("HEAD body").is_empty());
        }

        node.shutdown().await.expect("shutdown node");
        assert!(
            probe_ready(&readyz, Duration::from_millis(500))
                .await
                .is_err()
        );
    }
}
