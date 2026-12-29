//! Container health-check probe and OS shutdown-signal helpers for `strata-node`.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, bail};

/// Default HTTP readiness probe endpoint when neither `--url` nor `STRATA_HTTP_ADDR` is set.
pub const DEFAULT_READYZ_URL: &str = "http://127.0.0.1:8080/readyz";

/// Derives a loopback `/readyz` probe URL from an optional `STRATA_HTTP_ADDR` bind address.
///
/// Wildcard bind addresses (`0.0.0.0` and `[::]`) are rewritten to their loopback equivalents
/// (`127.0.0.1` and `[::1]`) so container-local health checks work out of the box.
#[must_use]
pub fn default_readyz_url(http_addr: Option<&str>) -> String {
    let Some(raw) = http_addr.map(str::trim).filter(|s| !s.is_empty()) else {
        return DEFAULT_READYZ_URL.to_owned();
    };
    if let Ok(addr) = raw.parse::<SocketAddr>() {
        return match addr {
            SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
                format!("http://127.0.0.1:{}/readyz", v4.port())
            }
            SocketAddr::V4(v4) => format!("http://{v4}/readyz"),
            SocketAddr::V6(v6) if v6.ip().is_unspecified() => {
                format!("http://[::1]:{}/readyz", v6.port())
            }
            SocketAddr::V6(v6) => format!("http://{v6}/readyz"),
        };
    }
    let normalized = raw.trim_end_matches('/');
    if normalized.starts_with("http://") || normalized.starts_with("https://") {
        format!("{normalized}/readyz")
    } else {
        format!("http://{normalized}/readyz")
    }
}

/// Probes an HTTP readiness URL (such as `/readyz`) and succeeds iff it returns HTTP 2xx.
pub async fn probe_ready(url: &str, timeout: Duration) -> Result<()> {
    crate::security::ensure_crypto_provider();
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build healthcheck HTTP client")?;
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
