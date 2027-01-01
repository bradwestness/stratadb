//! Target cluster connection or embedded `strata-node` lifecycle for `strata-bench`.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use strata_node::TierProfile;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{ClientConfig, ClientTlsConfig, KeyspaceRef, StrataClient};
use tempfile::TempDir;

/// Embedded profile choice when running `strata-bench` without an external server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum EmbeddedProfile {
    Full,
    MemoryObject,
}

/// Shared connection arguments accepted by every `strata-bench` workload.
#[derive(Clone, Debug, clap::Args)]
pub struct TargetArgs {
    /// Primary gRPC endpoint (e.g. `127.0.0.1:7000` or `https://host:7000`). Ignored when `--embedded` is set.
    #[arg(long, default_value = "127.0.0.1:7000")]
    pub endpoint: String,
    /// Comma-separated additional gRPC seed endpoints for multi-node failover/routing.
    #[arg(long, value_delimiter = ',')]
    pub additional_endpoints: Vec<String>,
    /// Optional HTTP `/metrics` URL (e.g. `http://127.0.0.1:8080/metrics`) for server gauge scraping.
    #[arg(long)]
    pub metrics_url: Option<String>,
    /// Optional bearer token for authenticated clusters.
    #[arg(long, env = "STRATA_BEARER_TOKEN")]
    pub bearer_token: Option<String>,
    /// Optional PEM CA certificate bundle for TLS-enabled clusters.
    #[arg(long, env = "STRATA_CA_CERT")]
    pub ca_cert: Option<PathBuf>,
    /// Optional PEM client certificate for mTLS-enabled clusters.
    #[arg(long, env = "STRATA_CLIENT_CERT")]
    pub client_cert: Option<PathBuf>,
    /// Optional PEM client private key for mTLS-enabled clusters.
    #[arg(long, env = "STRATA_CLIENT_KEY")]
    pub client_key: Option<PathBuf>,
    /// Optional TLS SNI / server certificate domain override.
    #[arg(long, env = "STRATA_TLS_DOMAIN")]
    pub tls_domain: Option<String>,
    /// Target namespace.
    #[arg(long, default_value = "default")]
    pub namespace: String,
    /// Target keyspace.
    #[arg(long, default_value = "default")]
    pub keyspace: String,
    /// Spin up an in-process temporary `strata-node` (`full` or `memory-object`) instead of connecting externally.
    #[arg(long, value_enum)]
    pub embedded: Option<EmbeddedProfile>,
    /// Optional path to write the full JSON [`crate::metrics::BenchReport`].
    #[arg(long)]
    pub json_out: Option<PathBuf>,
}

/// Live client + optional owned embedded `RunningNode` that shuts down cleanly on drop/finish.
pub struct BenchTarget {
    pub client: StrataClient,
    pub keyspace: KeyspaceRef,
    pub metrics_url: Option<String>,
    pub endpoint: String,
    pub tls: Option<ClientTlsConfig>,
    embedded_node: Option<(TempDir, RunningNode)>,
}

impl BenchTarget {
    /// Connects to an external cluster or boots an ephemeral embedded `strata-node`.
    pub async fn connect(args: &TargetArgs) -> Result<Self> {
        let (endpoint, metrics_url, embedded_node) = if let Some(profile) = args.embedded {
            let dir = TempDir::new().context("create temp dir for embedded bench node")?;
            let mut cfg = dev_config(
                "strata-bench-node".to_owned(),
                "local".to_owned(),
                dir.path(),
                profile == EmbeddedProfile::MemoryObject,
            );
            "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
            cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
            if profile == EmbeddedProfile::MemoryObject {
                cfg.node.default_profile = TierProfile::MemoryObject;
                cfg.substrate.log = None;
            }
            let node = RunningNode::start(cfg)
                .await
                .context("start embedded strata-node")?;
            let ep = node.endpoint_uri();
            let http = node.http_addr().map(|a| format!("http://{a}/metrics"));
            (ep, args.metrics_url.clone().or(http), Some((dir, node)))
        } else {
            (args.endpoint.clone(), args.metrics_url.clone(), None)
        };

        let tls = if args.embedded.is_some() {
            None
        } else {
            load_bench_tls(args)?
        };
        let mut cfg = ClientConfig::new(endpoint.clone());
        cfg.additional_endpoints
            .clone_from(&args.additional_endpoints);
        cfg.default_namespace.clone_from(&args.namespace);
        cfg.bearer_token.clone_from(&args.bearer_token);
        cfg.tls.clone_from(&tls);
        cfg.validate_on_start = false;
        cfg.attempt_timeout = Duration::from_secs(10);
        cfg.operation_timeout = Duration::from_secs(30);
        let client = StrataClient::connect(cfg)
            .await
            .with_context(|| format!("connect StrataClient to {endpoint}"))?;
        let keyspace = KeyspaceRef::new(args.namespace.clone(), args.keyspace.clone());
        Ok(Self {
            client,
            keyspace,
            metrics_url,
            endpoint,
            tls,
            embedded_node,
        })
    }

    /// Scrapes the configured `/metrics` endpoint using this target's TLS configuration.
    pub async fn scrape_metrics(&self) -> Option<crate::metrics::ServerMetricsSnapshot> {
        let url = self.metrics_url.as_deref()?;
        crate::metrics::scrape_server_metrics_with_tls(url, self.tls.as_ref()).await
    }

    /// Gracefully shuts down any owned embedded server node.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some((_dir, node)) = self.embedded_node.take() {
            node.shutdown().await.context("shutdown embedded node")?;
        }
        Ok(())
    }
}

fn load_bench_tls(args: &TargetArgs) -> Result<Option<ClientTlsConfig>> {
    if args.ca_cert.is_none()
        && args.client_cert.is_none()
        && args.client_key.is_none()
        && args.tls_domain.is_none()
    {
        return Ok(None);
    }
    if args.client_cert.is_some() != args.client_key.is_some() {
        bail!("--client-cert and --client-key must be provided together");
    }
    let ca_cert_pem = args
        .ca_cert
        .as_ref()
        .map(|p| std::fs::read(p).with_context(|| format!("read --ca-cert {}", p.display())))
        .transpose()?;
    let client_cert_pem = args
        .client_cert
        .as_ref()
        .map(|p| std::fs::read(p).with_context(|| format!("read --client-cert {}", p.display())))
        .transpose()?;
    let client_key_pem = args
        .client_key
        .as_ref()
        .map(|p| std::fs::read(p).with_context(|| format!("read --client-key {}", p.display())))
        .transpose()?;
    Ok(Some(ClientTlsConfig {
        ca_cert_pem,
        client_cert_pem,
        client_key_pem,
        domain_name: args.tls_domain.clone(),
    }))
}
