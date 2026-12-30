//! Target cluster connection or embedded `strata-node` lifecycle for `strata-bench`.

use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::TierProfile;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{ClientConfig, KeyspaceRef, StrataClient};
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
    /// Primary gRPC endpoint (e.g. `http://127.0.0.1:7000`). Ignored when `--embedded` is set.
    #[arg(long, default_value = "http://127.0.0.1:7000")]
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
    pub json_out: Option<std::path::PathBuf>,
}

/// Live client + optional owned embedded `RunningNode` that shuts down cleanly on drop/finish.
pub struct BenchTarget {
    pub client: StrataClient,
    pub keyspace: KeyspaceRef,
    pub metrics_url: Option<String>,
    pub endpoint: String,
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

        let mut cfg = ClientConfig::new(endpoint.clone());
        cfg.additional_endpoints
            .clone_from(&args.additional_endpoints);
        cfg.default_namespace.clone_from(&args.namespace);
        cfg.bearer_token.clone_from(&args.bearer_token);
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
            embedded_node,
        })
    }

    /// Gracefully shuts down any owned embedded server node.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some((_dir, node)) = self.embedded_node.take() {
            node.shutdown().await.context("shutdown embedded node")?;
        }
        Ok(())
    }
}
