//! Composition root binary (`strata-node`).
//!
//! Supports zero-config local dev (`strata-node dev`), single-URL startup via
//! `STRATA_STORE_URL`, and full TOML configuration (`strata-node start --config`).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use strata_node::{NodeConfig, TierProfile};
use strata_server::healthcheck::{
    HealthcheckTlsConfig, default_readyz_url_with_scheme, probe_ready_with_tls,
    wait_for_shutdown_signal,
};
use strata_server::observability::{LogFormat, OtlpConfig, init_tracing};
use strata_server::{
    CliLogAdapter, CliTierProfile, DrConfig, DrRole, LogAdapterKind, LogDeviceConfig,
    NetworkConfig, RunningNode, ServerConfig, SubstrateSection, WebUiMode, dev_config,
    parse_peer_arg, parse_store_url,
};
use strata_substrate::{Env, ObjectStore};
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(name = "strata-node", about = "StrataDB server node")]
struct Cli {
    /// Structured log format written to stderr (`text` or `json`).
    #[arg(
        long,
        global = true,
        env = "STRATA_LOG_FORMAT",
        value_enum,
        default_value = "text"
    )]
    log_format: LogFormat,

    /// Built-in Web Console mode (`observability`, `read-only`, `full`, or `disabled`).
    #[arg(long, global = true, env = "STRATA_WEB_UI", value_enum)]
    web_ui: Option<WebUiMode>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Starts a zero-config local development node (no containers or cloud credentials).
    Dev(DevArgs),
    /// Starts a node from a TOML config file and/or `STRATA_STORE_URL`.
    Start(StartArgs),
    /// Probes the HTTP `/readyz` endpoint and exits 0 iff ready (for container HEALTHCHECK).
    Healthcheck(HealthcheckArgs),
}

#[derive(Debug, clap::Args)]
struct HealthcheckArgs {
    /// Explicit readiness URL (defaults to `STRATA_HTTP_ADDR` + `/readyz` or `http://127.0.0.1:8080/readyz`).
    #[arg(long)]
    url: Option<String>,

    /// Probe timeout in milliseconds.
    #[arg(long, default_value_t = 2_000)]
    timeout_ms: u64,

    /// Optional PEM CA certificate bundle for verifying HTTPS `/readyz`.
    #[arg(long, env = "STRATA_CA_CERT")]
    ca_cert: Option<PathBuf>,

    /// Optional PEM client certificate for mTLS `/readyz` probes.
    #[arg(long, env = "STRATA_CLIENT_CERT")]
    client_cert: Option<PathBuf>,

    /// Optional PEM client private key for mTLS `/readyz` probes.
    #[arg(long, env = "STRATA_CLIENT_KEY")]
    client_key: Option<PathBuf>,
}

#[derive(Debug, clap::Args)]
struct DevArgs {
    /// Local data directory for `filesystem` mode.
    #[arg(long, env = "STRATA_DATA_DIR", default_value = ".strata-local")]
    data_dir: PathBuf,

    /// Run completely in memory instead of persisting to `--data-dir`.
    #[arg(long, env = "STRATA_IN_MEMORY", default_value_t = false)]
    in_memory: bool,

    /// Node identifier.
    #[arg(long, env = "STRATA_NODE_ID", default_value = "dev-1")]
    node_id: String,

    /// Zone label.
    #[arg(long, env = "STRATA_ZONE", default_value = "local")]
    zone: String,

    /// gRPC listen address (`host:port`).
    #[arg(long, env = "STRATA_LISTEN_ADDR", default_value = "127.0.0.1:7000")]
    listen_addr: String,

    /// Optional HTTP/JSON + Web Inspector + `/readyz` + `/metrics` listen address (`host:port`).
    #[arg(long, env = "STRATA_HTTP_ADDR")]
    http_addr: Option<String>,
}

#[derive(Debug, clap::Args)]
struct StartArgs {
    /// Path to TOML node configuration file.
    #[arg(long)]
    config: Option<PathBuf>,

    /// Primary object store URL (`file://`, `memory://`, `s3://`, `gs://`, `az://`).
    #[arg(long, env = "STRATA_STORE_URL")]
    store_url: Option<String>,

    /// Node identifier (overrides config file when provided).
    #[arg(long, env = "STRATA_NODE_ID")]
    node_id: Option<String>,

    /// Availability zone label (overrides config file when provided).
    #[arg(long, env = "STRATA_ZONE")]
    zone: Option<String>,

    /// Enforce multi-zone primary object-store redundancy (`OS12`).
    #[arg(long, default_value_t = false)]
    multi_zone: bool,

    /// Default tier profile when starting from `--store-url` without a TOML file.
    #[arg(long, value_enum, default_value = "object")]
    profile: CliTierProfile,

    /// Optional directory for the full-profile log device.
    #[arg(long, env = "STRATA_LOG_DIR")]
    log_dir: Option<PathBuf>,

    /// Legacy or shared durability adapter for `--log-dir`.
    #[arg(long, value_enum)]
    log_adapter: Option<CliLogAdapter>,

    /// gRPC listen address (`host:port`), overriding config file when set.
    #[arg(long, env = "STRATA_LISTEN_ADDR")]
    listen_addr: Option<String>,

    /// Optional HTTP/JSON + Web Inspector + `/readyz` + `/metrics` listen address (`host:port`).
    #[arg(long, env = "STRATA_HTTP_ADDR")]
    http_addr: Option<String>,

    /// Advertised gRPC endpoint (`http://host:port`), overriding config file when set.
    #[arg(long, env = "STRATA_ADVERTISE_ADDR")]
    advertise_addr: Option<String>,

    /// Static peer endpoint entries (`<node_id>=<addr>`), repeatable.
    #[arg(long = "peer")]
    peers: Vec<String>,

    /// Partition identifier hosted by this node.
    #[arg(long, env = "STRATA_PARTITION_ID")]
    partition_id: Option<String>,

    /// Disaster-recovery role (`active` or `read-replica`).
    #[arg(long, env = "STRATA_DR_ROLE", value_enum)]
    dr_role: Option<DrRole>,

    /// Active-region gRPC endpoint hint advertised by read-only replicas.
    #[arg(long, env = "STRATA_ACTIVE_REGION_ENDPOINT")]
    active_region_endpoint: Option<String>,
}

fn resolve_start_config(args: StartArgs) -> Result<ServerConfig> {
    let mut cfg = if let Some(ref config_path) = args.config {
        let raw = std::fs::read_to_string(config_path)
            .with_context(|| format!("read config {}", config_path.display()))?;
        toml::from_str(&raw).context("parse TOML config")?
    } else {
        let Some(store_url) = args.store_url.as_deref() else {
            bail!(
                "provide --config <file>, --store-url / STRATA_STORE_URL, or run `strata-node dev`"
            );
        };
        let primary = parse_store_url(store_url)?;
        let node_id = args
            .node_id
            .clone()
            .unwrap_or_else(|| format!("node-{}", &Uuid::new_v4().simple().to_string()[..8]));
        let zone = args.zone.clone().unwrap_or_else(|| "default".to_owned());
        ServerConfig {
            node: NodeConfig {
                node_id,
                zone,
                multi_zone: args.multi_zone,
                allow_volatile_log: false,
                default_profile: TierProfile::from(args.profile),
            },
            substrate: SubstrateSection {
                primary,
                secondary: None,
                log: None,
            },
            network: NetworkConfig::default(),
            dr: DrConfig::default(),
        }
    };

    apply_cli_overrides(&mut cfg, args)?;
    Ok(cfg)
}

fn apply_cli_overrides(cfg: &mut ServerConfig, args: StartArgs) -> Result<()> {
    if let Some(url) = args.store_url {
        let primary = parse_store_url(&url)?;
        ensure!(
            cfg.network.protected_archive.is_none() || primary == cfg.substrate.primary,
            "--store-url / STRATA_STORE_URL must match substrate.primary when network.protected_archive is configured"
        );
        cfg.substrate.primary = primary;
    }
    if let Some(node_id) = args.node_id {
        cfg.node.node_id = node_id;
    }
    if let Some(zone) = args.zone {
        cfg.node.zone = zone;
    }
    if args.multi_zone {
        cfg.node.multi_zone = true;
    }
    if let Some(log_dir) = args.log_dir {
        let configured_adapter = cfg
            .substrate
            .log
            .as_ref()
            .map_or(LogAdapterKind::LocalFile, |log| log.adapter);
        cfg.substrate.log = Some(LogDeviceConfig {
            adapter: args.log_adapter.map_or(configured_adapter, Into::into),
            path: log_dir,
        });
    }
    if let Some(listen_addr) = args.listen_addr {
        cfg.network.listen_addr = listen_addr;
    }
    if let Some(http_addr) = args.http_addr {
        cfg.network.http_listen_addr = Some(http_addr);
    }
    if let Some(advertise_addr) = args.advertise_addr {
        cfg.network.advertise_addr = Some(advertise_addr);
    }
    if let Some(partition_id) = args.partition_id {
        ensure!(
            cfg.network.protected_archive.is_none() || partition_id == cfg.network.partition_id,
            "--partition-id / STRATA_PARTITION_ID must match network.partition_id when network.protected_archive is configured"
        );
        cfg.network.partition_id = partition_id;
    }
    for raw_peer in args.peers {
        let (id, addr) = parse_peer_arg(&raw_peer)?;
        cfg.network.peers.insert(id, addr);
    }
    if let Some(role) = args.dr_role {
        cfg.dr.role = role;
    }
    if let Some(endpoint) = args.active_region_endpoint {
        cfg.dr.active_region_endpoint = Some(endpoint);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut otlp = init_tracing(cli.log_format, OtlpConfig::from_env());

    let mut cfg = match cli.command {
        Command::Healthcheck(args) => {
            let tls = HealthcheckTlsConfig {
                ca_cert_path: args.ca_cert,
                client_cert_path: args.client_cert,
                client_key_path: args.client_key,
            };
            let url = args.url.unwrap_or_else(|| {
                default_readyz_url_with_scheme(
                    std::env::var("STRATA_HTTP_ADDR").ok().as_deref(),
                    tls.is_tls_enabled(),
                )
            });
            return probe_ready_with_tls(&url, Duration::from_millis(args.timeout_ms.max(1)), &tls)
                .await;
        }
        Command::Dev(args) => {
            let mut cfg = dev_config(args.node_id, args.zone, &args.data_dir, args.in_memory);
            cfg.network.listen_addr = args.listen_addr;
            cfg.network.http_listen_addr = args.http_addr;
            cfg
        }
        Command::Start(args) => resolve_start_config(args)?,
    };
    if let Some(web_ui) = cli.web_ui {
        cfg.network.web_ui = web_ui;
    }

    let running = RunningNode::start(cfg).await?;
    if let Some(ref mut handle) = otlp {
        handle.attach_metrics(Arc::clone(running.context()));
    }
    tracing::info!(
        node_id = %running.context().node_id,
        zone = %running.context().zone,
        partition_id = %running.context().partition_id,
        listen_addr = %running.local_addr(),
        http_addr = ?running.http_addr(),
        redundancy = ?running.env().primary_store().redundancy(),
        ready = running.context().is_ready(),
        "StrataDB gRPC listener started"
    );

    let mut shutdown = running.context().subscribe_shutdown();
    tokio::select! {
        biased;
        result = shutdown.wait_for(|stopping| *stopping) => {
            result.context("wait for runtime shutdown")?;
        }
        result = wait_for_shutdown_signal() => result.context("wait for shutdown signal")?,
    }
    tracing::info!("draining gRPC server");
    running.shutdown().await?;
    if let Some(handle) = otlp {
        handle.shutdown().await;
    }
    Ok(())
}

#[cfg(test)]
#[path = "main_tests.rs"]
mod tests;
