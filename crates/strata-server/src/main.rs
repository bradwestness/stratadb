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
use strata_server::healthcheck::{default_readyz_url, probe_ready, wait_for_shutdown_signal};
use strata_server::observability::{LogFormat, OtlpConfig, init_tracing};
use strata_server::{
    CliLogAdapter, CliTierProfile, LogAdapterKind, LogDeviceConfig, NetworkConfig, RunningNode,
    ServerConfig, SubstrateSection, dev_config, parse_peer_arg, parse_store_url,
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
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut otlp = init_tracing(cli.log_format, OtlpConfig::from_env());

    let cfg = match cli.command {
        Command::Healthcheck(args) => {
            let url = args.url.unwrap_or_else(|| {
                default_readyz_url(std::env::var("STRATA_HTTP_ADDR").ok().as_deref())
            });
            return probe_ready(&url, Duration::from_millis(args.timeout_ms.max(1))).await;
        }
        Command::Dev(args) => {
            let mut cfg = dev_config(args.node_id, args.zone, &args.data_dir, args.in_memory);
            cfg.network.listen_addr = args.listen_addr;
            cfg.network.http_listen_addr = args.http_addr;
            cfg
        }
        Command::Start(args) => resolve_start_config(args)?,
    };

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
mod tests {
    use strata_server::boot_node;
    use strata_substrate::{DurabilityClass, LogDevice};
    use tempfile::TempDir;

    use super::*;

    fn empty_start_args() -> StartArgs {
        StartArgs {
            config: None,
            store_url: None,
            node_id: None,
            zone: None,
            multi_zone: false,
            profile: CliTierProfile::Object,
            log_dir: None,
            log_adapter: None,
            listen_addr: None,
            http_addr: None,
            advertise_addr: None,
            peers: Vec::new(),
            partition_id: None,
        }
    }

    #[test]
    fn journal_path_override_keeps_the_configured_adapter_by_default() {
        let dir = TempDir::new().unwrap();
        let config_path = dir.path().join("node.toml");
        let log_path = dir.path().join("volume").join("journal");
        let mut cfg = dev_config("node-a".into(), "local".into(), dir.path(), false);
        cfg.substrate.log.as_mut().unwrap().adapter = LogAdapterKind::SharedVolumeFile;
        std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();

        let resolve = |extra_flags: &[&str]| {
            let args = Cli::try_parse_from(
                [
                    "strata-node",
                    "start",
                    "--config",
                    config_path.to_str().unwrap(),
                    "--store-url",
                    "memory://",
                    "--log-dir",
                    log_path.to_str().unwrap(),
                ]
                .into_iter()
                .chain(extra_flags.iter().copied()),
            )
            .unwrap();
            let Command::Start(args) = args.command else {
                panic!("expected the start command");
            };
            resolve_start_config(args).unwrap().substrate.log.unwrap()
        };

        let path_only = resolve(&[]);
        assert_eq!(path_only.path, log_path);
        assert_eq!(path_only.adapter, LogAdapterKind::SharedVolumeFile);
        let explicit = resolve(&["--log-adapter", "shared-local-file"]);
        assert_eq!(explicit.path, log_path);
        assert_eq!(explicit.adapter, LogAdapterKind::SharedLocalFile);

        cfg.substrate.log = None;
        std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();
        let fallback = resolve(&[]);
        assert_eq!(fallback.path, log_path);
        assert_eq!(fallback.adapter, LogAdapterKind::LocalFile);
    }

    #[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
    #[test]
    fn dev_mode_boots_against_local_directory() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = dev_config("dev-test".to_owned(), "local".to_owned(), dir.path(), false);
        let node = boot_node(&cfg).expect("dev node boots");
        assert_eq!(node.config().node_id, "dev-test");
        assert_eq!(node.config().default_profile, TierProfile::Full);
        assert_eq!(
            node.env().log_device().expect("log device").durability(),
            DurabilityClass::Node
        );
    }

    #[test]
    fn protected_archive_rejects_a_different_primary_store_override() {
        let dir = TempDir::new().expect("tempdir");
        let config_path = dir.path().join("node.toml");
        let mut cfg = dev_config("node-a".into(), "local".into(), dir.path(), false);
        let protection = r#"generation = 1
retention_classes = ["standard"]"#;
        cfg.network.protected_archive = Some(toml::from_str(protection).unwrap());
        std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();

        let original = dir.path().join("store");
        let replacement = dir.path().join("replacement");
        let resolve = |path: &std::path::Path| {
            let mut args = empty_start_args();
            args.config = Some(config_path.clone());
            args.store_url = Some(url::Url::from_file_path(path).unwrap().to_string());
            resolve_start_config(args)
        };
        assert!(
            resolve(&original)
                .unwrap()
                .network
                .protected_archive
                .is_some()
        );
        let error = resolve(&replacement).unwrap_err();
        assert!(error.to_string().contains("network.protected_archive"));

        cfg.network.protected_archive = None;
        std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();
        let resolved = resolve(&replacement).unwrap();
        assert!(matches!(resolved.substrate.primary,
            strata_server::PrimaryStoreConfig::Filesystem(store) if store.path == replacement
        ));
    }

    #[test]
    fn protected_archive_rejects_a_different_partition_override() {
        let dir = TempDir::new().expect("tempdir");
        let config_path = dir.path().join("node.toml");
        let mut cfg = dev_config("node-a".into(), "local".into(), dir.path(), false);
        cfg.network.partition_id = "orders".to_owned();
        cfg.network.protected_archive =
            Some(toml::from_str("generation = 1\nretention_classes = [\"standard\"]").unwrap());
        std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();

        let resolve = |partition: &str| {
            let mut args = empty_start_args();
            args.config = Some(config_path.clone());
            args.partition_id = Some(partition.to_owned());
            resolve_start_config(args)
        };
        let matching = resolve("orders").unwrap();
        assert_eq!(matching.network.partition_id, "orders");
        assert!(matching.network.protected_archive.is_some());
        let error = resolve("p0").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("must match network.partition_id")
        );

        cfg.network.protected_archive = None;
        std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();
        assert_eq!(resolve("p0").unwrap().network.partition_id, "p0");
    }

    #[test]
    fn dev_mode_boots_in_memory() {
        let dir = TempDir::new().expect("tempdir");
        let mem_cfg = dev_config("dev-mem".to_owned(), "local".to_owned(), dir.path(), true);
        let mem_node = boot_node(&mem_cfg).expect("in-memory dev node boots");
        assert_eq!(
            mem_node
                .env()
                .log_device()
                .expect("mem log device")
                .durability(),
            DurabilityClass::Process
        );
    }

    #[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
    #[test]
    fn start_from_store_url_boots_without_toml() {
        let dir = TempDir::new().expect("tempdir");
        let mut args = empty_start_args();
        args.store_url = Some(format!("file://{}", dir.path().display()));
        args.node_id = Some("url-node".to_owned());
        args.zone = Some("z1".to_owned());
        args.peers = vec!["peer-2=127.0.0.1:7102".to_owned()];

        let cfg = resolve_start_config(args).expect("resolve config");
        let node = boot_node(&cfg).expect("node boots from URL");
        assert_eq!(node.config().node_id, "url-node");
        assert_eq!(
            node.env().transport().peer_addr("peer-2").as_deref(),
            Some("http://127.0.0.1:7102")
        );
    }

    #[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
    #[test]
    fn full_profile_boots_with_formatted_journal_and_rejects_missing_log() {
        let dir = TempDir::new().expect("tempdir");
        let store_dir = dir.path().join("store");
        let journal_dir = dir.path().join("journal");

        let mut args = empty_start_args();
        args.store_url = Some(format!("file://{}", store_dir.display()));
        args.node_id = Some("full-node".to_owned());
        args.zone = Some("z1".to_owned());
        args.profile = CliTierProfile::Full;
        args.log_dir = Some(journal_dir);
        args.log_adapter = Some(CliLogAdapter::VolumeFile);

        let cfg = resolve_start_config(args).expect("resolve config");
        let node = boot_node(&cfg).expect("full profile boots with volume journal");
        let log = node.env().log_device().expect("log device attached");
        assert_eq!(log.durability(), DurabilityClass::Volume);

        // Without --log-dir, full profile must fail startup cleanly.
        let mut missing_args = empty_start_args();
        missing_args.store_url = Some(format!("file://{}", store_dir.display()));
        missing_args.node_id = Some("full-node-no-log".to_owned());
        missing_args.zone = Some("z1".to_owned());
        missing_args.profile = CliTierProfile::Full;
        let missing_cfg = resolve_start_config(missing_args).expect("resolve config");
        assert!(boot_node(&missing_cfg).is_err());
    }
}
