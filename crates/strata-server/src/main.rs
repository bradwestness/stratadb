//! Composition root binary (`strata-node`).
//!
//! Supports zero-config local dev (`strata-node dev`), single-URL startup via
//! `STRATA_STORE_URL`, and full TOML configuration (`strata-node start --config`).

mod config;

use std::path::PathBuf;
use std::sync::Mutex;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::{Parser, Subcommand};
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_host::{FormattedJournal, SystemClock};
use strata_node::{NodeConfig, StrataNode, TierProfile};
use strata_substrate::memory::NoopTransport;
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

use crate::config::{
    CliLogAdapter, CliTierProfile, ConfiguredObjectStore, LogAdapterKind, LogDeviceConfig,
    ServerConfig, SubstrateSection, dev_config, parse_store_url,
};

#[derive(Debug, Parser)]
#[command(name = "strata-node", about = "StrataDB server node")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Starts a zero-config local development node (no containers or cloud credentials).
    Dev(DevArgs),
    /// Starts a node from a TOML config file and/or `STRATA_STORE_URL`.
    Start(StartArgs),
}

#[derive(Debug, clap::Args)]
struct DevArgs {
    /// Local data directory for `filesystem` mode.
    #[arg(long, default_value = ".strata-local")]
    data_dir: PathBuf,

    /// Run completely in memory instead of persisting to `--data-dir`.
    #[arg(long, default_value_t = false)]
    in_memory: bool,

    /// Node identifier.
    #[arg(long, default_value = "dev-1")]
    node_id: String,

    /// Zone label.
    #[arg(long, default_value = "local")]
    zone: String,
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

    /// Optional local directory for the `FormattedJournal` log device (`full` profile).
    #[arg(long, env = "STRATA_LOG_DIR")]
    log_dir: Option<PathBuf>,

    /// Durability adapter for `--log-dir` (`local-file` or `volume-file`).
    #[arg(long, value_enum, default_value = "local-file")]
    log_adapter: CliLogAdapter,
}

impl ObjectStore for ConfiguredObjectStore {
    fn redundancy(&self) -> Redundancy {
        match self {
            Self::Filesystem(s) => s.redundancy(),
            Self::Memory(s) => s.redundancy(),
            Self::Cloud(s) => s.redundancy(),
        }
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(s) => s.get(path, range).await,
            Self::Memory(s) => s.get(path, range).await,
            Self::Cloud(s) => s.get(path, range).await,
        }
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        match self {
            Self::Filesystem(s) => s.head(path).await,
            Self::Memory(s) => s.head(path).await,
            Self::Cloud(s) => s.head(path).await,
        }
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Filesystem(s) => s.put(path, body, mode).await,
            Self::Memory(s) => s.put(path, body, mode).await,
            Self::Cloud(s) => s.put(path, body, mode).await,
        }
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list(prefix, start_after).await,
            Self::Memory(s) => s.list(prefix, start_after).await,
            Self::Cloud(s) => s.list(prefix, start_after).await,
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Filesystem(s) => s.delete(path).await,
            Self::Memory(s) => s.delete(path).await,
            Self::Cloud(s) => s.delete(path).await,
        }
    }
}

struct ServerEnv {
    primary: ConfiguredObjectStore,
    log: Option<FormattedJournal>,
    clock: SystemClock,
    transport: NoopTransport,
    rng: Mutex<SmallRng>,
}

impl Env for ServerEnv {
    type PrimaryStore = ConfiguredObjectStore;
    type Log = FormattedJournal;
    type PeerTransport = NoopTransport;
    type EnvClock = SystemClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.primary
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.log.as_ref()
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self.rng.lock().expect("server rng mutex");
        f(&mut guard)
    }
}

fn resolve_start_config(args: StartArgs) -> Result<ServerConfig> {
    if let Some(config_path) = args.config {
        let raw = std::fs::read_to_string(&config_path)
            .with_context(|| format!("read config {}", config_path.display()))?;
        let mut cfg: ServerConfig = toml::from_str(&raw).context("parse TOML config")?;
        if let Some(url) = args.store_url {
            cfg.substrate.primary = parse_store_url(&url)?;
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
            cfg.substrate.log = Some(LogDeviceConfig {
                adapter: LogAdapterKind::from(args.log_adapter),
                path: log_dir,
            });
        }
        return Ok(cfg);
    }

    let Some(store_url) = args.store_url else {
        bail!("provide --config <file>, --store-url / STRATA_STORE_URL, or run `strata-node dev`");
    };

    let primary = parse_store_url(&store_url)?;
    let log = args.log_dir.map(|path| LogDeviceConfig {
        adapter: LogAdapterKind::from(args.log_adapter),
        path,
    });
    let node_id = args
        .node_id
        .unwrap_or_else(|| format!("node-{}", &Uuid::new_v4().simple().to_string()[..8]));
    let zone = args.zone.unwrap_or_else(|| "default".to_owned());

    Ok(ServerConfig {
        node: NodeConfig {
            node_id,
            zone,
            multi_zone: args.multi_zone,
            allow_volatile_log: false,
            default_profile: TierProfile::from(args.profile),
        },
        substrate: SubstrateSection { primary, log },
    })
}

fn boot_server(cfg: ServerConfig) -> Result<StrataNode<ServerEnv>> {
    let primary = ConfiguredObjectStore::from_config(&cfg.substrate.primary)?;
    let log = cfg
        .substrate
        .log
        .as_ref()
        .map(LogDeviceConfig::open)
        .transpose()?;
    let mut seed = [0_u8; 32];
    seed[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    let env = ServerEnv {
        primary,
        log,
        clock: SystemClock::new(),
        transport: NoopTransport,
        rng: Mutex::new(SmallRng::from_seed(seed)),
    };
    Ok(StrataNode::start(cfg.node, env)?)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();
    let cfg = match cli.command {
        Command::Dev(args) => dev_config(args.node_id, args.zone, &args.data_dir, args.in_memory),
        Command::Start(args) => resolve_start_config(args)?,
    };

    let node = boot_server(cfg)?;
    tracing::info!(
        node_id = %node.config().node_id,
        zone = %node.config().zone,
        profile = ?node.config().default_profile,
        redundancy = ?node.env().primary_store().redundancy(),
        "StrataDB node initialized (Phase 0 composition root)"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn dev_mode_boots_against_local_directory() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = dev_config("dev-test".to_owned(), "local".to_owned(), dir.path(), false);
        let node = boot_server(cfg).expect("dev node boots");
        assert_eq!(node.config().node_id, "dev-test");
        assert_eq!(node.config().default_profile, TierProfile::Object);
    }

    #[test]
    fn start_from_store_url_boots_without_toml() {
        let dir = TempDir::new().expect("tempdir");
        let cfg = resolve_start_config(StartArgs {
            config: None,
            store_url: Some(format!("file://{}", dir.path().display())),
            node_id: Some("url-node".to_owned()),
            zone: Some("z1".to_owned()),
            multi_zone: false,
            profile: CliTierProfile::Object,
            log_dir: None,
            log_adapter: CliLogAdapter::LocalFile,
        })
        .expect("resolve config");
        let node = boot_server(cfg).expect("node boots from URL");
        assert_eq!(node.config().node_id, "url-node");
    }

    #[test]
    fn full_profile_boots_with_formatted_journal_and_rejects_missing_log() {
        use strata_substrate::{DurabilityClass, LogDevice};

        let dir = TempDir::new().expect("tempdir");
        let store_dir = dir.path().join("store");
        let journal_dir = dir.path().join("journal");

        let cfg = resolve_start_config(StartArgs {
            config: None,
            store_url: Some(format!("file://{}", store_dir.display())),
            node_id: Some("full-node".to_owned()),
            zone: Some("z1".to_owned()),
            multi_zone: false,
            profile: CliTierProfile::Full,
            log_dir: Some(journal_dir),
            log_adapter: CliLogAdapter::VolumeFile,
        })
        .expect("resolve config");
        let node = boot_server(cfg).expect("full profile boots with volume journal");
        let log = node.env().log_device().expect("log device attached");
        assert_eq!(log.durability(), DurabilityClass::Volume);

        // Without --log-dir, full profile must fail startup cleanly.
        let missing_cfg = resolve_start_config(StartArgs {
            config: None,
            store_url: Some(format!("file://{}", store_dir.display())),
            node_id: Some("full-node-no-log".to_owned()),
            zone: Some("z1".to_owned()),
            multi_zone: false,
            profile: CliTierProfile::Full,
            log_dir: None,
            log_adapter: CliLogAdapter::LocalFile,
        })
        .expect("resolve config");
        assert!(boot_server(missing_cfg).is_err());
    }
}
