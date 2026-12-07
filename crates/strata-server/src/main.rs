//! Composition root binary (`strata-node`).
//!
//! Reads TOML configuration, instantiates the selected pluggable substrate
//! adapters via static enum dispatch, validates startup capability invariants,
//! and boots [`strata_node::StrataNode`].

use std::path::PathBuf;
use std::sync::Mutex;

use anyhow::{Context, Result};
use bytes::Bytes;
use clap::Parser;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use serde::Deserialize;
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_host::{FilesystemObjectStore, SystemClock};
use strata_node::{NodeConfig, StrataNode};
use strata_substrate::memory::{MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(name = "strata-node", about = "StrataDB server node")]
struct Cli {
    /// Path to TOML node configuration file.
    #[arg(long, default_value = "strata.toml")]
    config: PathBuf,
}

#[derive(Debug, Deserialize)]
struct ServerConfig {
    node: NodeConfig,
    substrate: SubstrateSection,
}

#[derive(Debug, Deserialize)]
struct SubstrateSection {
    primary: PrimaryStoreConfig,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum PrimaryStoreConfig {
    Filesystem(FilesystemConfig),
    Memory(MemoryConfig),
    Cloud(CloudStoreConfig),
}

#[derive(Debug, Deserialize)]
struct FilesystemConfig {
    adapter: FilesystemTag,
    path: PathBuf,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum FilesystemTag {
    Filesystem,
}

#[derive(Debug, Deserialize)]
struct MemoryConfig {
    adapter: MemoryTag,
    #[serde(default = "default_single_zone")]
    redundancy: Redundancy,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum MemoryTag {
    Memory,
}

const fn default_single_zone() -> Redundancy {
    Redundancy::SingleZone
}

/// Static-dispatch enum over compiled-in [`ObjectStore`] adapters.
enum ConfiguredObjectStore {
    Filesystem(FilesystemObjectStore),
    Memory(MemoryObjectStore),
    Cloud(CloudObjectStore),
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
    clock: SystemClock,
    transport: NoopTransport,
    rng: Mutex<SmallRng>,
}

impl Env for ServerEnv {
    type PrimaryStore = ConfiguredObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = SystemClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.primary
    }

    fn log_device(&self) -> Option<&Self::Log> {
        None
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

fn build_primary_store(cfg: &PrimaryStoreConfig) -> Result<ConfiguredObjectStore> {
    match cfg {
        PrimaryStoreConfig::Filesystem(fs_cfg) => {
            let _ = &fs_cfg.adapter;
            Ok(ConfiguredObjectStore::Filesystem(
                FilesystemObjectStore::open(&fs_cfg.path)?,
            ))
        }
        PrimaryStoreConfig::Memory(mem_cfg) => {
            let _ = &mem_cfg.adapter;
            Ok(ConfiguredObjectStore::Memory(MemoryObjectStore::new(
                mem_cfg.redundancy,
            )))
        }
        PrimaryStoreConfig::Cloud(cloud_cfg) => Ok(ConfiguredObjectStore::Cloud(
            CloudObjectStore::from_config(cloud_cfg)?,
        )),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();
    let raw = std::fs::read_to_string(&cli.config)
        .with_context(|| format!("read config {}", cli.config.display()))?;
    let cfg: ServerConfig = toml::from_str(&raw).context("parse TOML config")?;

    let primary = build_primary_store(&cfg.substrate.primary)?;
    let mut seed = [0_u8; 32];
    seed[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    let env = ServerEnv {
        primary,
        clock: SystemClock::new(),
        transport: NoopTransport,
        rng: Mutex::new(SmallRng::from_seed(seed)),
    };

    let node = StrataNode::start(cfg.node, env)?;
    tracing::info!(
        node_id = %node.config().node_id,
        zone = %node.config().zone,
        profile = ?node.config().default_profile,
        "StrataDB node initialized (Phase 0 composition root)"
    );
    Ok(())
}
