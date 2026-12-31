//! Configuration and `STRATA_STORE_URL` parsing for `strata-node`.

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_host::{
    FilesystemObjectStore, FormattedJournal, JournalConfig, JournalDurability, PartitionJournal,
};
use strata_node::archive::ArchivePartition;
use strata_node::coord::RetentionClass;
use strata_node::{NodeConfig, TierProfile};
use strata_substrate::Redundancy;
use strata_substrate::memory::{MemoryLogDevice, MemoryObjectStore};
use url::Url;

use crate::env::{ConfiguredLogDevice, ConfiguredObjectStore};

mod dr;
mod journal_reclaim;
mod kms;
mod security;
#[cfg(test)]
mod tests;
pub use dr::{
    DEFAULT_MIRROR_DEBOUNCE_MS, DEFAULT_MIRROR_RECONCILE_INTERVAL_SECS,
    DEFAULT_REPLICA_POLL_INTERVAL_MS, DEFAULT_WITNESS_LEASE_TTL_MS,
    DEFAULT_WITNESS_RENEW_INTERVAL_MS, DEFAULT_WITNESS_SAFETY_MARGIN_MS,
    DEFAULT_WITNESS_TAKEOVER_GRACE_MS, DrConfig, DrRole, DrWitnessConfig,
};
pub use journal_reclaim::JournalReclaim;
pub use journal_reclaim::JournalReclaim as CloudJournalReclaim;
pub(crate) use journal_reclaim::default_cloud_journal_reclaim_authority_timeout_secs;
pub use security::{
    AuthConfig, DEFAULT_JWKS_REFRESH_INTERVAL_SECS, DEFAULT_KMS_CACHE_TTL_SECS, KmsConfig,
    KmsProviderKind, SecurityConfig, TlsConfig,
};

/// Default local gRPC listen address (`127.0.0.1:7000`).
pub const DEFAULT_LISTEN_ADDR: &str = "127.0.0.1:7000";

/// Default partition identifier hosted in single-partition Phase 1 mode.
pub const DEFAULT_PARTITION_ID: &str = "p0";

/// Default namespace hosted in single-partition Phase 1 mode.
pub const DEFAULT_NAMESPACE: &str = "default";

/// Default keyspace hosted in single-partition Phase 1 mode.
pub const DEFAULT_KEYSPACE: &str = "default";

/// CLI-selectable storage tier profile.
#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum CliTierProfile {
    Object,
    MemoryObject,
    Full,
}

impl From<CliTierProfile> for TierProfile {
    fn from(value: CliTierProfile) -> Self {
        match value {
            CliTierProfile::Object => Self::Object,
            CliTierProfile::MemoryObject => Self::MemoryObject,
            CliTierProfile::Full => Self::Full,
        }
    }
}

/// CLI-selectable legacy or shared journal adapter.
#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum CliLogAdapter {
    LocalFile,
    VolumeFile,
    SharedLocalFile,
    SharedVolumeFile,
}

impl From<CliLogAdapter> for LogAdapterKind {
    fn from(value: CliLogAdapter) -> Self {
        match value {
            CliLogAdapter::LocalFile => Self::LocalFile,
            CliLogAdapter::VolumeFile => Self::VolumeFile,
            CliLogAdapter::SharedLocalFile => Self::SharedLocalFile,
            CliLogAdapter::SharedVolumeFile => Self::SharedVolumeFile,
        }
    }
}

/// CLI-selectable built-in Web Console mode (`GET /`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum WebUiMode {
    /// Read-only observability & operations portal (default in production `start`).
    #[default]
    Observability,
    /// Observability portal plus read-only Document Explorer (browse/scan only, no writes).
    ReadOnly,
    /// Observability portal plus read/write Document Explorer (`Scan`/`Put`; default in `dev`).
    Full,
    /// Disable `GET /` completely (`404 Not Found`); `/healthz`, `/readyz`, and `/metrics` remain active.
    Disabled,
}

/// Top-level TOML configuration file for `strata-node`.
#[derive(Debug, Deserialize, Serialize)]
pub struct ServerConfig {
    pub node: NodeConfig,
    pub substrate: SubstrateSection,
    #[serde(default)]
    pub network: NetworkConfig,
    #[serde(default)]
    pub dr: DrConfig,
}

/// Networking, peer directory, and single-partition bootstrap settings (`[network]`).
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)]
pub struct NetworkConfig {
    /// Socket address to bind the gRPC listener on (e.g. `127.0.0.1:7000` or `127.0.0.1:0`).
    #[serde(default = "default_listen_addr")]
    pub listen_addr: String,
    /// Optional HTTP/JSON + Connect + SSE + Web Inspector + `/readyz` + `/metrics` listen address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_listen_addr: Option<String>,
    /// Address advertised to peers and clients (defaults to bound `listen_addr`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advertise_addr: Option<String>,
    /// Static peer endpoint directory mapping `node_id -> addr` (`host:port` or `http://...`).
    #[serde(default)]
    pub peers: BTreeMap<String, String>,
    /// Partition identifier hosted by this node.
    #[serde(default = "default_partition_id")]
    pub partition_id: String,
    /// Namespace served by this partition.
    #[serde(default = "default_namespace")]
    pub namespace: String,
    /// Keyspace served by this partition.
    #[serde(default = "default_keyspace")]
    pub keyspace: String,
    /// Initial replica membership when bootstrapping a brand-new `PartitionHead` (defaults to `[node_id]`).
    #[serde(default)]
    pub replicas: BTreeSet<String>,
    /// Optional initial owner `node_id` when bootstrapping a brand-new `PartitionHead` (defaults to `node.node_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_owner: Option<String>,
    /// Optional tuple prefix depth defining atomic transaction groups for `Batch`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_depth: Option<usize>,
    /// Require a verified segment before acknowledging degraded full-profile mutations.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub require_degraded_archive: bool,
    /// Make live degraded owners wait for a protected shared segment before publishing A5.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub staged_a5: bool,
    /// Cut over to the continuously protected shared archive for synchronous A5.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared_only_a5: bool,
    /// Allow protected staged and shared A5 journal reclamation, including earlier staged quorum cuts.
    #[serde(default)]
    pub staged_a5_journal_reclaim: JournalReclaim,
    /// Reclaim verified shared journal segments when using a cloud primary store.
    #[serde(default)]
    pub cloud_journal_reclaim: CloudJournalReclaim,
    /// Maximum seconds for each cloud cut pin or durable head refresh.
    #[serde(default = "default_cloud_journal_reclaim_authority_timeout_secs")]
    pub cloud_journal_reclaim_authority_timeout_secs: NonZeroU32,
    /// Enable automatic takeover for archive streams that the operator verifies
    /// have been continuously protected against deletion and replacement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protected_archive: Option<ProtectedArchiveConfig>,
    /// Optional TLS/mTLS and OIDC/RBAC security settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security: Option<Box<SecurityConfig>>,
    /// Enable live automatic replication shrink/regrow and standard RF=2/RF=3 failover watchdog.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub enable_auto_membership: bool,
    /// Built-in Web Console mode served at `GET /` (`observability`, `full`, or `disabled`).
    #[serde(default)]
    pub web_ui: WebUiMode,
}

/// Operator-verified protection for full-profile archives in one generation.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProtectedArchiveConfig {
    pub generation: NonZeroU64,
    pub retention_classes: BTreeSet<RetentionClass>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub historical: Vec<HistoricalArchiveConfig>,
}

/// An explicit retention class assignment for a historical activation.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalArchiveConfig {
    pub epoch: NonZeroU64,
    pub retention_classes: BTreeSet<RetentionClass>,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_listen_addr(),
            http_listen_addr: None,
            advertise_addr: None,
            peers: BTreeMap::new(),
            partition_id: default_partition_id(),
            namespace: default_namespace(),
            keyspace: default_keyspace(),
            replicas: BTreeSet::new(),
            initial_owner: None,
            group_depth: None,
            require_degraded_archive: false,
            staged_a5: false,
            shared_only_a5: false,
            staged_a5_journal_reclaim: JournalReclaim::Disabled,
            cloud_journal_reclaim: CloudJournalReclaim::Disabled,
            cloud_journal_reclaim_authority_timeout_secs:
                default_cloud_journal_reclaim_authority_timeout_secs(),
            protected_archive: None,
            security: None,
            enable_auto_membership: false,
            web_ui: WebUiMode::Observability,
        }
    }
}

impl NetworkConfig {
    pub(crate) const fn stages_a5(&self) -> bool {
        self.staged_a5 || self.shared_only_a5
    }

    pub(crate) fn validate_identifiers(&self) -> Result<()> {
        strata_proto::peer_codec::validate_identifier("partition_id", &self.partition_id)
            .context("invalid network.partition_id")?;
        strata_proto::peer_codec::validate_identifier("namespace", &self.namespace)
            .context("invalid network.namespace")?;
        strata_proto::peer_codec::validate_identifier("keyspace", &self.keyspace)
            .context("invalid network.keyspace")?;
        if let Some(owner) = &self.initial_owner {
            strata_proto::peer_codec::validate_identifier("initial_owner", owner)
                .context("invalid network.initial_owner")?;
        }
        for replica in &self.replicas {
            strata_proto::peer_codec::validate_identifier("replicas", replica)
                .context("invalid network.replicas entry")?;
        }
        Ok(())
    }
}

fn default_listen_addr() -> String {
    DEFAULT_LISTEN_ADDR.to_owned()
}

fn default_partition_id() -> String {
    DEFAULT_PARTITION_ID.to_owned()
}

fn default_namespace() -> String {
    DEFAULT_NAMESPACE.to_owned()
}

fn default_keyspace() -> String {
    DEFAULT_KEYSPACE.to_owned()
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SubstrateSection {
    pub primary: PrimaryStoreConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secondary: Option<PrimaryStoreConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log: Option<LogDeviceConfig>,
}

/// Optional host log device configuration (`[substrate.log]`).
#[derive(Debug, Deserialize, Serialize)]
pub struct LogDeviceConfig {
    pub adapter: LogAdapterKind,
    #[serde(default)]
    pub path: PathBuf,
}

/// Supported host log device adapters (`LD5`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum LogAdapterKind {
    LocalFile,
    VolumeFile,
    SharedLocalFile,
    SharedVolumeFile,
    /// Volatile in-memory log device (permitted only when `node.allow_volatile_log` is enabled).
    Memory,
}

impl LogDeviceConfig {
    /// Opens the configured [`ConfiguredLogDevice`] for the default partition.
    pub fn open(&self) -> Result<ConfiguredLogDevice> {
        self.open_for_partition(DEFAULT_PARTITION_ID)
    }

    /// Opens the configured log device for the authoritative partition name.
    pub fn open_for_partition(&self, partition: &str) -> Result<ConfiguredLogDevice> {
        match self.adapter {
            LogAdapterKind::LocalFile => Ok(ConfiguredLogDevice::Formatted(
                FormattedJournal::open_local(&self.path)?,
            )),
            LogAdapterKind::VolumeFile => Ok(ConfiguredLogDevice::Formatted(
                FormattedJournal::open_volume(&self.path)?,
            )),
            LogAdapterKind::SharedLocalFile => {
                self.open_shared(partition, JournalDurability::LocalNode)
            }
            LogAdapterKind::SharedVolumeFile => {
                self.open_shared(partition, JournalDurability::PersistentVolume)
            }
            LogAdapterKind::Memory => Ok(ConfiguredLogDevice::Memory(MemoryLogDevice::new())),
        }
    }

    fn open_shared(
        &self,
        name: &str,
        durability: JournalDurability,
    ) -> Result<ConfiguredLogDevice> {
        let partition = ArchivePartition::parse(name)
            .with_context(|| format!("invalid shared journal partition name {name:?}"))?;
        let config = JournalConfig {
            durability,
            ..JournalConfig::default()
        };
        let handle = PartitionJournal::open_bound(&self.path, config, partition.frame_id(), name)
            .with_context(|| {
            format!("open shared journal {} for {name:?}", self.path.display())
        })?;
        Ok(ConfiguredLogDevice::Shared(handle))
    }
}

impl LogAdapterKind {
    pub(super) const fn shared(self) -> bool {
        matches!(self, Self::SharedLocalFile | Self::SharedVolumeFile)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum PrimaryStoreConfig {
    Filesystem(FilesystemConfig),
    Memory(MemoryConfig),
    Cloud(CloudStoreConfig),
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct FilesystemConfig {
    pub adapter: FilesystemTag,
    pub path: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum FilesystemTag {
    Filesystem,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct MemoryConfig {
    pub adapter: MemoryTag,
    #[serde(default = "default_single_zone")]
    pub redundancy: Redundancy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum MemoryTag {
    Memory,
}

const fn default_single_zone() -> Redundancy {
    Redundancy::SingleZone
}

/// Parses a `node_id=addr` CLI flag pair.
pub fn parse_peer_arg(raw: &str) -> Result<(String, String)> {
    let Some((id, addr)) = raw.split_once('=') else {
        bail!("invalid --peer value {raw:?}; expected format <node_id>=<addr>");
    };
    if id.is_empty() || addr.is_empty() {
        bail!("invalid --peer value {raw:?}; node_id and addr must be non-empty");
    }
    Ok((id.to_owned(), addr.to_owned()))
}

/// Parses any supported `STRATA_STORE_URL` (`file://`, `memory://`, `s3://`, `gs://`, `az://`).
pub fn parse_store_url(raw: &str) -> Result<PrimaryStoreConfig> {
    let parsed = Url::parse(raw).with_context(|| format!("invalid store URL {raw:?}"))?;
    match parsed.scheme() {
        "file" => {
            let path = parsed
                .to_file_path()
                .map_err(|()| anyhow::anyhow!("invalid file:// store URL {raw:?}"))?;
            Ok(PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path,
            }))
        }
        "memory" => {
            let redundancy = parsed
                .query_pairs()
                .find(|(k, _)| k == "redundancy")
                .map(|(_, v)| match v.as_ref() {
                    "multi-zone" => Ok(Redundancy::MultiZone),
                    "single-zone" => Ok(Redundancy::SingleZone),
                    other => bail!("invalid redundancy {other:?} in memory URL"),
                })
                .transpose()?
                .unwrap_or(Redundancy::SingleZone);
            Ok(PrimaryStoreConfig::Memory(MemoryConfig {
                adapter: MemoryTag::Memory,
                redundancy,
            }))
        }
        _ => Ok(PrimaryStoreConfig::Cloud(CloudStoreConfig::from_url(raw)?)),
    }
}

impl ConfiguredObjectStore {
    /// Instantiates the configured primary store adapter.
    pub fn from_config(cfg: &PrimaryStoreConfig) -> Result<Self> {
        match cfg {
            PrimaryStoreConfig::Filesystem(fs_cfg) => {
                let _ = &fs_cfg.adapter;
                Ok(Self::Filesystem(FilesystemObjectStore::open(&fs_cfg.path)?))
            }
            PrimaryStoreConfig::Memory(mem_cfg) => {
                let _ = &mem_cfg.adapter;
                Ok(Self::Memory(MemoryObjectStore::new(mem_cfg.redundancy)))
            }
            PrimaryStoreConfig::Cloud(cloud_cfg) => {
                Ok(Self::Cloud(CloudObjectStore::from_config(cloud_cfg)?))
            }
        }
    }
}

/// Builds a zero-config local development [`ServerConfig`].
#[must_use]
pub fn dev_config(node_id: String, zone: String, data_dir: &Path, in_memory: bool) -> ServerConfig {
    let (primary, log) = if in_memory {
        (
            PrimaryStoreConfig::Memory(MemoryConfig {
                adapter: MemoryTag::Memory,
                redundancy: Redundancy::SingleZone,
            }),
            Some(LogDeviceConfig {
                adapter: LogAdapterKind::Memory,
                path: PathBuf::new(),
            }),
        )
    } else {
        (
            PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: data_dir.join("store"),
            }),
            Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: data_dir.join("journal"),
            }),
        )
    };
    ServerConfig {
        node: NodeConfig {
            node_id,
            zone,
            multi_zone: false,
            allow_volatile_log: in_memory,
            default_profile: TierProfile::Full,
        },
        substrate: SubstrateSection {
            primary,
            secondary: None,
            log,
        },
        network: NetworkConfig {
            web_ui: WebUiMode::Full,
            ..NetworkConfig::default()
        },
        dr: DrConfig::default(),
    }
}
