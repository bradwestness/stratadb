//! Concrete host [`Env`] wiring (`ConfiguredObjectStore`, `ConfiguredLogDevice`,
//! `TonicPeerTransport`, and `SystemClock`).

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};

use anyhow::{Result, ensure};
use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_cloud::CloudObjectStore;
use strata_host::{
    FilesystemObjectStore, FormattedJournal, PartitionJournal, SystemClock, TonicPeerTransport,
    TonicTransportConfig,
};
use strata_node::{StrataNode, TierProfile};
use strata_substrate::memory::{MemoryLogDevice, MemoryObjectStore};
use strata_substrate::{
    ByteRange, ChildObjectPage, ChildPrefixPage, DurabilityClass, Env, Epoch, LogDevice, LogEntry,
    LogError, LogPoint, LogPosition, LogRecoveryCheckpoint, LogReplayAnchor, LogReplayPage,
    LogReplayView, Object, ObjectMeta, ObjectPath, ObjectStore, PutAdmission, PutMode, Redundancy,
    ReplicaMeta, SharedPrimaryStore, StoreError, Stored,
};
use uuid::Uuid;

use crate::config::ServerConfig;

/// Static-dispatch enum over compiled-in [`ObjectStore`] adapters.
pub enum ConfiguredObjectStore {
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

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(store) => store.get_for_readback(path, range).await,
            Self::Cloud(store) => store.get_for_readback(path, range).await,
            Self::Memory(store) => store.get_for_readback(path, range).await,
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

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        match self {
            Self::Filesystem(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Memory(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Cloud(s) => s.put_admitted(path, body, mode, admission).await,
        }
    }

    async fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Filesystem(store) => store.put_background(path, body, mode).await,
            _ => self.put(path, body, mode).await,
        }
    }

    async fn put_admitted_background<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        match self {
            Self::Filesystem(store) => {
                store
                    .put_admitted_background(path, body, mode, admission)
                    .await
            }
            _ => self.put_admitted(path, body, mode, admission).await,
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

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(store) => {
                store
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
            Self::Memory(store) => {
                store
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
            Self::Cloud(store) => {
                store
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
        }
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_prefixes(prefix).await,
            Self::Memory(s) => s.list_child_prefixes(prefix).await,
            Self::Cloud(s) => s.list_child_prefixes(prefix).await,
        }
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Memory(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Cloud(s) => s.list_child_prefixes_page(prefix, continuation).await,
        }
    }
}

/// Static-dispatch enum over the host journal and memory log adapters.
pub enum ConfiguredLogDevice {
    Formatted(FormattedJournal),
    Shared(PartitionJournal),
    Memory(MemoryLogDevice),
}

impl LogDevice for ConfiguredLogDevice {
    fn durability(&self) -> DurabilityClass {
        match self {
            Self::Formatted(l) => l.durability(),
            Self::Shared(l) => l.durability(),
            Self::Memory(l) => l.durability(),
        }
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.append(truncate_after, entries).await,
            Self::Shared(l) => l.append(truncate_after, entries).await,
            Self::Memory(l) => l.append(truncate_after, entries).await,
        }
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.reset(base).await,
            Self::Shared(l) => l.reset(base).await,
            Self::Memory(l) => l.reset(base).await,
        }
    }

    async fn append_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        match self {
            Self::Shared(log) => {
                log.append_with_replay_anchor(anchor, epoch, truncate_after, entries)
                    .await
            }
            Self::Formatted(_) | Self::Memory(_) => Err(LogError::ReplayAnchorChanged),
        }
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        match self {
            Self::Formatted(l) => l.read(from, max).await,
            Self::Shared(l) => l.read(from, max).await,
            Self::Memory(l) => l.read(from, max).await,
        }
    }

    async fn read_for_replay(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayPage, LogError> {
        match self {
            Self::Formatted(log) => log.read_for_replay(from, max).await,
            Self::Shared(log) => log.read_for_replay(from, max).await,
            Self::Memory(log) => log.read_for_replay(from, max).await,
        }
    }

    async fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayView, LogError> {
        match self {
            Self::Formatted(log) => log.read_replay_view(from, max).await,
            Self::Shared(log) => log.read_replay_view(from, max).await,
            Self::Memory(log) => log.read_replay_view(from, max).await,
        }
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        match self {
            Self::Shared(log) => log.with_replay_anchor(inspect),
            Self::Formatted(log) => log.with_replay_anchor(inspect),
            Self::Memory(log) => log.with_replay_anchor(inspect),
        }
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.trim_before(position).await,
            Self::Shared(l) => l.trim_before(position).await,
            Self::Memory(l) => l.trim_before(position).await,
        }
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.save_meta(meta).await,
            Self::Shared(l) => l.save_meta(meta).await,
            Self::Memory(l) => l.save_meta(meta).await,
        }
    }

    async fn save_meta_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        meta: &ReplicaMeta,
    ) -> Result<(), LogError> {
        match self {
            Self::Shared(log) => log.save_meta_with_replay_anchor(anchor, meta).await,
            Self::Formatted(_) | Self::Memory(_) => Err(LogError::ReplayAnchorChanged),
        }
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        match self {
            Self::Formatted(l) => l.load_meta().await,
            Self::Shared(l) => l.load_meta().await,
            Self::Memory(l) => l.load_meta().await,
        }
    }

    fn with_promised_epoch(
        &self,
        epoch: Epoch,
        install: impl FnOnce() -> bool,
    ) -> Result<Option<bool>, LogError> {
        match self {
            Self::Formatted(log) => log.with_promised_epoch(epoch, install),
            Self::Shared(log) => log.with_promised_epoch(epoch, install),
            Self::Memory(log) => log.with_promised_epoch(epoch, install),
        }
    }

    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        match self {
            Self::Formatted(log) => log.with_promised_replay_anchor(epoch, inspect),
            Self::Shared(log) => log.with_promised_replay_anchor(epoch, inspect),
            Self::Memory(log) => log.with_promised_replay_anchor(epoch, inspect),
        }
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        match self {
            Self::Formatted(l) => l.save_recovery_checkpoint(checkpoint).await,
            Self::Shared(l) => l.save_recovery_checkpoint(checkpoint).await,
            Self::Memory(l) => l.save_recovery_checkpoint(checkpoint).await,
        }
    }

    async fn load_recovery_checkpoint(&self) -> Result<Option<LogRecoveryCheckpoint>, LogError> {
        match self {
            Self::Formatted(l) => l.load_recovery_checkpoint().await,
            Self::Shared(l) => l.load_recovery_checkpoint().await,
            Self::Memory(l) => l.load_recovery_checkpoint().await,
        }
    }
}

/// Production host environment bundling object storage, journal, live gRPC transport, clock, and RNG.
pub struct ServerEnv {
    primary: Arc<ConfiguredObjectStore>,
    log: Option<ConfiguredLogDevice>,
    log_partition: Option<String>,
    clock: Arc<SystemClock>,
    transport: TonicPeerTransport,
    rng: Mutex<SmallRng>,
    local_identity: Option<(String, NonZeroU64)>,
}

impl ServerEnv {
    /// Constructs a [`ServerEnv`] from already-opened substrate adapters.
    #[must_use]
    pub fn new(
        primary: ConfiguredObjectStore,
        log: Option<ConfiguredLogDevice>,
        transport: TonicPeerTransport,
    ) -> Self {
        let mut seed = [0_u8; 32];
        seed[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        seed[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        Self {
            primary: Arc::new(primary),
            log,
            log_partition: None,
            clock: Arc::new(SystemClock::new()),
            transport,
            rng: Mutex::new(SmallRng::from_seed(seed)),
            local_identity: None,
        }
    }

    pub(crate) fn set_local_identity(&mut self, node_id: String, incarnation: NonZeroU64) {
        self.local_identity = Some((node_id, incarnation));
    }

    /// Identifies the partition whose journal was supplied to this environment.
    #[must_use]
    pub fn with_log_partition(mut self, partition_id: String) -> Self {
        self.log_partition = Some(partition_id);
        self
    }
}

impl Env for ServerEnv {
    type PrimaryStore = ConfiguredObjectStore;
    type Log = ConfiguredLogDevice;
    type PeerTransport = TonicPeerTransport;
    type EnvClock = SystemClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.primary
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.log.as_ref()
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        self.log
            .as_ref()
            .filter(|_| self.log_partition.as_deref() == Some(partition_id))
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.local_identity
            .as_ref()
            .filter(|(id, _)| id == node_id)
            .map(|(_, epoch)| *epoch)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self
            .rng
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard)
    }
}

impl SharedPrimaryStore for ServerEnv {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        Arc::clone(&self.primary)
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        Arc::clone(&self.clock)
    }
}

/// Instantiates substrate adapters and validates node startup invariants for `cfg`.
pub fn boot_node(cfg: &ServerConfig) -> Result<StrataNode<ServerEnv>> {
    ensure!(
        cfg.node.default_profile == TierProfile::Full
            || cfg
                .substrate
                .log
                .as_ref()
                .is_none_or(|log| !log.adapter.shared()),
        "the shared journal requires the full tier profile"
    );
    let primary = ConfiguredObjectStore::from_config(&cfg.substrate.primary)?;
    let log = cfg
        .substrate
        .log
        .as_ref()
        .map(|log| log.open_for_partition(&cfg.network.partition_id))
        .transpose()?;
    let transport = TonicPeerTransport::with_peers(
        TonicTransportConfig::default(),
        cfg.network
            .peers
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str())),
    )?;
    let env = ServerEnv::new(primary, log, transport)
        .with_log_partition(cfg.network.partition_id.clone());
    Ok(StrataNode::start(cfg.node.clone(), env)?)
}
