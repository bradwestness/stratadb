//! Concrete host [`Env`] wiring (`ConfiguredObjectStore`, `ConfiguredLogDevice`,
//! `TonicPeerTransport`, and `SystemClock`).

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};

use anyhow::{Result, ensure};
use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_cloud::CloudObjectStore;
use strata_host::{FilesystemObjectStore, SystemClock, TonicPeerTransport, TonicTransportConfig};
use strata_node::{StrataNode, TierProfile};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Env, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutAdmission, PutMode, Redundancy, SharedPrimaryStore, StoreError,
    Stored,
};
use uuid::Uuid;

use crate::config::ServerConfig;

mod encrypted_store;
mod journal;
pub use encrypted_store::{EncryptedObjectStore, PlainObjectStore};
pub use journal::ConfiguredLogDevice;
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod test_store;

/// Static-dispatch enum over compiled-in [`ObjectStore`] adapters.
pub enum ConfiguredObjectStore {
    Filesystem(FilesystemObjectStore),
    Memory(MemoryObjectStore),
    Cloud(CloudObjectStore),
    Encrypted(Box<EncryptedObjectStore>),
    #[cfg(all(test, target_os = "linux"))]
    PausedMemory(test_store::PausedMemoryStore),
}

impl ObjectStore for ConfiguredObjectStore {
    fn redundancy(&self) -> Redundancy {
        match self {
            Self::Filesystem(s) => s.redundancy(),
            Self::Memory(s) => s.redundancy(),
            Self::Cloud(s) => s.redundancy(),
            Self::Encrypted(s) => s.redundancy(),
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.redundancy(),
        }
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(s) => s.get(path, range).await,
            Self::Memory(s) => s.get(path, range).await,
            Self::Cloud(s) => s.get(path, range).await,
            Self::Encrypted(s) => Box::pin(s.get(path, range)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.delay_read().await;
                s.pause(path, test_store::Operation::Read).await;
                s.inner.get(path, range).await
            }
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
            Self::Encrypted(store) => Box::pin(store.get_for_readback(path, range)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(_) => self.get(path, range).await,
            Self::Memory(store) => store.get_for_readback(path, range).await,
        }
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        match self {
            Self::Filesystem(s) => s.head(path).await,
            Self::Memory(s) => s.head(path).await,
            Self::Cloud(s) => s.head(path).await,
            Self::Encrypted(s) => Box::pin(s.head(path)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.delay_head().await;
                s.inner.head(path).await
            }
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
            Self::Encrypted(s) => Box::pin(s.put(path, body, mode)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                let stored = s.inner.put(path, body, mode).await?;
                s.pause(path, test_store::Operation::WriteReceipt).await;
                Ok(stored)
            }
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
            Self::Encrypted(s) => Box::pin(s.put_admitted(path, body, mode, admission)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.pause(path, test_store::Operation::AdmittedWrite).await;
                s.inner.put_admitted(path, body, mode, admission).await
            }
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
            Self::Encrypted(store) => Box::pin(store.put_background(path, body, mode)).await,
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
            Self::Encrypted(store) => {
                Box::pin(store.put_admitted_background(path, body, mode, admission)).await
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
            Self::Encrypted(s) => Box::pin(s.list(prefix, start_after)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.list(prefix, start_after).await,
        }
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Filesystem(store) => store.list_for_readback(prefix, start_after).await,
            Self::Encrypted(store) => Box::pin(store.list_for_readback(prefix, start_after)).await,
            _ => self.list(prefix, start_after).await,
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Filesystem(s) => s.delete(path).await,
            Self::Memory(s) => s.delete(path).await,
            Self::Cloud(s) => s.delete(path).await,
            Self::Encrypted(s) => Box::pin(s.delete(path)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.delete(path).await,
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
            Self::Encrypted(store) => {
                Box::pin(store.list_child_objects_page(prefix, continuation, limit)).await
            }
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.inner
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
        }
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(store) => {
                store
                    .list_child_objects_page_for_readback(prefix, continuation, limit)
                    .await
            }
            Self::Encrypted(store) => {
                Box::pin(store.list_child_objects_page_for_readback(prefix, continuation, limit))
                    .await
            }
            _ => {
                self.list_child_objects_page(prefix, continuation, limit)
                    .await
            }
        }
    }

    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        for_readback: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        match self {
            Self::Filesystem(store) => store.child_object_listing(prefix, limit, for_readback),
            Self::Memory(store) => store.child_object_listing(prefix, limit, for_readback),
            Self::Cloud(store) => store.child_object_listing(prefix, limit, for_readback),
            Self::Encrypted(store) => store.child_object_listing(prefix, limit, for_readback),
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(store) => {
                store
                    .inner
                    .child_object_listing(prefix, limit, for_readback)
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
            Self::Encrypted(s) => Box::pin(s.list_child_prefixes(prefix)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.list_child_prefixes(prefix).await,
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
            Self::Encrypted(s) => Box::pin(s.list_child_prefixes_page(prefix, continuation)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.list_child_prefixes_page(prefix, continuation).await,
        }
    }
}

/// Production host environment bundling object storage, journal, live gRPC transport, clock, and RNG.
pub struct ServerEnv {
    primary: Arc<ConfiguredObjectStore>,
    log: Option<ConfiguredLogDevice>,
    log_partition: Option<String>,
    journal_dir: Option<std::path::PathBuf>,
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
            journal_dir: None,
            clock: Arc::new(SystemClock::new()),
            transport,
            rng: Mutex::new(SmallRng::from_seed(seed)),
            local_identity: None,
        }
    }

    pub(crate) fn with_journal_dir(mut self, dir: Option<std::path::PathBuf>) -> Self {
        self.journal_dir = dir;
        self
    }

    pub(crate) fn journal_dir(&self) -> Option<&std::path::Path> {
        self.journal_dir.as_deref()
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
    if let Some(sec) = &cfg.network.security {
        sec.validate()?;
    }
    let mut primary = ConfiguredObjectStore::from_config(&cfg.substrate.primary)?;
    if let Some(sec) = &cfg.network.security
        && let Some((key_id, kms)) = sec.kms.load_local_kms()?
    {
        let plain = match primary {
            ConfiguredObjectStore::Filesystem(s) => PlainObjectStore::Filesystem(s),
            ConfiguredObjectStore::Memory(s) => PlainObjectStore::Memory(s),
            ConfiguredObjectStore::Cloud(s) => PlainObjectStore::Cloud(s),
            ConfiguredObjectStore::Encrypted(_) => {
                unreachable!("from_config only produces Filesystem/Memory/Cloud")
            }
            #[cfg(all(test, target_os = "linux"))]
            ConfiguredObjectStore::PausedMemory(_) => {
                unreachable!("from_config only produces Filesystem/Memory/Cloud")
            }
        };
        primary = ConfiguredObjectStore::Encrypted(Box::new(EncryptedObjectStore::new(
            plain, key_id, kms,
        )));
    }
    let log = cfg
        .substrate
        .log
        .as_ref()
        .map(|log| log.open_for_partition(&cfg.network.partition_id))
        .transpose()?;
    let peer_tls = cfg
        .network
        .security
        .as_ref()
        .map(|sec| crate::security::build_peer_client_tls(&sec.peer_tls, &sec.tls))
        .transpose()?
        .flatten();
    let transport_cfg = TonicTransportConfig {
        tls: peer_tls,
        ..TonicTransportConfig::default()
    };
    let transport = TonicPeerTransport::with_peers(
        transport_cfg,
        cfg.network
            .peers
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str())),
    )?;
    let journal_dir = cfg.substrate.log.as_ref().map(|l| l.path.clone());
    let env = ServerEnv::new(primary, log, transport)
        .with_log_partition(cfg.network.partition_id.clone())
        .with_journal_dir(journal_dir);
    Ok(StrataNode::start(cfg.node.clone(), env)?)
}
