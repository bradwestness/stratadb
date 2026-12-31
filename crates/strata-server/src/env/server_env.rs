//! Production host [`Env`] bundling object storage, journal, live gRPC transport, clock, and RNG.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_host::{SystemClock, TonicPeerTransport};
use strata_substrate::{Env, SharedPrimaryStore};
use uuid::Uuid;

use super::{ConfiguredLogDevice, ConfiguredObjectStore, DrMirrorNotifier};

/// Production host environment bundling object storage, journal, live gRPC transport, clock, and RNG.
pub struct ServerEnv {
    primary: Arc<ConfiguredObjectStore>,
    secondary: Option<Arc<ConfiguredObjectStore>>,
    dr_notifier: Option<Arc<DrMirrorNotifier>>,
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
            secondary: None,
            dr_notifier: None,
            log,
            log_partition: None,
            journal_dir: None,
            clock: Arc::new(SystemClock::new()),
            transport,
            rng: Mutex::new(SmallRng::from_seed(seed)),
            local_identity: None,
        }
    }

    /// Attaches an optional secondary DR object store (`[substrate.secondary]`).
    #[must_use]
    pub fn with_secondary(mut self, secondary: Option<ConfiguredObjectStore>) -> Self {
        self.secondary = secondary.map(Arc::new);
        self
    }

    /// Returns the configured secondary DR object store, if any.
    #[must_use]
    pub fn secondary_store(&self) -> Option<&ConfiguredObjectStore> {
        self.secondary.as_deref()
    }

    /// Attaches an optional event-driven DR mirror notifier observing primary writes.
    #[must_use]
    pub(crate) fn with_dr_notifier(mut self, notifier: Option<Arc<DrMirrorNotifier>>) -> Self {
        self.dr_notifier = notifier;
        self
    }

    /// Returns the event-driven DR mirror notifier, if attached.
    #[must_use]
    pub(crate) fn dr_mirror_notifier(&self) -> Option<&Arc<DrMirrorNotifier>> {
        self.dr_notifier.as_ref()
    }

    /// Returns a cloned `Arc` handle to the configured secondary DR object store, if any.
    #[must_use]
    pub fn shared_secondary_store(&self) -> Option<Arc<ConfiguredObjectStore>> {
        self.secondary.clone()
    }

    /// Dynamically registers or updates a peer endpoint URI on the underlying gRPC transport.
    pub fn set_peer_addr(&self, peer_id: String, addr: &str) -> Result<String> {
        self.transport
            .set_peer_addr(peer_id, addr)
            .map_err(anyhow::Error::from)
    }

    /// Removes a peer endpoint URI from the underlying gRPC transport.
    #[must_use]
    pub fn remove_peer(&self, peer_id: &str) -> bool {
        self.transport.remove_peer(peer_id)
    }

    /// Returns the currently registered peer endpoint directory (`node_id -> uri`).
    #[must_use]
    pub fn peer_addrs(&self) -> std::collections::BTreeMap<String, String> {
        self.transport.peer_addrs()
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
