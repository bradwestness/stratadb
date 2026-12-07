//! Deterministic simulation harness for StrataDB.
//!
//! Links only `strata-substrate`, `strata-keys`, and `strata-node` — never
//! `strata-host`, `strata-cloud`, or real network/disk I/O.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rand::rngs::SmallRng;
use rand::{RngCore, SeedableRng};
use strata_node::{NodeConfig, NodeError, StrataNode, TierProfile};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};

/// Fault-injection parameters for [`SimObjectStore`].
#[derive(Clone, Copy, Debug, Default)]
pub struct ObjectStoreFaults {
    /// Probability (0.0..=1.0) that a `put` fails with `Unavailable` before applying.
    pub unavailable_prob: f64,
    /// Probability (0.0..=1.0) that a `put` applies cleanly yet returns `Indeterminate`.
    pub indeterminate_prob: f64,
    /// When true, simulates a total object-store outage (`osdown` profile).
    pub outage: bool,
}

/// Deterministic, fault-injecting [`ObjectStore`] backed by [`MemoryObjectStore`].
#[derive(Debug)]
pub struct SimObjectStore {
    inner: MemoryObjectStore,
    faults: Mutex<ObjectStoreFaults>,
    rng: Mutex<SmallRng>,
}

impl SimObjectStore {
    /// Creates a new simulated object store from a deterministic seed.
    #[must_use]
    pub fn new(seed: u64, redundancy: Redundancy) -> Self {
        Self {
            inner: MemoryObjectStore::new(redundancy),
            faults: Mutex::new(ObjectStoreFaults::default()),
            rng: Mutex::new(SmallRng::seed_from_u64(seed)),
        }
    }

    /// Updates active fault-injection knobs.
    pub fn set_faults(&self, faults: ObjectStoreFaults) {
        if let Ok(mut guard) = self.faults.lock() {
            *guard = faults;
        }
    }

    fn next_unit_f64(&self) -> f64 {
        let raw = self.rng.lock().map_or(0, |mut rng| rng.next_u64());
        #[allow(clippy::cast_precision_loss)]
        let frac = (raw >> 11) as f64 / ((1_u64 << 53) as f64);
        frac
    }

    fn current_faults(&self) -> ObjectStoreFaults {
        self.faults
            .lock()
            .map_or_else(|_| ObjectStoreFaults::default(), |g| *g)
    }
}

impl ObjectStore for SimObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if self.current_faults().outage {
            return Err(StoreError::Unavailable("simulated outage".to_owned()));
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        if self.current_faults().outage {
            return Err(StoreError::Unavailable("simulated outage".to_owned()));
        }
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let faults = self.current_faults();
        if faults.outage {
            return Err(StoreError::Unavailable("simulated outage".to_owned()));
        }
        if faults.unavailable_prob > 0.0 && self.next_unit_f64() < faults.unavailable_prob {
            return Err(StoreError::Unavailable(
                "simulated transient error".to_owned(),
            ));
        }
        let stored = self.inner.put(path, body, mode).await?;
        if faults.indeterminate_prob > 0.0 && self.next_unit_f64() < faults.indeterminate_prob {
            return Err(StoreError::Indeterminate(
                "simulated response drop after apply".to_owned(),
            ));
        }
        Ok(stored)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if self.current_faults().outage {
            return Err(StoreError::Unavailable("simulated outage".to_owned()));
        }
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        if self.current_faults().outage {
            return Err(StoreError::Unavailable("simulated outage".to_owned()));
        }
        self.inner.delete(path).await
    }
}

/// Deterministic [`Env`] for simulated nodes.
pub struct SimEnv {
    store: Arc<SimObjectStore>,
    log: Option<MemoryLogDevice>,
    transport: NoopTransport,
    clock: ManualClock,
    rng: Mutex<SmallRng>,
}

impl SimEnv {
    /// Constructs a deterministic environment seeded by `seed`.
    #[must_use]
    pub fn new(seed: u64, store: Arc<SimObjectStore>, with_log: bool) -> Self {
        Self {
            store,
            log: with_log.then(MemoryLogDevice::new),
            transport: NoopTransport,
            clock: ManualClock::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(seed)),
        }
    }
}

/// Boots a deterministic [`StrataNode`] wired to a seeded [`SimEnv`].
pub fn boot_sim_node(
    node_id: impl Into<String>,
    zone: impl Into<String>,
    seed: u64,
    store: Arc<SimObjectStore>,
) -> Result<StrataNode<SimEnv>, NodeError> {
    let env = SimEnv::new(seed, store, true);
    StrataNode::start(
        NodeConfig {
            node_id: node_id.into(),
            zone: zone.into(),
            multi_zone: true,
            allow_volatile_log: true,
            default_profile: TierProfile::Full,
        },
        env,
    )
}

/// Adapter implementing [`ObjectStore`] for `Arc<SimObjectStore>` so simulated
/// nodes share one cluster object store cleanly.
pub struct SharedSimStore(pub Arc<SimObjectStore>);

impl ObjectStore for SharedSimStore {
    fn redundancy(&self) -> Redundancy {
        self.0.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.0.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.0.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.0.put(path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.0.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.0.delete(path).await
    }
}

impl Env for SimEnv {
    type PrimaryStore = SimObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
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
        let mut guard = self.rng.lock().expect("sim rng mutex");
        f(&mut guard)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};

    use super::*;

    #[tokio::test]
    async fn sim_object_store_passes_conformance_without_faults() {
        let store = Arc::new(SimObjectStore::new(42, Redundancy::MultiZone));
        run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
            .await
            .expect("SimObjectStore must satisfy OS1-OS11");
    }

    #[tokio::test]
    async fn fault_injection_replays_deterministically_from_seed() {
        async fn run_trace(seed: u64) -> Vec<u8> {
            let store = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
            store.set_faults(ObjectStoreFaults {
                unavailable_prob: 0.25,
                indeterminate_prob: 0.25,
                outage: false,
            });
            let mut trace = Vec::new();
            for i in 0..32_u32 {
                let path = ObjectPath::parse(format!("trace/item-{i:03}")).expect("path");
                let code = match store
                    .put(&path, Bytes::from_static(b"payload"), PutMode::Create)
                    .await
                {
                    Ok(_) => 1,
                    Err(StoreError::Unavailable(_)) => 2,
                    Err(StoreError::Indeterminate(_)) => 3,
                    Err(_) => 4,
                };
                trace.push(code);
            }
            trace
        }

        let first = run_trace(0xDEAD_BEEF).await;
        let second = run_trace(0xDEAD_BEEF).await;
        assert_eq!(first, second, "same seed must replay identically");
    }

    #[test]
    fn simulated_node_boots_with_sim_env() {
        let store = Arc::new(SimObjectStore::new(7, Redundancy::MultiZone));
        let node = boot_sim_node("sim-node-1", "z1", 7, store).expect("sim node starts");
        assert_eq!(node.config().node_id, "sim-node-1");
    }
}
