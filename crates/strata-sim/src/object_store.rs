//! Deterministic, fault-injecting [`ObjectStore`] modeling outages, throttling,
//! transient errors, ambiguous (`Indeterminate`) writes, latency, and per-node isolation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::rngs::SmallRng;
use rand::{RngCore, SeedableRng};
use serde::{Deserialize, Serialize};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Clock, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};
use tokio::sync::Notify;

use crate::clock::{SimClock, SimWorldClock};

/// Fault-injection parameters for [`SimObjectStore`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ObjectStoreFaults {
    /// Probability (`0.0..=1.0`) that an operation fails with `Unavailable` before applying.
    #[serde(default)]
    pub unavailable_prob: f64,
    /// Probability (`0.0..=1.0`) that an operation fails with simulated 429/503 throttling.
    #[serde(default)]
    pub throttle_prob: f64,
    /// Probability (`0.0..=1.0`) that a `put` applies cleanly yet returns `Indeterminate`.
    #[serde(default)]
    pub indeterminate_prob: f64,
    /// When true, simulates a total object-store outage (`osdown` profile).
    #[serde(default)]
    pub outage: bool,
    /// Minimum virtual latency injected per operation in milliseconds.
    #[serde(default)]
    pub min_latency_ms: u64,
    /// Maximum virtual latency injected per operation in milliseconds.
    #[serde(default)]
    pub max_latency_ms: u64,
}

#[derive(Debug)]
struct FaultState {
    faults: ObjectStoreFaults,
    blocked_nodes: BTreeSet<String>,
    offline_nodes: BTreeSet<String>,
    node_epochs: BTreeMap<String, u64>,
    rng: SmallRng,
}

/// Deterministic, fault-injecting [`ObjectStore`] backed by [`MemoryObjectStore`].
#[derive(Debug)]
pub struct SimObjectStore {
    inner: MemoryObjectStore,
    world_clock: Arc<SimWorldClock>,
    state: Mutex<FaultState>,
    state_notify: Notify,
}

impl SimObjectStore {
    /// Creates a new simulated object store from a deterministic seed and standalone clock.
    #[must_use]
    pub fn new(seed: u64, redundancy: Redundancy) -> Self {
        Self::with_clock(seed, redundancy, Arc::new(SimWorldClock::default()))
    }

    /// Creates a new simulated object store attached to a shared [`SimWorldClock`].
    #[must_use]
    pub fn with_clock(seed: u64, redundancy: Redundancy, world_clock: Arc<SimWorldClock>) -> Self {
        Self {
            inner: MemoryObjectStore::new(redundancy),
            world_clock,
            state: Mutex::new(FaultState {
                faults: ObjectStoreFaults::default(),
                blocked_nodes: BTreeSet::new(),
                offline_nodes: BTreeSet::new(),
                node_epochs: BTreeMap::new(),
                rng: SmallRng::seed_from_u64(seed),
            }),
            state_notify: Notify::new(),
        }
    }

    /// Returns the shared [`SimWorldClock`] attached to this simulated object store.
    #[must_use]
    pub fn world_clock(&self) -> &Arc<SimWorldClock> {
        &self.world_clock
    }

    /// Updates active fault-injection knobs.
    pub fn set_faults(&self, faults: ObjectStoreFaults) {
        if let Ok(mut guard) = self.state.lock() {
            guard.faults = faults;
        }
    }

    /// Returns a copy of the currently active [`ObjectStoreFaults`].
    #[must_use]
    pub fn faults(&self) -> ObjectStoreFaults {
        self.state
            .lock()
            .map_or_else(|_| ObjectStoreFaults::default(), |g| g.faults)
    }

    /// Blocks or unblocks object-store reachability for a specific `node_id`.
    pub fn set_node_blocked(&self, node_id: &str, blocked: bool) {
        if let Ok(mut guard) = self.state.lock() {
            if blocked {
                guard.blocked_nodes.insert(node_id.to_owned());
            } else {
                guard.blocked_nodes.remove(node_id);
            }
        }
    }

    /// Marks a node online or offline (crashed), independent of explicit object-store blocks.
    pub fn set_node_online(&self, node_id: &str, online: bool) {
        if let Ok(mut guard) = self.state.lock() {
            if online {
                guard.offline_nodes.remove(node_id);
            } else {
                guard.offline_nodes.insert(node_id.to_owned());
                let epoch = guard.node_epochs.entry(node_id.to_owned()).or_insert(0);
                *epoch = epoch.saturating_add(1);
            }
        }
        if !online {
            self.state_notify.notify_waiters();
        }
    }

    /// Clears all per-node object-store blocks/offline marks and resets faults to healthy defaults.
    pub fn heal_all(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.faults = ObjectStoreFaults::default();
            guard.blocked_nodes.clear();
            guard.offline_nodes.clear();
        }
    }

    /// Creates a per-node [`NodeObjectStore`] handle scoped to `node_id` and `clock`.
    #[must_use]
    pub fn for_node(
        self: &Arc<Self>,
        node_id: impl Into<String>,
        clock: SimClock,
    ) -> NodeObjectStore {
        NodeObjectStore {
            node_id: node_id.into(),
            store: Arc::clone(self),
            clock,
        }
    }

    /// Direct read-only inspection of the underlying memory store (for invariant oracles).
    #[must_use]
    pub fn inner(&self) -> &MemoryObjectStore {
        &self.inner
    }

    fn check_node_alive_state(
        state: &FaultState,
        node_id: Option<&str>,
        expected_epoch: Option<u64>,
    ) -> Result<(), StoreError> {
        if let Some(id) = node_id {
            if let Some(exp) = expected_epoch
                && state.node_epochs.get(id).copied().unwrap_or(0) != exp
            {
                return Err(StoreError::Unavailable(format!(
                    "simulated node {id} crashed while object-store request was in flight"
                )));
            }
            if state.offline_nodes.contains(id) {
                return Err(StoreError::Unavailable(format!(
                    "simulated node {id} is offline"
                )));
            }
        }
        Ok(())
    }

    fn check_reachable_state(
        state: &FaultState,
        node_id: Option<&str>,
        expected_epoch: Option<u64>,
    ) -> Result<(), StoreError> {
        if state.faults.outage {
            return Err(StoreError::Unavailable("simulated outage".to_owned()));
        }
        Self::check_node_alive_state(state, node_id, expected_epoch)?;
        if let Some(id) = node_id
            && state.blocked_nodes.contains(id)
        {
            return Err(StoreError::Unavailable(format!(
                "simulated object-store isolation for {id}"
            )));
        }
        Ok(())
    }

    fn check_state(
        &self,
        node_id: Option<&str>,
        expected_epoch: Option<u64>,
        require_reachable: bool,
    ) -> Result<(), StoreError> {
        let guard = self
            .state
            .lock()
            .map_err(|e| StoreError::Unavailable(format!("sim store lock poisoned: {e}")))?;
        if require_reachable {
            Self::check_reachable_state(&guard, node_id, expected_epoch)
        } else {
            Self::check_node_alive_state(&guard, node_id, expected_epoch)
        }
    }

    fn pre_op_decision(
        &self,
        node_id: Option<&str>,
    ) -> Result<(Duration, Option<u64>), StoreError> {
        let mut guard = self
            .state
            .lock()
            .map_err(|e| StoreError::Unavailable(format!("sim store lock poisoned: {e}")))?;
        Self::check_reachable_state(&guard, node_id, None)?;
        let start_epoch = node_id.map(|id| guard.node_epochs.get(id).copied().unwrap_or(0));
        let faults = guard.faults;
        let delay = sample_delay(&mut guard.rng, faults.min_latency_ms, faults.max_latency_ms);
        if faults.throttle_prob > 0.0 && next_unit_f64(&mut guard.rng) < faults.throttle_prob {
            return Err(StoreError::Unavailable("simulated throttling".to_owned()));
        }
        if faults.unavailable_prob > 0.0 && next_unit_f64(&mut guard.rng) < faults.unavailable_prob
        {
            return Err(StoreError::Unavailable(
                "simulated transient error".to_owned(),
            ));
        }
        Ok((delay, start_epoch))
    }

    fn should_inject_indeterminate(&self) -> bool {
        let Ok(mut guard) = self.state.lock() else {
            return false;
        };
        let prob = guard.faults.indeterminate_prob;
        prob > 0.0 && next_unit_f64(&mut guard.rng) < prob
    }

    async fn wait_delay(
        &self,
        node_id: Option<&str>,
        start_epoch: Option<u64>,
        clock: Option<&SimClock>,
        delay: Duration,
    ) -> Result<(), StoreError> {
        if delay.is_zero() && !clock.is_some_and(SimClock::is_paused) {
            return Ok(());
        }
        let fallback_clock = clock.is_none().then(|| self.world_clock.node_clock());
        let Some(active_clock) = clock.or(fallback_clock.as_ref()) else {
            return Ok(());
        };
        let sleep_fut = active_clock.sleep(delay);
        tokio::pin!(sleep_fut);
        loop {
            let notified = self.state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.check_state(node_id, start_epoch, false)?;
            tokio::select! {
                biased;
                () = &mut notified => {
                    self.check_state(node_id, start_epoch, false)?;
                }
                () = &mut sleep_fut => {
                    return self.check_state(node_id, start_epoch, false);
                }
            }
        }
    }

    async fn begin_and_wait(
        &self,
        node_id: Option<&str>,
        clock: Option<&SimClock>,
    ) -> Result<(), StoreError> {
        let (delay, start_epoch) = self.pre_op_decision(node_id)?;
        self.wait_delay(node_id, start_epoch, clock, delay).await?;
        self.check_state(node_id, start_epoch, true)
    }

    async fn put_for(
        &self,
        node_id: Option<&str>,
        clock: Option<&SimClock>,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.begin_and_wait(node_id, clock).await?;
        let stored = self.inner.put(path, body, mode).await?;
        if self.should_inject_indeterminate() {
            return Err(StoreError::Indeterminate(
                "simulated response drop after apply".to_owned(),
            ));
        }
        Ok(stored)
    }
}

impl ObjectStore for SimObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.begin_and_wait(None, None).await?;
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.begin_and_wait(None, None).await?;
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.put_for(None, None, path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.begin_and_wait(None, None).await?;
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.begin_and_wait(None, None).await?;
        self.inner.delete(path).await
    }
}

/// Per-node view of a shared [`SimObjectStore`] honoring node isolation and VM pauses.
#[derive(Clone, Debug)]
pub struct NodeObjectStore {
    node_id: String,
    store: Arc<SimObjectStore>,
    clock: SimClock,
}

impl ObjectStore for NodeObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.store
            .begin_and_wait(Some(&self.node_id), Some(&self.clock))
            .await?;
        self.store.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.store
            .begin_and_wait(Some(&self.node_id), Some(&self.clock))
            .await?;
        self.store.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.store
            .put_for(Some(&self.node_id), Some(&self.clock), path, body, mode)
            .await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.store
            .begin_and_wait(Some(&self.node_id), Some(&self.clock))
            .await?;
        self.store.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.store
            .begin_and_wait(Some(&self.node_id), Some(&self.clock))
            .await?;
        self.store.inner.delete(path).await
    }
}

/// Adapter implementing [`ObjectStore`] for `Arc<SimObjectStore>` so simulated
/// nodes share one cluster object store cleanly.
#[derive(Clone, Debug)]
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

pub(crate) fn next_unit_f64(rng: &mut SmallRng) -> f64 {
    let raw = rng.next_u64();
    #[allow(clippy::cast_precision_loss)]
    let frac = (raw >> 11) as f64 / ((1_u64 << 53) as f64);
    frac
}

pub(crate) fn sample_delay(rng: &mut SmallRng, min_ms: u64, max_ms: u64) -> Duration {
    let high = max_ms.max(min_ms);
    if high == 0 {
        return Duration::ZERO;
    }
    if high == min_ms {
        return Duration::from_millis(min_ms);
    }
    let span = u128::from(high - min_ms) + 1;
    let offset = u64::try_from(u128::from(rng.next_u64()) % span).unwrap_or(0);
    Duration::from_millis(min_ms.saturating_add(offset))
}
