//! Multi-node deterministic [`SimCluster`] and [`SimEnv`] wiring all four virtual seams.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_node::{NodeConfig, NodeError, StrataNode, TierProfile};
use strata_substrate::{DurabilityClass, Env, ObjectStore, Redundancy};

use crate::clock::{SimClock, SimWorldClock};
use crate::faults::{FaultEvent, FaultSchedule, SimTrace};
use crate::log_device::SimLogDevice;
use crate::object_store::{NodeObjectStore, SimObjectStore};
use crate::transport::{PeerHandler, SimNetwork, SimTransport};

/// Deterministic [`Env`] wired to all four simulated seams (`SimObjectStore`, `SimLogDevice`,
/// `SimTransport`, `SimClock`, and seeded `SmallRng`).
pub struct SimEnv {
    store: NodeObjectStore,
    log: Option<Arc<SimLogDevice>>,
    transport: SimTransport,
    clock: SimClock,
    rng: Mutex<SmallRng>,
    boot: Option<NonZeroU64>,
}

impl SimEnv {
    /// Constructs a standalone deterministic environment for `node_id` in `zone`,
    /// attached to `store`'s shared [`SimWorldClock`].
    #[must_use]
    pub fn for_node(
        node_id: impl Into<String>,
        zone: impl Into<String>,
        seed: u64,
        store: &Arc<SimObjectStore>,
        with_log: bool,
    ) -> Self {
        let node_id = node_id.into();
        let zone = zone.into();
        let clock = store.world_clock().node_clock();
        let network = Arc::new(SimNetwork::new(seed.wrapping_add(1)));
        network.register_node(node_id.clone(), zone, None);
        Self {
            store: store.for_node(node_id.clone(), clock.clone()),
            log: with_log.then(|| {
                Arc::new(SimLogDevice::new(
                    seed.wrapping_add(2),
                    DurabilityClass::Node,
                    clock.clone(),
                ))
            }),
            transport: network.transport_for(node_id, clock.clone()),
            clock,
            rng: Mutex::new(SmallRng::seed_from_u64(seed)),
            boot: None,
        }
    }

    /// Constructs a standalone deterministic environment seeded by `seed`,
    /// attached to `store`'s shared [`SimWorldClock`].
    #[must_use]
    pub fn new(seed: u64, store: &Arc<SimObjectStore>, with_log: bool) -> Self {
        Self::for_node(format!("sim-node-{seed}"), "z1", seed, store, with_log)
    }

    /// Returns the per-node [`SimLogDevice`] handle if present.
    #[must_use]
    pub fn sim_log(&self) -> Option<&Arc<SimLogDevice>> {
        self.log.as_ref()
    }

    /// Sets the boot identity of this simulated process before sharing its environment.
    #[must_use]
    pub const fn with_boot_incarnation(mut self, boot: NonZeroU64) -> Self {
        self.boot = Some(boot);
        self
    }
}

impl Env for SimEnv {
    type PrimaryStore = NodeObjectStore;
    type Log = SimLogDevice;
    type PeerTransport = SimTransport;
    type EnvClock = SimClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.log.as_deref()
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        (self.transport.node_id() == node_id)
            .then_some(self.boot)
            .flatten()
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self.rng.lock().expect("sim rng mutex");
        f(&mut guard)
    }
}

/// Boots a standalone deterministic [`StrataNode`] wired to a seeded [`SimEnv`].
pub fn boot_sim_node(
    node_id: impl Into<String>,
    zone: impl Into<String>,
    seed: u64,
    store: &Arc<SimObjectStore>,
) -> Result<StrataNode<SimEnv>, NodeError> {
    let node_id = node_id.into();
    let zone = zone.into();
    let env = SimEnv::for_node(node_id.clone(), zone.clone(), seed, store, true);
    StrataNode::start(
        NodeConfig {
            node_id,
            zone,
            multi_zone: store.redundancy() == Redundancy::MultiZone,
            allow_volatile_log: false,
            default_profile: TierProfile::Full,
        },
        env,
    )
}

/// Handle to one simulated node's virtual devices inside a [`SimCluster`].
pub struct SimNodeHandle {
    pub node_id: String,
    pub zone: String,
    pub clock: SimClock,
    pub store: NodeObjectStore,
    pub log: Arc<SimLogDevice>,
    pub transport: SimTransport,
}

/// Multi-node, multi-zone deterministic simulation cluster orchestrating all four seams
/// and driving [`FaultSchedule`] execution with exact trace recording.
pub struct SimCluster {
    seed: u64,
    world_clock: Arc<SimWorldClock>,
    store: Arc<SimObjectStore>,
    network: Arc<SimNetwork>,
    nodes: BTreeMap<String, SimNodeHandle>,
    trace: SimTrace,
}

impl SimCluster {
    /// Creates an empty deterministic cluster seeded by `seed`.
    #[must_use]
    pub fn new(seed: u64, redundancy: Redundancy) -> Self {
        let world_clock = Arc::new(SimWorldClock::default());
        let store = Arc::new(SimObjectStore::with_clock(
            seed.wrapping_add(0x100),
            redundancy,
            Arc::clone(&world_clock),
        ));
        let network = Arc::new(SimNetwork::new(seed.wrapping_add(0x200)));
        Self {
            seed,
            world_clock,
            store,
            network,
            nodes: BTreeMap::new(),
            trace: SimTrace::default(),
        }
    }

    /// Adds a simulated node in `zone` and returns a booted [`StrataNode<SimEnv>`].
    pub fn add_node(
        &mut self,
        node_id: impl Into<String>,
        zone: impl Into<String>,
        durability: DurabilityClass,
        handler: Option<Arc<dyn PeerHandler>>,
    ) -> Result<StrataNode<SimEnv>, NodeError> {
        let node_id = node_id.into();
        let zone = zone.into();
        let node_idx = self.nodes.len() as u64;
        let node_seed = self.seed.wrapping_add(0x1000).wrapping_add(node_idx * 17);

        let clock = self.world_clock.node_clock();
        let store = self.store.for_node(node_id.clone(), clock.clone());
        let log = Arc::new(SimLogDevice::new(
            node_seed.wrapping_add(1),
            durability,
            clock.clone(),
        ));
        self.network
            .register_node(node_id.clone(), zone.clone(), handler);
        let transport = self.network.transport_for(node_id.clone(), clock.clone());

        let env = SimEnv {
            store: store.clone(),
            log: Some(Arc::clone(&log)),
            transport: transport.clone(),
            clock: clock.clone(),
            rng: Mutex::new(SmallRng::seed_from_u64(node_seed)),
            boot: None,
        };

        let node = StrataNode::start(
            NodeConfig {
                node_id: node_id.clone(),
                zone: zone.clone(),
                multi_zone: self.store.redundancy() == Redundancy::MultiZone,
                allow_volatile_log: durability == DurabilityClass::Process,
                default_profile: TierProfile::Full,
            },
            env,
        )?;

        self.nodes.insert(
            node_id.clone(),
            SimNodeHandle {
                node_id: node_id.clone(),
                zone: zone.clone(),
                clock,
                store,
                log,
                transport,
            },
        );
        self.trace.record(
            self.world_clock.now_ms(),
            "node.add",
            format!("{node_id}@{zone}"),
        );
        Ok(node)
    }

    /// Returns the shared [`SimWorldClock`].
    #[must_use]
    pub fn world_clock(&self) -> &Arc<SimWorldClock> {
        &self.world_clock
    }

    /// Returns the shared cluster [`SimObjectStore`].
    #[must_use]
    pub fn store(&self) -> &Arc<SimObjectStore> {
        &self.store
    }

    /// Returns the shared [`SimNetwork`].
    #[must_use]
    pub fn network(&self) -> &Arc<SimNetwork> {
        &self.network
    }

    /// Returns a node handle by ID.
    #[must_use]
    pub fn node(&self, node_id: &str) -> Option<&SimNodeHandle> {
        self.nodes.get(node_id)
    }

    /// Returns the `node_id -> zone` topology map for schedule generation.
    #[must_use]
    pub fn topology(&self) -> BTreeMap<String, String> {
        self.nodes
            .iter()
            .map(|(id, handle)| (id.clone(), handle.zone.clone()))
            .collect()
    }

    /// Returns the execution trace recorded so far.
    #[must_use]
    pub fn trace(&self) -> &SimTrace {
        &self.trace
    }

    /// Appends a custom protocol or workload event to the deterministic trace.
    pub fn record_event(&mut self, tag: impl Into<String>, detail: impl Into<String>) {
        self.trace.record(self.world_clock.now_ms(), tag, detail);
    }

    /// Applies one [`FaultEvent`] immediately at the current virtual clock timestamp.
    pub fn apply_fault(&mut self, event: &FaultEvent) {
        let now_ms = self.world_clock.now_ms();
        match event {
            FaultEvent::CrashNode { .. }
            | FaultEvent::RestartNode { .. }
            | FaultEvent::SetLogFaults { .. }
            | FaultEvent::SetWallSkew { .. }
            | FaultEvent::VmPause { .. } => self.apply_node_fault(now_ms, event),
            _ => self.apply_network_or_store_fault(now_ms, event),
        }
    }

    fn apply_node_fault(&mut self, now_ms: u64, event: &FaultEvent) {
        match event {
            FaultEvent::CrashNode { node_id, wipe_disk } => {
                if let Some(handle) = self.nodes.get(node_id) {
                    handle.log.crash_offline(*wipe_disk);
                }
                self.store.set_node_online(node_id, false);
                self.network.set_node_online(node_id, false);
                if let Some(handle) = self.nodes.get(node_id) {
                    handle.clock.clear_pause();
                }
                self.trace
                    .record(now_ms, "fault.crash", format!("{node_id}:wipe={wipe_disk}"));
            }
            FaultEvent::RestartNode { node_id } => {
                if let Some(handle) = self.nodes.get(node_id) {
                    handle.clock.clear_pause();
                    handle.log.set_online(true);
                }
                self.network.set_node_online(node_id, true);
                self.store.set_node_online(node_id, true);
                self.trace.record(now_ms, "fault.restart", node_id.clone());
            }
            FaultEvent::SetLogFaults { node_id, faults } => {
                if let Some(handle) = self.nodes.get(node_id) {
                    handle.log.set_faults(*faults);
                }
                self.trace
                    .record(now_ms, "fault.log_faults", format!("{node_id}:{faults:?}"));
            }
            FaultEvent::SetWallSkew { node_id, offset_us } => {
                if let Some(handle) = self.nodes.get(node_id) {
                    handle.clock.set_wall_offset_us(*offset_us);
                }
                self.trace.record(
                    now_ms,
                    "fault.wall_skew",
                    format!("{node_id}:{offset_us}us"),
                );
            }
            FaultEvent::VmPause {
                node_id,
                duration_ms,
            } => {
                if let Some(handle) = self.nodes.get(node_id) {
                    handle.clock.pause_for(Duration::from_millis(*duration_ms));
                }
                self.trace.record(
                    now_ms,
                    "fault.vm_pause",
                    format!("{node_id}:{duration_ms}ms"),
                );
            }
            _ => {}
        }
    }

    fn apply_network_or_store_fault(&mut self, now_ms: u64, event: &FaultEvent) {
        match event {
            FaultEvent::PartitionLink { from, to } => {
                self.network.partition_link(from.clone(), to.clone());
                self.trace
                    .record(now_ms, "fault.partition_link", format!("{from}->{to}"));
            }
            FaultEvent::HealLink { from, to } => {
                self.network.heal_link(from, to);
                self.trace
                    .record(now_ms, "fault.heal_link", format!("{from}->{to}"));
            }
            FaultEvent::PartitionPair { a, b } => {
                self.network.partition_pair(a, b);
                self.trace
                    .record(now_ms, "fault.partition_pair", format!("{a}<->{b}"));
            }
            FaultEvent::HealPair { a, b } => {
                self.network.heal_pair(a, b);
                self.trace
                    .record(now_ms, "fault.heal_pair", format!("{a}<->{b}"));
            }
            FaultEvent::CutZone { zone } => {
                self.network.cut_zone(zone.clone());
                self.trace.record(now_ms, "fault.cut_zone", zone.clone());
            }
            FaultEvent::HealZone { zone } => {
                self.network.heal_zone(zone);
                self.trace.record(now_ms, "fault.heal_zone", zone.clone());
            }
            FaultEvent::SetNetworkFaults { faults } => {
                self.network.set_faults(*faults);
                self.trace
                    .record(now_ms, "fault.net_faults", format!("{faults:?}"));
            }
            FaultEvent::SetObjectStoreFaults { faults } => {
                self.store.set_faults(*faults);
                self.trace
                    .record(now_ms, "fault.store_faults", format!("{faults:?}"));
            }
            FaultEvent::BlockObjectStoreForNode { node_id, blocked } => {
                self.store.set_node_blocked(node_id, *blocked);
                self.trace.record(
                    now_ms,
                    "fault.store_block",
                    format!("{node_id}:blocked={blocked}"),
                );
            }
            FaultEvent::HealAll => {
                for handle in self.nodes.values() {
                    handle.clock.clear_pause();
                    handle.clock.set_wall_offset_us(0);
                    handle
                        .log
                        .set_faults(crate::log_device::LogFaults::default());
                    handle.log.set_online(true);
                }
                self.network.heal_all();
                self.store.heal_all();
                for handle in self.nodes.values() {
                    self.network.set_node_online(&handle.node_id, true);
                    self.store.set_node_online(&handle.node_id, true);
                }
                self.trace.record(now_ms, "fault.heal_all", "all");
            }
            _ => {}
        }
    }

    /// Drives the virtual clock across an entire [`FaultSchedule`], applying each fault at its
    /// scheduled virtual timestamp and yielding once after each step so spawned tasks progress.
    pub async fn run_schedule(&mut self, schedule: &FaultSchedule) {
        for scheduled in &schedule.events {
            self.world_clock.advance_to_ms(scheduled.at_ms);
            tokio::task::yield_now().await;
            self.apply_fault(&scheduled.event);
            tokio::task::yield_now().await;
        }
        self.world_clock.advance_to_ms(schedule.horizon_ms);
        tokio::task::yield_now().await;
    }
}
