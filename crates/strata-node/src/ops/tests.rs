//! Unit tests for zero-seed peer discovery, RF-1/2/3 placement, relaxed same-zone regrow,
//! rebalancing, and auto-split triggers.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::time::Duration;

use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Clock, Env, Redundancy};

use crate::TierProfile;
use crate::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessRenewer, NodeCapabilities};
use crate::ops::{
    AutoSplitPolicy, AutoSplitTrigger, DiscoveredPeer, PartitionLoad, PeerDiscovery,
    PlacementPolicy, RebalanceReason, plan_initial_placement, plan_rebalance,
    plan_regrow_candidate, should_auto_split,
};

struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(61)),
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }
    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        Some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut g = self.rng.lock().unwrap();
        f(&mut g)
    }
}

fn peer(id: &str, zone: &str, owned: usize, live: bool, draining: bool) -> DiscoveredPeer {
    let caps = NodeCapabilities {
        draining,
        ..NodeCapabilities::default()
    };
    DiscoveredPeer {
        node_id: id.into(),
        zone: zone.into(),
        advertise_addr: format!("http://{id}:7400"),
        incarnation: 1,
        heartbeat_seq: 1,
        capabilities: caps,
        live,
        owned_partitions: owned,
    }
}

#[tokio::test]
async fn zero_seed_peer_discovery_tracks_advertise_addr_draining_and_expiry() {
    let env = TestEnv::new();
    let mut r1 = LivenessRenewer::new("n1", "az-a", "http://10.0.1.1:7400", 1).unwrap();
    let mut r2 = LivenessRenewer::new("n2", "az-b", "http://10.0.2.2:7400", 1).unwrap();
    r1.renew(&env).await.unwrap();
    r2.renew(&env).await.unwrap();

    let mut discovery = PeerDiscovery::new(DEFAULT_LIVENESS_EXPIRY);
    assert_eq!(discovery.refresh(&env.store, &env.clock).await.unwrap(), 2);
    let map = discovery.live_endpoint_map(env.clock.now());
    assert_eq!(
        map.get("n1").map(String::as_str),
        Some("http://10.0.1.1:7400")
    );
    assert_eq!(
        map.get("n2").map(String::as_str),
        Some("http://10.0.2.2:7400")
    );

    // Mark n2 draining and stop renewing n1 until expiry.
    env.clock.advance(Duration::from_secs(10));
    r2.set_draining(true);
    r2.renew(&env).await.unwrap();
    env.clock.advance(Duration::from_secs(10));
    r2.renew(&env).await.unwrap();

    discovery.refresh(&env.store, &env.clock).await.unwrap();
    let snap = discovery.snapshot(env.clock.now());
    let n1 = snap.iter().find(|p| p.node_id == "n1").unwrap();
    let n2 = snap.iter().find(|p| p.node_id == "n2").unwrap();
    assert!(!n1.live);
    assert!(n2.live);
    assert!(n2.capabilities.draining);
    assert!(!n2.is_eligible_for(TierProfile::Full));
}

#[test]
fn rf3_three_zone_placement_and_relaxed_same_zone_regrow() {
    let peers = vec![
        peer("n1", "az-a", 1, true, false),
        peer("n2", "az-a", 0, true, false),
        peer("n3", "az-b", 2, true, false),
        peer("n4", "az-c", 0, true, false),
    ];
    let rf3 = PlacementPolicy {
        target_rf: 3,
        profile: TierProfile::Full,
        allow_same_zone_regrow: false,
    };
    let decision = plan_initial_placement(&peers, &rf3).unwrap();
    assert!(!decision.same_zone_fallback);
    assert_eq!(decision.replicas.len(), 3);
    assert!(decision.replicas.contains("n2")); // az-a (0 owned beats n1)
    assert!(decision.replicas.contains("n3")); // az-b
    assert!(decision.replicas.contains("n4")); // az-c

    // Strict regrow refuses same-zone when only az-a has another live node.
    let az_a_only = vec![
        peer("n1", "az-a", 1, true, false),
        peer("n2", "az-a", 0, true, false),
    ];
    let current = BTreeSet::from(["n1".to_owned()]);
    assert_eq!(
        plan_regrow_candidate(
            &az_a_only,
            &current,
            &PlacementPolicy {
                target_rf: 2,
                profile: TierProfile::Full,
                allow_same_zone_regrow: false,
            },
        ),
        None
    );
    // Relaxed same-zone regrow admits n2 with same_zone_fallback = true.
    assert_eq!(
        plan_regrow_candidate(
            &az_a_only,
            &current,
            &PlacementPolicy {
                target_rf: 2,
                profile: TierProfile::Full,
                allow_same_zone_regrow: true,
            },
        ),
        Some(("n2".to_owned(), true))
    );
}

#[test]
fn rebalancer_evacuates_draining_owner_first_and_smooths_load_imbalance() {
    let peers = vec![
        peer("n1", "az-a", 0, true, true), // draining
        peer("n2", "az-b", 0, true, false),
        peer("n3", "az-c", 0, true, false),
    ];
    let parts = vec![PartitionLoad {
        partition_id: "p0".into(),
        owner: "n1".into(),
        replicas: BTreeSet::from(["n1".into(), "n2".into()]),
        live_bytes: 1024,
        sst_count: 1,
        ..PartitionLoad::default()
    }];
    let evac = plan_rebalance(&peers, &parts, 2).expect("evacuate draining");
    assert_eq!(evac.reason, RebalanceReason::DrainingOwner);
    assert_eq!(evac.to_owner, "n2");

    // Healthy imbalance (n2 owns 3, n3 owns 0) -> moves p1 to n3.
    let healthy = vec![
        peer("n2", "az-b", 0, true, false),
        peer("n3", "az-c", 0, true, false),
    ];
    let imbalanced = vec![
        PartitionLoad {
            partition_id: "p0".into(),
            owner: "n2".into(),
            replicas: BTreeSet::from(["n2".into()]),
            live_bytes: 100,
            sst_count: 1,
            ..PartitionLoad::default()
        },
        PartitionLoad {
            partition_id: "p1".into(),
            owner: "n2".into(),
            replicas: BTreeSet::from(["n2".into(), "n3".into()]),
            live_bytes: 100,
            sst_count: 1,
            ..PartitionLoad::default()
        },
        PartitionLoad {
            partition_id: "p2".into(),
            owner: "n2".into(),
            replicas: BTreeSet::from(["n2".into()]),
            live_bytes: 100,
            sst_count: 1,
            ..PartitionLoad::default()
        },
    ];
    let bal = plan_rebalance(&healthy, &imbalanced, 2).expect("rebalance");
    assert_eq!(bal.reason, RebalanceReason::LoadImbalance);
    assert_eq!(bal.partition_id, "p1"); // preferred because n3 is already a replica!
    assert_eq!(bal.to_owner, "n3");
}

#[test]
fn auto_split_respects_size_sst_fanout_write_qps_and_cooldown() {
    let policy = AutoSplitPolicy {
        max_partition_bytes: 10_000,
        max_sst_count: 8,
        max_write_qps: 500,
        min_hot_duration_ms: 10_000,
        cooldown_ms: 60_000,
    };
    let mut load = PartitionLoad {
        partition_id: "p0".into(),
        owner: "n1".into(),
        replicas: BTreeSet::from(["n1".into()]),
        live_bytes: 12_000,
        sst_count: 2,
        write_qps: 0,
        sustained_hot_ms: 0,
        last_split_at_ms: 100_000,
    };
    assert_eq!(should_auto_split(&load, &policy, 120_000), None);
    assert_eq!(
        should_auto_split(&load, &policy, 170_000),
        Some(AutoSplitTrigger::SizeThreshold)
    );
    load.live_bytes = 5_000;
    load.sst_count = 8;
    assert_eq!(
        should_auto_split(&load, &policy, 170_000),
        Some(AutoSplitTrigger::SstFanout)
    );
    load.sst_count = 2;
    load.write_qps = 600;
    load.sustained_hot_ms = 5_000;
    assert_eq!(should_auto_split(&load, &policy, 170_000), None);
    load.sustained_hot_ms = 10_000;
    assert_eq!(
        should_auto_split(&load, &policy, 170_000),
        Some(AutoSplitTrigger::WriteQps)
    );
}
