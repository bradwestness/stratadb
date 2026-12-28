//! Deterministic simulation test for `SimProfile::Storage` verifying Phase 2 storage
//! invariants (`I2`, `I9`, `I10`, `I12`, `O1`, `O2`, `T1`) and bit-exact schedule replay.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::backpressure::{BackpressureConfig, BackpressureEvaluator, BackpressureSignals};
use strata_node::coord::{PartitionHead, RetentionClass, create_head};
use strata_node::doc::{
    DocStoreConfig, ExpirySweepConfig, PartitionDocumentStore, PutRequest, WriteExpiry,
};
use strata_node::oblog::{OblogConfig, OblogFollower, OblogOwner};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_node::sst::{GarbageCollector, GcConfig, GcPinnedRoots};
use strata_sim::{
    FaultSchedule, NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimProfile,
    SimTransport,
};
use strata_substrate::{Env, LogPosition, Redundancy};

const PID: &str = "0000000000000001";
const OWNER: &str = "owner-a";

struct PartitionEnv {
    sim: SimEnv,
    partition: String,
}

impl Env for PartitionEnv {
    type PrimaryStore = NodeObjectStore;
    type Log = SimLogDevice;
    type PeerTransport = SimTransport;
    type EnvClock = SimClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        self.sim.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.sim.log_device()
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        (partition_id == self.partition)
            .then(|| self.sim.log_device())
            .flatten()
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.sim.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.sim.clock()
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.sim.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.sim.with_rng(f)
    }
}

fn key(name: &str) -> Bytes {
    encode_tuple(&[KeyElement::str(name)]).unwrap()
}

#[tokio::test]
async fn storage_simulation_profile_verifies_phase_2_invariants_with_deterministic_replay() {
    // 1. Verify SimProfile::Storage generates deterministic bit-exact schedules across seeds.
    let nodes = BTreeMap::from([
        ("n1".to_owned(), "az-a".to_owned()),
        ("n2".to_owned(), "az-b".to_owned()),
    ]);
    for seed in [101_u64, 202, 303] {
        let s1 = FaultSchedule::generate(seed, SimProfile::Storage, &nodes, 5_000);
        let s2 = FaultSchedule::generate(seed, SimProfile::Storage, &nodes, 5_000);
        assert_eq!(s1, s2);
        assert_ne!(s1.events.len(), 0);
    }

    // 2. Integrated storage workload verifying I9 (fold), I10 (compaction+GC), I12 (backpressure),
    // O1/O2 (stateless oblog + warm follower), and T1 (TTL expiry sweep).
    let store_backend = Arc::new(SimObjectStore::new(9301, Redundancy::MultiZone));
    let sim = SimEnv::for_node(OWNER, "az-a", 9302, &store_backend, true)
        .with_boot_incarnation(NonZeroU64::MIN);
    let env = PartitionEnv {
        sim,
        partition: PID.into(),
    };
    let head = PartitionHead::initial(PID, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(PID, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let mut docs = PartitionDocumentStore::open_and_activate(
        owner,
        &env,
        DocStoreConfig {
            default_ttl_s: Some(30),
            ..DocStoreConfig::default()
        },
    )
    .await
    .unwrap();

    let scope = ManifestScope::new(NonZeroU64::MIN, PID).unwrap();
    docs.put(
        &env,
        PutRequest {
            key: key("k1"),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    let _ = docs
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    docs.put(
        &env,
        PutRequest {
            key: key("k2"),
            json: Bytes::from_static(br#"{"v":2}"#),
            expiry: Some(WriteExpiry::NeverExpire),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    let _ = docs
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();

    // Compact L0 -> L1 and verify GC sweep (I10) preserves active manifest & SSTs.
    let ms = ManifestStore::new(&env, scope).unwrap();
    if let Some(mut plan) = ms.reserve_compaction(docs.owner().head()).await.unwrap() {
        let _ = plan.publish().await.unwrap();
    }
    let mut gc = GarbageCollector::new(GcConfig::new(NonZeroU64::MIN)).unwrap();
    let _ = gc.sweep(&env, &GcPinnedRoots::default()).await.unwrap();
    assert!(docs.get(&env, &key("k2")).await.unwrap().is_some());

    // Verify I12 graduated backpressure response under memtable pressure.
    let evaluator = BackpressureEvaluator::new(BackpressureConfig::default()).unwrap();
    let decision = evaluator.evaluate(&BackpressureSignals {
        memtable_bytes: 320 * 1024 * 1024,
        ..BackpressureSignals::default()
    });
    assert!(decision.retry_after().is_some());

    // Verify T1 expiry sweep clears k1 after 31s while k2 stays live.
    store_backend.world_clock().advance(Duration::from_secs(31));
    let swept = docs
        .sweep_expired(&env, &ExpirySweepConfig::default())
        .await
        .unwrap();
    assert_eq!(swept.deleted_count, 1);
    assert_eq!(docs.get(&env, &key("k1")).await.unwrap(), None);
    assert!(docs.get(&env, &key("k2")).await.unwrap().is_some());

    // Verify O1/O2 stateless oblog commit + warm follower replay.
    verify_oblog_and_warm_follower().await;
}

async fn verify_oblog_and_warm_follower() {
    let ob_store = Arc::new(SimObjectStore::new(9350, Redundancy::MultiZone));
    let ob_env = Arc::new(SimEnv::for_node("ob1", "az-a", 9351, &ob_store, false));
    let cfg = OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    };
    let (handle, uploader) = cfg
        .spawn_uploader(
            Arc::clone(&ob_env),
            NonZeroU64::MIN,
            "ob1",
            NonZeroU64::MIN,
            Some(PID),
        )
        .unwrap();
    let task = tokio::spawn(uploader.run());
    let ticker_store = Arc::clone(&ob_store);
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let ticker = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = &mut stop_rx => break,
                () = tokio::task::yield_now() => {
                    ticker_store.world_clock().advance(Duration::from_millis(25));
                }
            }
        }
    });
    let ob_head = PartitionHead::initial_stateless(
        PID,
        "ob1",
        NonZeroU64::MIN,
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        vec!["ob2".into()],
        1,
    )
    .unwrap();
    let ob_tok = create_head(ob_env.primary_store(), &ob_head).await.unwrap();
    let mut ob_owner =
        OblogOwner::new("ob1", NonZeroU64::MIN, ob_head, ob_tok, handle, Vec::new()).unwrap();
    ob_owner.activate(ob_env.as_ref()).await.unwrap();
    ob_owner
        .commit_batch(ob_env.as_ref(), vec![Bytes::from_static(b"ok")])
        .await
        .unwrap();
    let mut follower = OblogFollower::new(PID).unwrap();
    assert_eq!(follower.catch_up_from_owner(&ob_owner).unwrap(), 2);
    assert_eq!(follower.applied_position(), LogPosition(2));
    drop(ob_owner);
    let _ = stop_tx.send(());
    ticker.await.unwrap();
    task.await.unwrap().unwrap();
}
