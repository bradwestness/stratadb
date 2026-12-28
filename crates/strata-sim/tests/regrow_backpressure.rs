//! Deterministic simulation tests for RF-2 regrow flap hysteresis and `I12` graduated backpressure.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::StrataNode;
use strata_node::backpressure::{
    BackpressureConfig, BackpressureDecision, BackpressureEvaluator, BackpressureSignal,
    BackpressureSignals, DEFAULT_HARD_REJECT_DELAY_MS,
};
use strata_node::coord::{
    DEFAULT_LIVENESS_EXPIRY, LivenessRecord, LivenessRenewer, LivenessTracker, PartitionHead,
    create_head,
};
use strata_node::doc::{DocStoreConfig, FoldAdoption, PartitionDocumentStore, PutRequest};
use strata_node::repl::{
    DEFAULT_FLAP_BACKOFF_CAP, DEFAULT_FLAP_BACKOFF_STEP, DEFAULT_FLAP_BACKOFF_WINDOW,
    DEFAULT_PROMOTION_STABILITY, PartitionOwner, ReconfigAction, ReconfigPolicy, ReplicaState,
};
use strata_sim::{
    NodeObjectStore, PeerHandler, PeerResponseFuture, SimClock, SimCluster, SimEnv, SimLogDevice,
    SimTransport,
};
use strata_substrate::{Clock, DurabilityClass, Env, Epoch, Redundancy, SharedPrimaryStore};

struct SharedSimEnv(SimEnv);

impl Env for SharedSimEnv {
    type PrimaryStore = NodeObjectStore;
    type Log = SimLogDevice;
    type PeerTransport = SimTransport;
    type EnvClock = SimClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        self.0.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.0.log_device()
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        (partition_id == "p0")
            .then(|| self.0.log_device())
            .flatten()
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.0.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.0.clock()
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.0.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.0.with_rng(f)
    }
}

impl SharedPrimaryStore for SharedSimEnv {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        Arc::new(self.0.primary_store().clone())
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        Arc::new(self.0.clock().clone())
    }
}

struct ReplicaRpcHandler {
    replica: Arc<ReplicaState>,
    log: Arc<SimLogDevice>,
}

impl PeerHandler for ReplicaRpcHandler {
    fn handle(&self, _from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        let method = method.to_owned();
        Box::pin(async move {
            self.replica
                .dispatch_rpc(self.log.as_ref(), &method, &payload)
                .await
        })
    }
}

async fn wire_node(
    cluster: &mut SimCluster,
    node_id: &str,
    zone: &str,
) -> (StrataNode<SimEnv>, Arc<ReplicaState>) {
    let node = cluster
        .add_node(node_id, zone, DurabilityClass::Node, None)
        .expect("add node");
    let replica = Arc::new(
        ReplicaState::open("p0", node.env().log_device().expect("log"))
            .await
            .expect("open replica"),
    );
    let sim_log = Arc::clone(node.env().sim_log().expect("sim_log"));
    cluster.network().set_handler(
        node_id,
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&replica),
            log: sim_log,
        }),
    );
    (node, replica)
}

async fn live_peer(
    node: &StrataNode<SimEnv>,
    node_id: &str,
    zone: &str,
) -> (String, LivenessRecord) {
    let mut renewer =
        LivenessRenewer::new(node_id, zone, format!("127.0.0.1:{node_id}"), 1).unwrap();
    renewer.renew(node.env()).await.unwrap();
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    tracker
        .poll_node(node.env().primary_store(), node_id, node.env().clock())
        .await
        .unwrap();
    (
        node_id.to_owned(),
        tracker.peer(node_id).unwrap().record.clone(),
    )
}

async fn heal_with_stability(
    cluster: &SimCluster,
    owner: &mut PartitionOwner,
    env: &SimEnv,
    live: &BTreeMap<String, LivenessRecord>,
    policy: &ReconfigPolicy,
    expected_wait: Duration,
) {
    let added = owner
        .reconcile_membership(env, "az-a", live, policy)
        .await
        .unwrap();
    assert!(matches!(added, ReconfigAction::AddedLearner { .. }));

    let first = owner
        .reconcile_membership(env, "az-a", live, policy)
        .await
        .unwrap();
    assert!(matches!(
        first,
        ReconfigAction::LearnerCatchingUp(p)
            if p.ready_to_promote && p.stability_remaining == expected_wait
    ));

    cluster
        .world_clock()
        .advance(expected_wait.saturating_sub(Duration::from_secs(1)));
    let before = owner
        .reconcile_membership(env, "az-a", live, policy)
        .await
        .unwrap();
    assert!(matches!(
        before,
        ReconfigAction::LearnerCatchingUp(p) if p.stability_remaining == Duration::from_secs(1)
    ));

    cluster.world_clock().advance(Duration::from_secs(1));
    let promoted = owner
        .reconcile_membership(env, "az-a", live, policy)
        .await
        .unwrap();
    assert!(matches!(promoted, ReconfigAction::PromotedToRf2 { .. }));
    assert!(!owner.head().degraded);
    assert_eq!(owner.head().replicas.len(), 2);
}

#[tokio::test]
async fn regrow_flap_hysteresis_escalates_10s_30s_60s_and_decays_after_five_minutes() {
    let mut cluster = SimCluster::new(9201, Redundancy::MultiZone);
    let (n1, r1) = wire_node(&mut cluster, "n1", "az-a").await;
    let (n2, _r2) = wire_node(&mut cluster, "n2", "az-b").await;
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .unwrap();
    let token = create_head(n1.env().primary_store(), &head).await.unwrap();
    let mut owner = PartitionOwner::new("n1", head, token, r1).unwrap();
    owner.recover_and_activate(n1.env()).await.unwrap();
    owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"seed")])
        .await
        .unwrap();

    let policy = ReconfigPolicy::default();
    let live = BTreeMap::from([live_peer(&n2, "n2", "az-b").await]);

    // Shrink 1 -> 10 s baseline promotion stability.
    owner.shrink_to_degraded(n1.env()).await.unwrap();
    heal_with_stability(
        &cluster,
        &mut owner,
        n1.env(),
        &live,
        &policy,
        DEFAULT_PROMOTION_STABILITY,
    )
    .await;

    // Shrink 2 within 5 min -> escalates to 30 s.
    cluster.world_clock().advance(Duration::from_secs(20));
    owner.shrink_to_degraded(n1.env()).await.unwrap();
    heal_with_stability(
        &cluster,
        &mut owner,
        n1.env(),
        &live,
        &policy,
        DEFAULT_FLAP_BACKOFF_STEP,
    )
    .await;

    // Shrink 3 within 5 min -> escalates to 60 s cap.
    cluster.world_clock().advance(Duration::from_secs(20));
    owner.shrink_to_degraded(n1.env()).await.unwrap();
    heal_with_stability(
        &cluster,
        &mut owner,
        n1.env(),
        &live,
        &policy,
        DEFAULT_FLAP_BACKOFF_CAP,
    )
    .await;

    // After > 5 min quiet period, a fresh shrink returns cleanly to the 10 s baseline.
    cluster
        .world_clock()
        .advance(DEFAULT_FLAP_BACKOFF_WINDOW + Duration::from_secs(5));
    owner.shrink_to_degraded(n1.env()).await.unwrap();
    heal_with_stability(
        &cluster,
        &mut owner,
        n1.env(),
        &live,
        &policy,
        DEFAULT_PROMOTION_STABILITY,
    )
    .await;
    assert!(owner.head().epoch > Epoch(7));
}

#[tokio::test]
async fn i12_graduated_backpressure_bounds_memtable_and_signals_lag_with_retry_after() {
    let mut cluster = SimCluster::new(9202, Redundancy::MultiZone);
    let (n1, r1) = wire_node(&mut cluster, "n1", "az-a").await;
    let sim = SharedSimEnv(n1.into_parts().1.with_boot_incarnation(NonZeroU64::MIN));
    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).unwrap();
    let token = create_head(sim.primary_store(), &head).await.unwrap();
    let mut owner = PartitionOwner::new("n1", head, token, r1).unwrap();
    owner.recover_and_activate(&sim).await.unwrap();
    let mut docs =
        PartitionDocumentStore::open_recovered_with_overlay(owner, &sim, DocStoreConfig::default())
            .await
            .unwrap();

    // Tight 20 KiB memtable budget (50% = 10 KiB soft, 80% = 16 KiB hard).
    let cfg = BackpressureConfig {
        memtable_budget_bytes: 20 * 1024,
        ..BackpressureConfig::default()
    };
    let eval = BackpressureEvaluator::new(cfg).unwrap();

    let payload = Bytes::from(format!(r#"{{"pad":"{}"}}"#, "x".repeat(1024)));
    let mut saw_throttle = false;
    let mut prev_throttle_delay = 0u64;
    let mut rejected_at = None;

    for i in 0..64u32 {
        let now = sim.clock().now();
        let decision = eval.evaluate(&BackpressureSignals {
            memtable_bytes: docs.memtable_bytes(),
            fold_age: docs.fold_age(now),
            replica_lag: docs.owner().replica_lag(now),
            ..Default::default()
        });
        match decision {
            BackpressureDecision::Allow => {}
            BackpressureDecision::Throttle { delay_ms, signal } => {
                assert_eq!(signal, BackpressureSignal::MemtableMemory);
                assert!(delay_ms >= prev_throttle_delay);
                prev_throttle_delay = delay_ms;
                saw_throttle = true;
            }
            BackpressureDecision::Reject { delay_ms, signal } => {
                assert_eq!(signal, BackpressureSignal::MemtableMemory);
                assert_eq!(delay_ms, DEFAULT_HARD_REJECT_DELAY_MS);
                rejected_at = Some(i);
                break;
            }
        }
        let key = encode_tuple(&[KeyElement::str(format!("k-{i:03}"))]).unwrap();
        docs.put(
            &sim,
            PutRequest {
                key,
                json: payload.clone(),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
    }

    assert!(saw_throttle, "must enter graduated soft throttle zone");
    assert!(rejected_at.is_some(), "must reject at 80% hard cap");
    assert!(docs.memtable_bytes() <= cfg.memtable_hard_bytes() + 2048);

    // Slow fold age crosses hard ceiling (15 min) when background fold stalls.
    cluster.world_clock().advance(Duration::from_mins(15));
    let fold_decision = eval.evaluate(&BackpressureSignals {
        fold_age: docs.fold_age(sim.clock().now()),
        ..Default::default()
    });
    assert_eq!(
        fold_decision,
        BackpressureDecision::Reject {
            delay_ms: DEFAULT_HARD_REJECT_DELAY_MS,
            signal: BackpressureSignal::FoldLag,
        }
    );

    // Once a committed fold advances the base, memtable and fold age clear so writes resume.
    let published = docs
        .capture_fold()
        .unwrap()
        .publish_for_adoption(&sim)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        published.try_adopt(&sim, &mut docs).unwrap(),
        FoldAdoption::Installed
    );
    assert_eq!(docs.memtable_bytes(), 0);
    assert_eq!(docs.fold_age(sim.clock().now()), Duration::ZERO);
    assert_eq!(
        eval.evaluate(&BackpressureSignals {
            memtable_bytes: docs.memtable_bytes(),
            fold_age: docs.fold_age(sim.clock().now()),
            ..Default::default()
        }),
        BackpressureDecision::Allow
    );
}
