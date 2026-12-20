//! End-to-end deterministic simulation tests for automatic RF-2 -> degraded RF-1 shrink (`A5`, `RPO 0`),
//! cross-zone learner registration & bounded catch-up, promotion regrow back to RF 2 (`A4`, `L2`),
//! and degraded survivor loss archive takeover (`A6`, `L1`, `I1`–`I5`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_node::coord::{
    ArchiveFenceRef, CoordError, DEFAULT_BASE_STAGGER, DEFAULT_LIVENESS_EXPIRY, LivenessRecord,
    LivenessRenewer, LivenessTracker, PartitionHead, StormGuard, create_head, load_head,
    place_archive_fence,
};
use strata_node::repl::{
    CommitOutcome, FailoverOutcome, LogRecord, PartitionOwner, ReconfigAction, ReconfigPolicy,
    ReplError, ReplicaState, compute_archive_fence, select_learner_candidate,
    takeover_and_activate,
};
use strata_sim::{
    CommittedRecord, EpochConfig, FaultEvent, HistoryOracle, LivenessOracle, NetworkFaults,
    ObjectStoreFaults, PeerHandler, PeerResponseFuture, ProtocolOracle, ReadObservation,
    SimCluster, SimLogDevice, SimWorldClock,
};
use strata_substrate::{
    Clock, DurabilityClass, Env, Epoch, LogPoint, LogPosition, ObjectPath, ObjectStore, Redundancy,
};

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

async fn drive_clock_until<F: std::future::Future>(
    world: Arc<SimWorldClock>,
    step: Duration,
    fut: F,
) -> F::Output {
    let done = Arc::new(AtomicBool::new(false));
    let done_driver = Arc::clone(&done);
    let driver = tokio::spawn(async move {
        while !done_driver.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world.advance(step);
        }
    });
    let out = fut.await;
    done.store(true, Ordering::SeqCst);
    driver.await.expect("clock driver");
    out
}

async fn wire_node_replica(
    cluster: &mut SimCluster,
    node_id: &str,
    zone: &str,
) -> (
    strata_node::StrataNode<strata_sim::SimEnv>,
    Arc<ReplicaState>,
) {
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

async fn renew_liveness(
    node: &strata_node::StrataNode<strata_sim::SimEnv>,
    node_id: &str,
    zone: &str,
    ip: &str,
    incarnation: u64,
) -> LivenessRecord {
    let mut renewer = LivenessRenewer::new(node_id, zone, ip, incarnation).expect("renewer");
    let _ = renewer.renew(node.env()).await.expect("renew");
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    tracker
        .poll_node(node.env().primary_store(), node_id, node.env().clock())
        .await
        .expect("poll self liveness");
    tracker
        .peer(node_id)
        .expect("peer present after renew")
        .record
        .clone()
}

async fn assert_data_payload(replica: &ReplicaState, pos: LogPosition, expected: &[u8]) {
    let entries = replica.snapshot_entries().await;
    let (_, payload) = entries.get(&pos).expect("missing committed entry");
    assert_eq!(
        LogRecord::decode(payload).expect("decode"),
        LogRecord::Data {
            payload: Bytes::copy_from_slice(expected)
        }
    );
}

async fn count_degraded_segments<S: ObjectStore>(store: &S) -> usize {
    let prefix = ObjectPath::parse("partitions/p0/degraded").expect("prefix");
    store
        .list(Some(&prefix), None)
        .await
        .expect("list degraded")
        .len()
}

fn fast_policy() -> ReconfigPolicy {
    ReconfigPolicy {
        peer_ack_timeout: Duration::from_secs(2),
        retry_backoff: Duration::from_millis(100),
        target_rf: 2,
        learner_catchup_lag: 16,
        max_catchup_chunks_per_tick: 64,
        require_distinct_zone: true,
    }
}

#[tokio::test]
async fn auto_shrink_waits_for_peer_ack_timeout_and_survives_transient_blip_without_shrinking() {
    let mut cluster = SimCluster::new(8101, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (_n2, r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");

    let policy = fast_policy();
    // Baseline RF-2 commit succeeds in Epoch(1).
    let outcome = owner
        .commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"v1")], &policy)
        .await
        .expect("rf2 commit");
    assert!(matches!(outcome, CommitOutcome::Committed { .. }));
    assert_eq!(owner.head().epoch, Epoch(1));
    assert!(!owner.head().degraded);

    // Transient 500ms zone cut (< 2s peer_ack_timeout): owner retries and commits in RF 2 without shrinking.
    cluster.network().cut_zone("az-b");
    let net_heal = Arc::clone(cluster.network());
    let world = Arc::clone(cluster.world_clock());
    let done = Arc::new(AtomicBool::new(false));
    let done_driver = Arc::clone(&done);
    let driver = tokio::spawn(async move {
        let mut elapsed = Duration::ZERO;
        while !done_driver.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world.advance(Duration::from_millis(50));
            elapsed += Duration::from_millis(50);
            if elapsed == Duration::from_millis(500) {
                net_heal.heal_all();
            }
        }
    });
    let outcome = owner
        .commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"v2")], &policy)
        .await
        .expect("transient blip should commit without shrinking");
    done.store(true, Ordering::SeqCst);
    driver.await.expect("driver");
    assert!(matches!(outcome, CommitOutcome::Committed { .. }));
    assert_eq!(owner.head().epoch, Epoch(1));
    assert!(!owner.head().degraded);
    assert_eq!(count_degraded_segments(n1.env().primary_store()).await, 0);

    // Sustained zone cut (>= 2s peer_ack_timeout): owner automatically shrinks to degraded RF 1 (Epoch 2).
    cluster.network().cut_zone("az-b");
    let before_shrink = n1.env().clock().now();
    let outcome = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        owner.commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"v3")], &policy),
    )
    .await
    .expect("auto-shrink commit");
    let after_shrink = n1.env().clock().now();
    assert!(
        Duration::from_nanos(after_shrink.0 - before_shrink.0) >= policy.peer_ack_timeout,
        "must wait at least peer_ack_timeout before shrinking"
    );
    let (new_epoch, barrier_pos, v3_pos) = match outcome {
        CommitOutcome::ShrunkAndCommitted {
            new_epoch,
            barrier_pos,
            positions,
        } => (new_epoch, barrier_pos, positions[0]),
        other @ CommitOutcome::Committed { .. } => {
            panic!("expected ShrunkAndCommitted, got {other:?}")
        }
    };
    assert_eq!(new_epoch, Epoch(2));
    assert!(owner.head().degraded);
    assert!(owner.head().activated);
    assert_eq!(owner.head().replicas, BTreeSet::from(["n1".to_owned()]));
    assert!(barrier_pos > v3_pos);
    assert!(count_degraded_segments(n1.env().primary_store()).await >= 1);

    // Subsequent writes commit via degraded upload-before-ack (`A5`), and read_index succeeds (`I5`).
    let outcome = owner
        .commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"v4")], &policy)
        .await
        .expect("degraded write");
    let v4_pos = match outcome {
        CommitOutcome::Committed { positions } => positions[0],
        other @ CommitOutcome::ShrunkAndCommitted { .. } => {
            panic!("expected Committed while already degraded, got {other:?}")
        }
    };
    let read_pos = owner
        .read_index_with_shrink(n1.env(), &policy)
        .await
        .expect("degraded read_index");
    assert_eq!(read_pos, v4_pos);
    assert_data_payload(&r1, v3_pos, b"v3").await;
    assert_data_payload(&r1, v4_pos, b"v4").await;
    assert!(r2.last_point().await.position < v3_pos);
}

#[tokio::test]
async fn read_index_with_shrink_automatically_shrinks_after_zone_cut() {
    let mut cluster = SimCluster::new(8102, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (_n2, _r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    let pos = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"before-cut")])
        .await
        .expect("commit")[0];

    cluster.network().cut_zone("az-b");
    let policy = fast_policy();
    let read_pos = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        owner.read_index_with_shrink(n1.env(), &policy),
    )
    .await
    .expect("read_index_with_shrink");
    assert_eq!(owner.head().epoch, Epoch(2));
    assert!(owner.head().degraded);
    assert!(
        read_pos > pos,
        "read_index includes activation barrier of epoch 2"
    );
}

async fn setup_rf2_owner(
    cluster: &mut SimCluster,
) -> (
    strata_node::StrataNode<strata_sim::SimEnv>,
    Arc<ReplicaState>,
    strata_node::StrataNode<strata_sim::SimEnv>,
    Arc<ReplicaState>,
    PartitionOwner,
) {
    let (n1, r1) = wire_node_replica(cluster, "n1", "az-a").await;
    let (n2, r2) = wire_node_replica(cluster, "n2", "az-b").await;
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    (n1, r1, n2, r2, owner)
}

async fn verify_rf2_protocol_oracle(r1: &ReplicaState, r3: &ReplicaState, post_pos: LogPosition) {
    let mut proto = ProtocolOracle::default();
    proto
        .observe_promise("n1", r1.promised_epoch().await)
        .expect("A1");
    proto
        .observe_promise("n3", r3.promised_epoch().await)
        .expect("A1");
    proto
        .register_epoch(EpochConfig {
            epoch: Epoch(3),
            owner: "n1".to_owned(),
            replicas: BTreeSet::from(["n1".to_owned(), "n3".to_owned()]),
            degraded: false,
            archive_takeover_fence: None,
        })
        .expect("I4");
    proto.observe_epoch_activated(Epoch(3)).expect("A4");
    for (node_id, replica) in [("n1", r1), ("n3", r3)] {
        let mut prev = LogPoint::default();
        for (pos, (ep, _)) in replica.snapshot_entries().await {
            let pt = LogPoint {
                position: pos,
                epoch: ep,
            };
            proto.observe_replica_append(node_id, prev, pt).expect("A2");
            prev = pt;
        }
    }
    proto.check_commit(Epoch(3), post_pos).expect("A3/A4");
}

async fn write_degraded_batches_for_catchup(
    owner: &mut PartitionOwner,
    n1: &strata_node::StrataNode<strata_sim::SimEnv>,
    history: &mut HistoryOracle,
) {
    for batch_idx in 0..2_u8 {
        let payloads: Vec<Bytes> = (0..80_u8)
            .map(|i| Bytes::from(format!("deg-{batch_idx}-{i}")))
            .collect();
        let positions = owner
            .commit_batch(n1.env(), payloads.clone())
            .await
            .expect("degraded batch");
        for (pos, payload) in positions.into_iter().zip(payloads) {
            history
                .record_commit(CommittedRecord {
                    position: pos,
                    epoch: Epoch(2),
                    owner: "n1".to_owned(),
                    payload,
                    idempotency_key: None,
                })
                .expect("I1-I4");
        }
    }
}

async fn drive_learner_catchup_and_promotion(
    cluster: &SimCluster,
    owner: &mut PartitionOwner,
    n1: &strata_node::StrataNode<strata_sim::SimEnv>,
    live_peers: &BTreeMap<String, LivenessRecord>,
    policy: &ReconfigPolicy,
    zone_healed_ms: u64,
) {
    let mut saw_catching_up = false;
    let mut regrown_at_ms = None;
    for _ in 0..16 {
        cluster.world_clock().advance(Duration::from_millis(25));
        match owner
            .reconcile_membership(n1.env(), "az-a", live_peers, policy)
            .await
            .expect("reconcile tick")
        {
            ReconfigAction::LearnerCatchingUp(prog) => {
                saw_catching_up = true;
                assert_eq!(prog.node_id, "n3");
                assert!(!prog.ready_to_promote);
            }
            ReconfigAction::PromotedToRf2 {
                learner,
                new_epoch,
                barrier_pos,
            } => {
                assert_eq!(learner, "n3");
                assert_eq!(new_epoch, Epoch(3));
                assert!(barrier_pos.0 > 160);
                regrown_at_ms = Some(n1.env().clock().now().0 / 1_000_000);
                break;
            }
            other => panic!("unexpected reconcile action: {other:?}"),
        }
    }
    assert!(
        saw_catching_up,
        "expected multi-chunk learner catch-up progress"
    );
    LivenessOracle::check_rf2_regrow(zone_healed_ms, regrown_at_ms, 5_000).expect("L2");
}

fn record_history_commit(
    history: &mut HistoryOracle,
    position: LogPosition,
    epoch: Epoch,
    payload: &[u8],
) {
    history
        .record_commit(CommittedRecord {
            position,
            epoch,
            owner: "n1".to_owned(),
            payload: Bytes::copy_from_slice(payload),
            idempotency_key: None,
        })
        .expect("I1-I4");
}

#[tokio::test]
async fn full_lifecycle_shrink_zone_heal_learner_catchup_and_regrow_satisfies_l2_and_a1_to_a5() {
    let mut cluster = SimCluster::new(8103, Redundancy::MultiZone);
    let (n1, r1, _n2, _r2, mut owner) = setup_rf2_owner(&mut cluster).await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-b").await;
    let (n4, _r4) = wire_node_replica(&mut cluster, "n4", "az-a").await;

    let mut history = HistoryOracle::default();
    let policy = ReconfigPolicy {
        max_catchup_chunks_per_tick: 1,
        learner_catchup_lag: 4,
        ..fast_policy()
    };
    let p1 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"init")])
        .await
        .expect("init")[0];
    record_history_commit(&mut history, p1, Epoch(1), b"init");

    cluster.network().cut_zone("az-b");
    let shrunk = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        owner.commit_batch_with_shrink(
            n1.env(),
            vec![Bytes::from_static(b"shrink-batch")],
            &policy,
        ),
    )
    .await
    .expect("shrink");
    let CommitOutcome::ShrunkAndCommitted { positions, .. } = shrunk else {
        panic!("expected ShrunkAndCommitted, got {shrunk:?}");
    };
    record_history_commit(&mut history, positions[0], Epoch(1), b"shrink-batch");
    write_degraded_batches_for_catchup(&mut owner, &n1, &mut history).await;

    let mut live_peers = BTreeMap::from([(
        "n4".to_owned(),
        renew_liveness(&n4, "n4", "az-a", "10.0.0.4:7000", 1).await,
    )]);
    assert_eq!(
        select_learner_candidate("n1", "az-a", owner.head(), &live_peers, true),
        None
    );
    assert_eq!(
        owner
            .reconcile_membership(n1.env(), "az-a", &live_peers, &policy)
            .await
            .expect("reconcile"),
        ReconfigAction::NoChange
    );

    cluster.network().heal_all();
    let zone_healed_ms = n1.env().clock().now().0 / 1_000_000;
    live_peers.insert(
        "n3".to_owned(),
        renew_liveness(&n3, "n3", "az-b", "10.0.0.3:7000", 1).await,
    );
    assert_eq!(
        owner
            .reconcile_membership(n1.env(), "az-a", &live_peers, &policy)
            .await
            .expect("add learner"),
        ReconfigAction::AddedLearner {
            learner: "n3".to_owned()
        }
    );
    drive_learner_catchup_and_promotion(
        &cluster,
        &mut owner,
        &n1,
        &live_peers,
        &policy,
        zone_healed_ms,
    )
    .await;

    assert_eq!(owner.head().epoch, Epoch(3));
    assert!(!owner.head().degraded && owner.head().activated && owner.head().learners.is_empty());
    assert_eq!(
        owner.head().replicas,
        BTreeSet::from(["n1".to_owned(), "n3".to_owned()])
    );
    let segs_before = count_degraded_segments(n1.env().primary_store()).await;
    let post_pos = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"post-regrow")])
        .await
        .expect("post-regrow RF2 write")[0];
    assert_eq!(
        count_degraded_segments(n1.env().primary_store()).await,
        segs_before
    );
    assert_data_payload(&r1, post_pos, b"post-regrow").await;
    assert_data_payload(&r3, post_pos, b"post-regrow").await;
    let read_pos = owner.read_index(n1.env()).await.expect("read_index");
    history
        .check_read(ReadObservation {
            min_required_position: post_pos,
            max_allowed_position: post_pos,
            observed_position: read_pos,
        })
        .expect("I5");
    verify_rf2_protocol_oracle(&r1, &r3, post_pos).await;
}

#[tokio::test]
async fn dead_learner_pruned_and_replaced_by_healthy_cross_zone_candidate() {
    let mut cluster = SimCluster::new(8104, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (n2, _r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-b").await;

    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded initial");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    let p1 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"data-1")])
        .await
        .expect("commit")[0];

    let policy = fast_policy();
    let mut live_peers = BTreeMap::new();
    live_peers.insert(
        "n2".to_owned(),
        renew_liveness(&n2, "n2", "az-b", "10.0.0.2:7000", 1).await,
    );
    live_peers.insert(
        "n3".to_owned(),
        renew_liveness(&n3, "n3", "az-b", "10.0.0.3:7000", 1).await,
    );

    // n2 is lexicographically first in az-b -> registered as learner.
    assert_eq!(
        owner
            .reconcile_membership(n1.env(), "az-a", &live_peers, &policy)
            .await
            .expect("add n2"),
        ReconfigAction::AddedLearner {
            learner: "n2".to_owned()
        }
    );

    // n2 crashes and expires from live_peers while n3 remains healthy.
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n2".to_owned(),
        wipe_disk: false,
    });
    live_peers.remove("n2");

    // Tick 1 prunes stale n2.
    assert_eq!(
        owner
            .reconcile_membership(n1.env(), "az-a", &live_peers, &policy)
            .await
            .expect("prune n2"),
        ReconfigAction::RemovedStaleLearner {
            learner: "n2".to_owned()
        }
    );
    assert!(!owner.head().learners.contains("n2"));

    // Tick 2 adds n3.
    assert_eq!(
        owner
            .reconcile_membership(n1.env(), "az-a", &live_peers, &policy)
            .await
            .expect("add n3"),
        ReconfigAction::AddedLearner {
            learner: "n3".to_owned()
        }
    );

    // Tick 3 catches up n3 and promotes to RF 2.
    let promoted = owner
        .reconcile_membership(n1.env(), "az-a", &live_peers, &policy)
        .await
        .expect("promote n3");
    assert!(matches!(
        promoted,
        ReconfigAction::PromotedToRf2 {
            ref learner,
            new_epoch: Epoch(2),
            ..
        } if learner == "n3"
    ));
    assert_data_payload(&r3, p1, b"data-1").await;
}

#[tokio::test]
async fn mid_promotion_peer_failure_recovers_cleanly_via_shrink_with_zero_data_loss() {
    let mut cluster = SimCluster::new(8105, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (_n2, _r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;

    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded initial");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");
    let p1 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"keep-me")])
        .await
        .expect("commit")[0];

    let policy = fast_policy();
    owner
        .add_learner(n1.env(), "n2")
        .await
        .expect("add learner");
    let prog = owner
        .catch_up_learner(n1.env(), "n2", &policy)
        .await
        .expect("catchup");
    assert!(prog.ready_to_promote);

    // n2 dies right before promote_learner's RF-2 activation probe/replication.
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n2".to_owned(),
        wipe_disk: false,
    });
    let err = owner
        .promote_learner(n1.env(), "n2")
        .await
        .expect_err("promotion must fail when peer died");
    assert!(matches!(err, ReplError::QuorumFailed { .. }));
    assert_eq!(owner.head().epoch, Epoch(2));
    assert!(!owner.head().activated);
    assert!(!owner.head().degraded);

    // Owner shrinks out of unactivated Epoch 2 -> degraded RF 1 Epoch 3 with zero data loss.
    let barrier_pos = owner
        .shrink_to_degraded(n1.env())
        .await
        .expect("shrink out of failed promotion");
    assert_eq!(owner.head().epoch, Epoch(3));
    assert!(owner.head().degraded);
    assert!(owner.head().activated);
    assert!(barrier_pos > p1);

    let p2 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"after-recovery")])
        .await
        .expect("write after recovery")[0];
    assert_data_payload(&r1, p1, b"keep-me").await;
    assert_data_payload(&r1, p2, b"after-recovery").await;
}

async fn verify_a6_protocol_oracle(r3: &ReplicaState, fence: &ArchiveFenceRef, p_d: LogPosition) {
    let mut proto = ProtocolOracle::default();
    proto.observe_archive_fence(&fence.survivor_node, fence.next_seq);
    proto
        .register_epoch(EpochConfig {
            epoch: Epoch(3),
            owner: "n3".to_owned(),
            replicas: BTreeSet::from(["n3".to_owned()]),
            degraded: true,
            archive_takeover_fence: Some((fence.survivor_node.clone(), fence.next_seq)),
        })
        .expect("I4");
    proto.observe_epoch_activated(Epoch(3)).expect("A6/A4");
    let mut prev = LogPoint::default();
    for (pos, (ep, _)) in r3.snapshot_entries().await {
        let pt = LogPoint {
            position: pos,
            epoch: ep,
        };
        proto.observe_replica_append("n3", prev, pt).expect("A2");
        prev = pt;
    }
    proto.observe_degraded_upload(Epoch(3), p_d);
    proto.check_commit(Epoch(3), p_d).expect("A3/A4/A5");
}

async fn seed_degraded_writes_for_a6(
    cluster: &SimCluster,
    n1: &strata_node::StrataNode<strata_sim::SimEnv>,
    owner1: &mut PartitionOwner,
    policy: &ReconfigPolicy,
) -> (LogPosition, LogPosition, LogPosition, LogPosition) {
    let p1 = owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"rf2-doc")])
        .await
        .expect("rf2")[0];
    cluster.network().cut_zone("az-b");
    let shrunk = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        owner1.commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"deg-a")], policy),
    )
    .await
    .expect("shrink");
    let p_a = match shrunk {
        CommitOutcome::ShrunkAndCommitted { positions, .. } => positions[0],
        other @ CommitOutcome::Committed { .. } => {
            panic!("expected ShrunkAndCommitted, got {other:?}")
        }
    };
    let p_b = owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"deg-b")])
        .await
        .expect("deg-b")[0];
    let p_c = owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"deg-c")])
        .await
        .expect("deg-c")[0];
    (p1, p_a, p_b, p_c)
}

async fn expire_owner_liveness(
    cluster: &SimCluster,
    n3: &strata_node::StrataNode<strata_sim::SimEnv>,
    tracker3: &mut LivenessTracker,
) -> u64 {
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("initial poll");
    cluster.network().heal_all();
    cluster
        .world_clock()
        .advance(DEFAULT_LIVENESS_EXPIRY + Duration::from_secs(1));
    let _ = renew_liveness(n3, "n3", "az-c", "10.0.0.3:7000", 1).await;
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("expiry poll");
    n3.env().clock().now().0 / 1_000_000
}

#[tokio::test]
async fn archive_takeover_after_degraded_survivor_loss_achieves_rpo0_fences_zombie_and_regrows() {
    let mut cluster = SimCluster::new(8106, Redundancy::MultiZone);
    let (n1, _r1, _n2, _r2, mut owner1) = setup_rf2_owner(&mut cluster).await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-c").await;
    let (n4, r4) = wire_node_replica(&mut cluster, "n4", "az-b").await;

    let _ = renew_liveness(&n1, "n1", "az-a", "10.0.0.1:7000", 1).await;
    let _ = renew_liveness(&n3, "n3", "az-c", "10.0.0.3:7000", 1).await;
    let _ = renew_liveness(&n4, "n4", "az-b", "10.0.0.4:7000", 1).await;

    let policy = fast_policy();
    let (p1, p_a, p_b, p_c) =
        seed_degraded_writes_for_a6(&cluster, &n1, &mut owner1, &policy).await;

    let mut tracker3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut storm3 = StormGuard::default();
    let expired_at_ms = expire_owner_liveness(&cluster, &n3, &mut tracker3).await;
    let rec4 = renew_liveness(&n4, "n4", "az-b", "10.0.0.4:7000", 1).await;

    assert_eq!(r3.last_point().await.position, LogPosition(0));
    let outcome = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        takeover_and_activate(
            n3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut storm3,
            DEFAULT_BASE_STAGGER,
            Arc::clone(&r3),
        ),
    )
    .await
    .expect("archive takeover");
    let FailoverOutcome::BecameOwner {
        owner: mut owner3,
        barrier_pos,
        archive_fence: fence,
    } = outcome
    else {
        panic!("expected BecameOwner");
    };
    let fence = fence.expect("A6 archive fence required for degraded takeover");
    assert_eq!(
        (fence.survivor_node.as_str(), fence.next_seq),
        ("n1", p_c.0 + 1)
    );
    assert_eq!(
        (owner3.head().epoch, barrier_pos),
        (Epoch(3), LogPosition(p_c.0 + 1))
    );
    assert!(owner3.head().degraded && owner3.head().activated);

    for (pos, expected) in [
        (p1, b"rf2-doc".as_slice()),
        (p_a, b"deg-a"),
        (p_b, b"deg-b"),
        (p_c, b"deg-c"),
    ] {
        assert_data_payload(&r3, pos, expected).await;
    }

    let p_d = owner3
        .commit_batch(n3.env(), vec![Bytes::from_static(b"after-a6")])
        .await
        .expect("write after A6")[0];
    let first_commit_ms = n3.env().clock().now().0 / 1_000_000;
    LivenessOracle::check_writer_recovery(expired_at_ms, Some(first_commit_ms), 10_000)
        .expect("L1");

    assert!(matches!(
        owner1
            .commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"zombie")], &policy)
            .await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(3)
        })
    ));
    assert!(owner1.is_stepped_down());
    assert!(matches!(
        owner1.read_index_with_shrink(n1.env(), &policy).await,
        Err(ReplError::SteppedDown)
    ));
    verify_a6_protocol_oracle(&r3, &fence, p_d).await;

    assert_regrow_with_n4(&mut owner3, &n3, &r4, rec4, &policy, (p1, p_c, p_d)).await;
}

async fn assert_regrow_with_n4(
    owner3: &mut PartitionOwner,
    n3: &strata_node::StrataNode<strata_sim::SimEnv>,
    r4: &ReplicaState,
    rec4: LivenessRecord,
    policy: &ReconfigPolicy,
    positions: (LogPosition, LogPosition, LogPosition),
) {
    let live_peers = BTreeMap::from([("n4".to_owned(), rec4)]);
    assert_eq!(
        owner3
            .reconcile_membership(n3.env(), "az-c", &live_peers, policy)
            .await
            .expect("add n4"),
        ReconfigAction::AddedLearner {
            learner: "n4".to_owned()
        }
    );
    assert!(matches!(
        owner3
            .reconcile_membership(n3.env(), "az-c", &live_peers, policy)
            .await
            .expect("promote n4"),
        ReconfigAction::PromotedToRf2 {
            ref learner,
            new_epoch: Epoch(4),
            ..
        } if learner == "n4"
    ));
    assert_data_payload(r4, positions.0, b"rf2-doc").await;
    assert_data_payload(r4, positions.1, b"deg-c").await;
    assert_data_payload(r4, positions.2, b"after-a6").await;
}

#[tokio::test]
async fn shrink_during_object_store_outage_never_falsely_acks_and_recovers_after_heal() {
    let mut cluster = SimCluster::new(8107, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (_n2, r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let mut owner = PartitionOwner::new("n1", head, token, Arc::clone(&r1)).expect("owner");
    owner
        .recover_and_activate(n1.env())
        .await
        .expect("activate");

    // Both az-b AND the primary object store fail simultaneously.
    cluster.network().cut_zone("az-b");
    cluster.store().set_faults(ObjectStoreFaults {
        outage: true,
        ..ObjectStoreFaults::default()
    });

    let policy = fast_policy();
    let err = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        owner.commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"unacked")], &policy),
    )
    .await
    .expect_err("must not falsely ack while peer and object store are both down");
    assert!(matches!(err, ReplError::QuorumFailed { .. }));
    assert_eq!(owner.head().epoch, Epoch(1));
    assert_eq!(owner.commit_index(), LogPosition(1));

    // If az-b heals while object store is still out, RF-2 commits resume cleanly in Epoch 1!
    cluster.network().heal_all();
    let res = owner
        .commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"healed-rf2")], &policy)
        .await
        .expect("RF-2 should resume once peer heals");
    assert!(matches!(res, CommitOutcome::Committed { .. }));
    assert_eq!(owner.head().epoch, Epoch(1));
    let persisted_tip = r2.last_point().await.position;
    assert_eq!(persisted_tip, owner.commit_index());

    // Restore store and verify head stayed at Epoch 1.
    cluster.store().set_faults(ObjectStoreFaults::default());
    let (loaded, _) = load_head(n1.env().primary_store(), "p0")
        .await
        .expect("load head");
    assert_eq!(loaded.epoch, Epoch(1));
}

async fn run_multi_epoch_scenario(seed: u64) -> (BTreeMap<LogPosition, (Epoch, Bytes)>, u64) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let (n1, _r1, n2, _r2, mut owner1) = setup_rf2_owner(&mut cluster).await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-c").await;

    let _ = renew_liveness(&n1, "n1", "az-a", "10.0.0.1:7000", 1).await;
    let rec2 = renew_liveness(&n2, "n2", "az-b", "10.0.0.2:7000", 1).await;
    let _ = renew_liveness(&n3, "n3", "az-c", "10.0.0.3:7000", 1).await;
    let policy = fast_policy();

    // E1 (RF 2) -> shrink E2 -> regrow E3 -> shrink E4.
    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"e1-w1")])
        .await
        .expect("e1-w1");
    cluster.network().cut_zone("az-b");
    let _ = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        owner1.commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"e2-w1")], &policy),
    )
    .await
    .expect("shrink e2");
    assert_eq!(owner1.head().epoch, Epoch(2));

    cluster.network().heal_all();
    let live_n2 = BTreeMap::from([("n2".to_owned(), rec2)]);
    owner1
        .reconcile_membership(n1.env(), "az-a", &live_n2, &policy)
        .await
        .expect("add n2");
    owner1
        .reconcile_membership(n1.env(), "az-a", &live_n2, &policy)
        .await
        .expect("promote n2 e3");
    assert_eq!(owner1.head().epoch, Epoch(3));

    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"e3-w1")])
        .await
        .expect("e3-w1");
    cluster.network().cut_zone("az-b");
    let _ = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        owner1.commit_batch_with_shrink(n1.env(), vec![Bytes::from_static(b"e4-w1")], &policy),
    )
    .await
    .expect("shrink e4");
    assert_eq!(owner1.head().epoch, Epoch(4));

    // Wipe n1 and let n3 perform A6 archive takeover to E5, then regrow E6 with n2.
    let mut tracker3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut storm3 = StormGuard::default();
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: true,
    });
    let _ = expire_owner_liveness(&cluster, &n3, &mut tracker3).await;
    let rec2_fresh = renew_liveness(&n2, "n2", "az-b", "10.0.0.2:7000", 1).await;

    let outcome = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        takeover_and_activate(
            n3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut storm3,
            DEFAULT_BASE_STAGGER,
            Arc::clone(&r3),
        ),
    )
    .await
    .expect("takeover e5");
    let FailoverOutcome::BecameOwner {
        owner: mut owner3, ..
    } = outcome
    else {
        panic!("expected BecameOwner");
    };
    assert_eq!(owner3.head().epoch, Epoch(5));
    owner3
        .commit_batch(n3.env(), vec![Bytes::from_static(b"e5-w1")])
        .await
        .expect("e5-w1");

    let live = BTreeMap::from([("n2".to_owned(), rec2_fresh)]);
    owner3
        .reconcile_membership(n3.env(), "az-c", &live, &policy)
        .await
        .expect("add n2");
    owner3
        .reconcile_membership(n3.env(), "az-c", &live, &policy)
        .await
        .expect("promote n2 e6");
    assert_eq!(owner3.head().epoch, Epoch(6));

    cluster.network().set_faults(NetworkFaults::default());
    (r3.snapshot_entries().await, n3.env().clock().now().0)
}

#[tokio::test]
async fn repeated_shrink_regrow_and_archive_takeover_replays_deterministically() {
    let (snap_a, time_a) = Box::pin(run_multi_epoch_scenario(8108)).await;
    let (snap_b, time_b) = Box::pin(run_multi_epoch_scenario(8108)).await;
    assert_eq!(snap_a, snap_b, "identical seed must replay identical log");
    assert_eq!(
        time_a, time_b,
        "identical seed must replay identical virtual timestamps"
    );

    // Verify all 5 user writes across E1..E5 survived intact.
    let data_values: Vec<Bytes> = snap_a
        .values()
        .filter_map(|(_, payload)| match LogRecord::decode(payload).ok()? {
            LogRecord::Data { payload } => Some(payload),
            LogRecord::Barrier { .. } => None,
        })
        .collect();
    assert_eq!(
        data_values,
        vec![
            Bytes::from_static(b"e1-w1"),
            Bytes::from_static(b"e2-w1"),
            Bytes::from_static(b"e3-w1"),
            Bytes::from_static(b"e4-w1"),
            Bytes::from_static(b"e5-w1"),
        ]
    );
}

async fn run_with_post_apply_ambiguous_fault<F: std::future::Future>(
    cluster: &SimCluster,
    expected_epoch: Epoch,
    fut: F,
) -> F::Output {
    cluster.store().set_faults(ObjectStoreFaults {
        indeterminate_prob: 1.0,
        min_latency_ms: 50,
        max_latency_ms: 50,
        ..ObjectStoreFaults::default()
    });
    let store = Arc::clone(cluster.store());
    let world = Arc::clone(cluster.world_clock());
    let done = Arc::new(AtomicBool::new(false));
    let done_drv = Arc::clone(&done);
    let head_obj = ObjectPath::parse("partitions/p0/head").expect("head path");
    let driver = tokio::spawn(async move {
        let mut tripped = false;
        while !done_drv.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world.advance(Duration::from_millis(25));
            if !tripped
                && let Ok(obj) = store.inner().get(&head_obj, None).await
                && let Ok(head) = PartitionHead::from_json_bytes(&obj.bytes)
                && head.epoch == expected_epoch
            {
                // The conditional put just applied and returned Indeterminate; trip outage so
                // cas_update_head's follow-up load_head fails -> CoordError::AmbiguousWrite.
                tripped = true;
                store.set_faults(ObjectStoreFaults {
                    outage: true,
                    ..ObjectStoreFaults::default()
                });
            }
        }
    });
    let out = fut.await;
    done.store(true, Ordering::SeqCst);
    driver.await.expect("driver");
    cluster.store().set_faults(ObjectStoreFaults::default());
    out
}

#[tokio::test]
async fn ambiguous_write_and_cancel_during_reconfig_reconciles_landed_epoch_without_resurrection() {
    let mut cluster = SimCluster::new(8109, Redundancy::MultiZone);
    let (n1, r1, _n2, _r2, mut owner) = setup_rf2_owner(&mut cluster).await;
    let p1 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"rf2-before")])
        .await
        .expect("rf2-before")[0];

    // 1. Shrink CAS lands Epoch 2 in object storage yet returns AmbiguousWrite.
    let err =
        run_with_post_apply_ambiguous_fault(&cluster, Epoch(2), owner.shrink_to_degraded(n1.env()))
            .await
            .expect_err("shrink CAS must return AmbiguousWrite");
    assert!(matches!(
        err,
        ReplError::Coord(CoordError::AmbiguousWrite(_))
    ));
    assert_eq!(owner.head().epoch, Epoch(1));

    // Store heals while n2 is ALSO healthy: recover_and_activate MUST adopt landed Epoch 2,
    // NEVER resurrect stale Epoch 1!
    let barrier2 = owner
        .recover_and_activate(n1.env())
        .await
        .expect("reconcile landed Epoch 2");
    assert_eq!(owner.head().epoch, Epoch(2));
    assert!(owner.head().degraded && owner.head().activated && !owner.is_stepped_down());
    assert!(barrier2 > p1);

    // 2. Degraded RF-1 promote_learner lands Epoch 3 yet returns AmbiguousWrite:
    //    recover_and_activate MUST adopt landed Epoch 3 instead of self-fencing against Epoch 2!
    let policy = fast_policy();
    owner.add_learner(n1.env(), "n2").await.expect("add n2");
    let prog = owner
        .catch_up_learner(n1.env(), "n2", &policy)
        .await
        .expect("catchup n2");
    assert!(prog.ready_to_promote);

    let err = run_with_post_apply_ambiguous_fault(
        &cluster,
        Epoch(3),
        owner.promote_learner(n1.env(), "n2"),
    )
    .await
    .expect_err("promote CAS must return AmbiguousWrite");
    assert!(matches!(
        err,
        ReplError::Coord(CoordError::AmbiguousWrite(_))
    ));
    assert_eq!(owner.head().epoch, Epoch(2));

    let barrier3 = owner
        .recover_and_activate(n1.env())
        .await
        .expect("reconcile landed Epoch 3 without self-fencing");
    assert_eq!(owner.head().epoch, Epoch(3));
    assert!(!owner.head().degraded && owner.head().activated);
    assert!(barrier3 > barrier2);
    assert_data_payload(&r1, p1, b"rf2-before").await;
}

#[tokio::test]
async fn restarted_rf2_owner_shrinks_during_peer_outage_but_wiped_restart_refuses_shrink() {
    let mut cluster = SimCluster::new(8110, Redundancy::MultiZone);
    let (n1, r1, _n2, _r2, mut owner) = setup_rf2_owner(&mut cluster).await;
    let p1 = owner
        .commit_batch(n1.env(), vec![Bytes::from_static(b"committed-e1")])
        .await
        .expect("commit e1")[0];

    // Isolate az-b (n2) AND simulate a clean restart of n1 (durable log intact, ready = false).
    cluster.network().cut_zone("az-b");
    let (head, tok) = load_head(n1.env().primary_store(), "p0")
        .await
        .expect("load head");
    assert!(head.activated && !head.degraded);
    let r1_reopened = Arc::new(
        ReplicaState::open("p0", n1.env().log_device().expect("log"))
            .await
            .expect("reopen r1"),
    );
    let mut restarted =
        PartitionOwner::new("n1", head.clone(), tok.clone(), Arc::clone(&r1_reopened))
            .expect("restarted owner");

    // Rehydration cannot reach n2 -> fails with QuorumFailed.
    assert!(matches!(
        restarted.recover_and_activate(n1.env()).await,
        Err(ReplError::QuorumFailed { .. })
    ));

    // A restarted owner with a WIPED disk MUST NOT shrink (would lose committed Epoch-1 log).
    let (n3, empty_r3) = wire_node_replica(&mut cluster, "n3", "az-c").await;
    let mut wiped_owner =
        PartitionOwner::new("n1", head, tok, Arc::clone(&empty_r3)).expect("wiped owner");
    assert!(matches!(
        wiped_owner.shrink_to_degraded(n3.env()).await,
        Err(ReplError::EpochNotActivated { epoch: Epoch(1) })
    ));

    // Cleanly restarted n1 (with intact Barrier(1)) shrinks to degraded RF 1 Epoch 2 with RPO 0!
    let barrier2 = restarted
        .shrink_to_degraded(n1.env())
        .await
        .expect("intact restarted RF-2 owner must shrink cleanly");
    assert_eq!(restarted.head().epoch, Epoch(2));
    assert!(restarted.head().degraded && restarted.head().activated);
    assert!(barrier2 > p1);
    let p2 = restarted
        .commit_batch(n1.env(), vec![Bytes::from_static(b"after-restart-shrink")])
        .await
        .expect("write after shrink")[0];
    assert_data_payload(&r1_reopened, p1, b"committed-e1").await;
    assert_data_payload(&r1_reopened, p2, b"after-restart-shrink").await;
    let _ = r1;
}

#[tokio::test]
async fn cross_epoch_a6_fences_do_not_collide_and_hyphenated_node_ids_do_not_cross_fence() {
    let mut cluster = SimCluster::new(8111, Redundancy::MultiZone);
    let (node, r_node) = wire_node_replica(&mut cluster, "node", "az-a").await;
    let (_node_a, _r_node_a) = wire_node_replica(&mut cluster, "node-a", "az-b").await;

    // Degraded RF-1 owner "node" at Epoch 4 (simulate via initial + shrink/regrow or direct Epoch 1).
    let head = PartitionHead::initial("p0", "node", BTreeSet::from(["node".to_owned()]), 1)
        .expect("degraded initial");
    let tok = create_head(node.env().primary_store(), &head)
        .await
        .expect("create");
    let mut owner = PartitionOwner::new("node", head, tok, Arc::clone(&r_node)).expect("owner");
    owner
        .recover_and_activate(node.env())
        .await
        .expect("activate e1");

    // 1. Placing a higher-epoch fence for hyphenated peer "node-a" MUST NOT fence "node"!
    let peer_fence = ArchiveFenceRef {
        survivor_node: "node-a".to_owned(),
        next_seq: 2,
    };
    place_archive_fence(
        node.env().primary_store(),
        "p0",
        &peer_fence,
        "other",
        Epoch(5),
    )
    .await
    .expect("place node-a fence");
    owner
        .commit_batch(node.env(), vec![Bytes::from_static(b"still-owner")])
        .await
        .expect("node-a fence must not fence node");

    // 2. Stale lower-epoch fence for ("node", next_seq = 3) at Epoch 1 does NOT prevent
    //    Epoch 2 fence at ("node", next_seq = 3) from being written and fencing "node"!
    let fence = ArchiveFenceRef {
        survivor_node: "node".to_owned(),
        next_seq: 3,
    };
    place_archive_fence(node.env().primary_store(), "p0", &fence, "n3", Epoch(1))
        .await
        .expect("stale epoch-1 fence");
    assert!(owner.read_index(node.env()).await.is_ok());

    place_archive_fence(node.env().primary_store(), "p0", &fence, "n4", Epoch(2))
        .await
        .expect("epoch-2 fence must not collide with epoch-1 fence");
    assert!(matches!(
        owner.read_index(node.env()).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
}

#[tokio::test]
async fn takeover_computes_post_stagger_a6_fence_and_validates_replica_and_partition_id() {
    let mut cluster = SimCluster::new(8112, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-c").await;

    let mut bad_head =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("degraded");
    bad_head.partition_id = "p0/nested".to_owned();
    assert!(matches!(
        compute_archive_fence(n1.env().primary_store(), &bad_head).await,
        Err(ReplError::Coord(CoordError::InvalidId { .. }))
    ));

    let _ = renew_liveness(&n1, "n1", "az-a", "10.0.0.1:7000", 1).await;
    let _ = renew_liveness(&n3, "n3", "az-c", "10.0.0.3:7000", 1).await;
    let head =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("degraded");
    let tok = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");
    let mut owner1 = PartitionOwner::new("n1", head, tok, Arc::clone(&r1)).expect("owner1");
    owner1.recover_and_activate(n1.env()).await.expect("act e1");
    owner1
        .commit_batch(n1.env(), vec![Bytes::from_static(b"pre-stagger")])
        .await
        .expect("pre-stagger");

    let mut tracker3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut storm3 = StormGuard::default();
    let _ = expire_owner_liveness(&cluster, &n3, &mut tracker3).await;

    let wrong_replica = Arc::new(
        ReplicaState::open("p1", n3.env().log_device().expect("log3"))
            .await
            .expect("open p1"),
    );
    assert!(matches!(
        takeover_and_activate(
            n3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut storm3,
            Duration::ZERO,
            wrong_replica,
        )
        .await,
        Err(ReplError::InvalidRequest(_))
    ));
    let (still_head, _) = load_head(n3.env().primary_store(), "p0")
        .await
        .expect("head unchanged");
    assert_eq!(
        (still_head.epoch, r3.promised_epoch().await),
        (Epoch(1), Epoch(0))
    );

    let world = Arc::clone(cluster.world_clock());
    let n1_env = n1.env();
    let (takeover_res, during_pos) = tokio::join!(
        takeover_and_activate(
            n3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut storm3,
            DEFAULT_BASE_STAGGER,
            Arc::clone(&r3),
        ),
        async move {
            tokio::task::yield_now().await;
            world.advance(Duration::from_millis(200));
            let pos = owner1
                .commit_batch(
                    n1_env,
                    vec![
                        Bytes::from_static(b"during-stagger-1"),
                        Bytes::from_static(b"during-stagger-2"),
                    ],
                )
                .await
                .expect("write during stagger");
            for _ in 0..40 {
                tokio::task::yield_now().await;
                world.advance(Duration::from_millis(50));
            }
            pos[1]
        }
    );
    let FailoverOutcome::BecameOwner {
        owner: owner3,
        barrier_pos,
        archive_fence,
    } = takeover_res.expect("post-stagger takeover")
    else {
        panic!("expected BecameOwner");
    };
    let fence = archive_fence.expect("A6 fence");
    assert_eq!(
        (fence.next_seq, barrier_pos),
        (during_pos.0 + 1, LogPosition(during_pos.0 + 1))
    );
    assert_eq!(owner3.head().epoch, Epoch(2));
    assert_data_payload(&r3, during_pos, b"during-stagger-2").await;
}

#[tokio::test]
async fn wiped_learner_log_mismatch_invalidates_stale_durable_and_blocks_premature_promotion() {
    let mut cluster = SimCluster::new(8113, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (n3, _r3) = wire_node_replica(&mut cluster, "n3", "az-b").await;

    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("degraded initial");
    let tok = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");
    let mut owner = PartitionOwner::new("n1", head, tok, Arc::clone(&r1)).expect("owner");
    owner.recover_and_activate(n1.env()).await.expect("act e1");

    // Write 100 entries so catch-up requires > 1 chunk under max_catchup_chunks_per_tick = 1.
    let payloads: Vec<Bytes> = (0..100_u8)
        .map(|i| Bytes::from(format!("entry-{i}")))
        .collect();
    owner
        .commit_batch(n1.env(), payloads)
        .await
        .expect("100 entries");

    let policy = ReconfigPolicy {
        max_catchup_chunks_per_tick: 1,
        learner_catchup_lag: 8,
        ..fast_policy()
    };
    owner.add_learner(n1.env(), "n3").await.expect("add n3");

    // Catch n3 completely up so learner_durable reaches commit_index (101).
    let mut ready = false;
    for _ in 0..8 {
        let prog = owner
            .catch_up_learner(n1.env(), "n3", &policy)
            .await
            .expect("initial catchup");
        if prog.ready_to_promote {
            ready = true;
            break;
        }
    }
    assert!(ready, "n3 should catch up initially");

    // Commit 2 more entries (still within lag 8), then wipe n3's disk and restart n3!
    owner
        .commit_batch(
            n1.env(),
            vec![
                Bytes::from_static(b"extra-1"),
                Bytes::from_static(b"extra-2"),
            ],
        )
        .await
        .expect("extra writes");
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n3".to_owned(),
        wipe_disk: true,
    });
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n3".to_owned(),
    });
    let r3_wiped = Arc::new(
        ReplicaState::open("p0", n3.env().log_device().expect("log3"))
            .await
            .expect("open wiped r3"),
    );
    cluster.network().set_handler(
        "n3",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r3_wiped),
            log: Arc::clone(n3.env().sim_log().expect("sim_log3")),
        }),
    );

    // Tick with max_catchup_chunks_per_tick = 1 receives LogMismatch and backtracks to pos 1.
    // Stale learner_durable MUST be invalidated -> ready_to_promote MUST be false!
    let after_wipe = owner
        .catch_up_learner(n1.env(), "n3", &policy)
        .await
        .expect("backtrack tick");
    assert!(!after_wipe.ready_to_promote);
    assert_eq!(after_wipe.durable_position, LogPosition(0));
    assert_eq!(after_wipe.lag, owner.commit_index().0);

    // Subsequent ticks re-stream from pos 1 and eventually make n3 ready to promote again.
    let mut recaught = false;
    for _ in 0..8 {
        let prog = owner
            .catch_up_learner(n1.env(), "n3", &policy)
            .await
            .expect("re-catchup");
        if prog.ready_to_promote {
            recaught = true;
            break;
        }
    }
    assert!(recaught, "wiped n3 must re-catch-up before promotion");
    assert_eq!(r3_wiped.last_point().await.position, owner.commit_index());
}
