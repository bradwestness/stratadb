//! Comprehensive tests for `strata-sim` virtual seams, fault schedules, trace replay,
//! failure artifacts, and invariant checkers (`A1`–`A6`, `I1`–`I6`, `I13`–`I14`, `L1`–`L2`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_sim::{
    CommittedRecord, EpochConfig, FailureArtifact, FaultEvent, FaultSchedule, HistoryOracle,
    InvariantId, LivenessOracle, LogFaults, MutationOracle, NetworkFaults, ObjectStoreFaults,
    PeerHandler, PeerResponseFuture, ProtocolOracle, ReadObservation, SimCluster, SimLogDevice,
    SimNetwork, SimObjectStore, SimProfile, SimWorldClock, boot_sim_node,
};
use strata_substrate::testkit::{
    ObjectStoreSuiteConfig, run_log_device_suite, run_object_store_suite,
};
use strata_substrate::{
    DurabilityClass, Env, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, ObjectPath,
    ObjectStore, PutMode, Redundancy, ReplicaMeta, StoreError, Transport, TransportError,
};

struct CountingEchoHandler {
    calls: AtomicU64,
}

impl CountingEchoHandler {
    const fn new() -> Self {
        Self {
            calls: AtomicU64::new(0),
        }
    }

    fn count(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }
}

impl PeerHandler for CountingEchoHandler {
    fn handle(&self, from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        let seq = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let reply = Bytes::from(format!(
            "{from_node}:{method}:{seq}:{}",
            String::from_utf8_lossy(&payload)
        ));
        Box::pin(async move { Ok(reply) })
    }
}

fn entry(pos: u64, epoch: u64, data: &'static [u8]) -> LogEntry {
    LogEntry {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        payload: Bytes::from_static(data),
    }
}

#[tokio::test]
async fn sim_seams_pass_substrate_conformance_suites() {
    let store = Arc::new(SimObjectStore::new(42, Redundancy::MultiZone));
    run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
        .await
        .expect("SimObjectStore must satisfy OS1-OS11");

    let world = Arc::new(SimWorldClock::default());
    let log = SimLogDevice::new(42, DurabilityClass::Node, world.node_clock());
    run_log_device_suite(&log)
        .await
        .expect("SimLogDevice must satisfy LD1-LD4");

    let node = boot_sim_node(
        "sim-node-1",
        "z1",
        7,
        &Arc::new(SimObjectStore::new(7, Redundancy::MultiZone)),
    )
    .expect("sim node boots");
    assert_eq!(node.config().node_id, "sim-node-1");
}

#[tokio::test]
async fn sim_object_store_injects_throttling_indeterminate_outage_and_node_isolation() {
    async fn run_trace(seed: u64) -> Vec<u8> {
        let store = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
        store.set_faults(ObjectStoreFaults {
            unavailable_prob: 0.2,
            throttle_prob: 0.15,
            indeterminate_prob: 0.25,
            outage: false,
            min_latency_ms: 0,
            max_latency_ms: 0,
        });
        let mut trace = Vec::new();
        for i in 0..40_u32 {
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

    assert_eq!(run_trace(0xDEAD_BEEF).await, run_trace(0xDEAD_BEEF).await);

    // Per-node isolation blocks only the targeted node while peers keep access.
    let world = Arc::new(SimWorldClock::default());
    let store = Arc::new(SimObjectStore::with_clock(
        99,
        Redundancy::MultiZone,
        Arc::clone(&world),
    ));
    let n1 = store.for_node("n1", world.node_clock());
    let n2 = store.for_node("n2", world.node_clock());
    store.set_node_blocked("n1", true);

    let path = ObjectPath::parse("cluster/head").expect("path");
    assert!(matches!(
        n1.put(&path, Bytes::from_static(b"a"), PutMode::Create)
            .await,
        Err(StoreError::Unavailable(_))
    ));
    n2.put(&path, Bytes::from_static(b"b"), PutMode::Create)
        .await
        .expect("unblocked node writes cleanly");
}

#[tokio::test]
async fn sim_log_device_models_torn_unsynced_tails_crashes_and_disk_wipes() {
    let world = Arc::new(SimWorldClock::default());
    let log = Arc::new(SimLogDevice::new(
        11,
        DurabilityClass::Node,
        world.node_clock(),
    ));

    // Durable write succeeds and survives crash.
    log.append(None, &[entry(1, 1, b"durable-1")])
        .await
        .expect("durable append");
    log.save_meta(&ReplicaMeta {
        promised_epoch: Epoch(4),
        ..ReplicaMeta::default()
    })
    .await
    .expect("save meta");

    // Slow fdatasync stalls until crash discards the unsynced volatile write (torn tail).
    log.set_faults(LogFaults {
        sync_delay_ms: 50,
        io_error_prob: 0.0,
        corrupt: false,
    });
    let log_writer = Arc::clone(&log);
    let inflight = tokio::spawn(async move {
        log_writer
            .append(None, &[entry(2, 1, b"unsynced-torn")])
            .await
    });
    tokio::task::yield_now().await;
    world.advance(Duration::from_millis(10));
    log.crash();
    let res = inflight.await.expect("join");
    assert!(matches!(res, Err(LogError::Io(_))));
    assert_eq!(log.stats().crashes, 1);
    assert_eq!(log.stats().torn_tails_discarded, 1);

    // Durable entry 1 and ReplicaMeta survived the crash; entry 2 was cleanly discarded.
    assert_eq!(
        log.read(LogPosition(1), 10).await.expect("read"),
        vec![entry(1, 1, b"durable-1")]
    );
    assert_eq!(
        log.load_meta().await.expect("meta"),
        Some(ReplicaMeta {
            promised_epoch: Epoch(4),
            ..ReplicaMeta::default()
        })
    );

    // Disk wipe drops all durable entries and metadata.
    log.wipe_disk();
    assert_eq!(
        log.read(LogPosition(1), 10).await.expect("read"),
        Vec::<LogEntry>::new()
    );
    assert_eq!(log.load_meta().await.expect("meta"), None);
}

#[tokio::test]
async fn sim_network_models_asymmetric_partitions_zone_cuts_duplication_and_stream_breaks() {
    let world = Arc::new(SimWorldClock::default());
    let net = Arc::new(SimNetwork::new(77));
    let h1 = Arc::new(CountingEchoHandler::new());
    let h2 = Arc::new(CountingEchoHandler::new());
    let h3 = Arc::new(CountingEchoHandler::new());

    net.register_node("n1", "az-a", Some(h1.clone()));
    net.register_node("n2", "az-a", Some(h2.clone()));
    net.register_node("n3", "az-b", Some(h3.clone()));

    let t1 = net.transport_for("n1", world.node_clock());
    let t2 = net.transport_for("n2", world.node_clock());
    let t3 = net.transport_for("n3", world.node_clock());

    // Asymmetric partition: n1 -> n2 blocked.
    // - n1 -> n2 fails before reaching n2's handler.
    // - n2 -> n1 reaches n1's handler, then fails on the blocked return path n1 -> n2.
    net.partition_link("n1", "n2");
    let h1_before = h1.count();
    let h2_before = h2.count();
    assert!(matches!(
        t1.call("n2", "append", Bytes::from_static(b"hi")).await,
        Err(TransportError::Unreachable(_))
    ));
    assert_eq!(h2.count(), h2_before);
    assert!(matches!(
        t2.call("n1", "append", Bytes::from_static(b"hi")).await,
        Err(TransportError::Unreachable(_))
    ));
    assert_eq!(h1.count(), h1_before + 1);
    net.heal_link("n1", "n2");
    assert!(
        t2.call("n1", "append", Bytes::from_static(b"hi"))
            .await
            .is_ok()
    );

    // Zone cut on az-b blocks cross-zone n1 <-> n3 while keeping intra-zone n1 <-> n2 intact.
    net.cut_zone("az-b");
    assert!(matches!(
        t1.call("n3", "ping", Bytes::new()).await,
        Err(TransportError::Unreachable(_))
    ));
    assert!(matches!(
        t3.call("n1", "ping", Bytes::new()).await,
        Err(TransportError::Unreachable(_))
    ));
    assert!(t1.call("n2", "ping", Bytes::new()).await.is_ok());
    net.heal_zone("az-b");

    // Duplication executes the handler twice before replying.
    let before = h3.count();
    net.set_faults(NetworkFaults {
        duplicate_prob: 1.0,
        ..NetworkFaults::default()
    });
    assert!(t1.call("n3", "dup", Bytes::from_static(b"x")).await.is_ok());
    assert_eq!(h3.count(), before + 2);

    // Stream break executes the handler once, then returns Timeout to the caller.
    let before_break = h3.count();
    net.set_faults(NetworkFaults {
        stream_break_prob: 1.0,
        ..NetworkFaults::default()
    });
    assert!(matches!(
        t1.call("n3", "ambig", Bytes::from_static(b"y")).await,
        Err(TransportError::Timeout)
    ));
    assert_eq!(h3.count(), before_break + 1);
}

#[tokio::test]
async fn cluster_schedules_replay_with_identical_trace_hashes_and_roundtrip_artifacts() {
    async fn run_profile(
        seed: u64,
        profile: SimProfile,
    ) -> (u64, FaultSchedule, strata_sim::SimTrace) {
        let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
        let _n1 = cluster
            .add_node("n1", "az-a", DurabilityClass::Node, None)
            .expect("n1");
        let _n2 = cluster
            .add_node("n2", "az-b", DurabilityClass::Node, None)
            .expect("n2");
        let _n3 = cluster
            .add_node("n3", "az-c", DurabilityClass::Node, None)
            .expect("n3");

        let schedule = FaultSchedule::generate(seed, profile, &cluster.topology(), 2_000);
        cluster.run_schedule(&schedule).await;
        (cluster.trace().hash(), schedule, cluster.trace().clone())
    }

    for profile in [
        SimProfile::Smoke,
        SimProfile::Safe,
        SimProfile::ZoneCut,
        SimProfile::Degraded,
        SimProfile::Split,
        SimProfile::OsDown,
        SimProfile::Skew,
    ] {
        let (h1, sched1, trace1) = run_profile(0xC0FF_EE42, profile).await;
        let (h2, sched2, _) = run_profile(0xC0FF_EE42, profile).await;
        assert_eq!(h1, h2, "profile {profile} must replay identically");
        assert_eq!(sched1, sched2);

        if profile == SimProfile::Degraded {
            let violation = strata_sim::InvariantViolation::new(
                InvariantId::I1,
                "synthetic failure for replay artifact test",
            )
            .with_ctx("partition", "p0");
            let artifact = violation.into_artifact(sched1, trace1);
            let encoded = artifact.to_toml().expect("serialize artifact");
            let decoded = FailureArtifact::from_toml(&encoded).expect("deserialize artifact");
            assert_eq!(decoded, artifact);
        }
    }
}

#[test]
fn protocol_oracle_enforces_a1_through_a6() {
    let mut oracle = ProtocolOracle::default();

    // A1: monotonic promised_epoch.
    oracle.observe_promise("n1", Epoch(2)).expect("A1 ok");
    let err = oracle
        .observe_promise("n1", Epoch(1))
        .expect_err("A1 regression");
    assert_eq!(err.id, InvariantId::A1);

    // Register epoch 2 (RF 2: n1, n2).
    oracle
        .register_epoch(EpochConfig {
            epoch: Epoch(2),
            owner: "n1".to_owned(),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            degraded: false,
            archive_takeover_fence: None,
        })
        .expect("register epoch 2");

    // A2: prev match check.
    oracle
        .observe_replica_append(
            "n1",
            LogPoint {
                position: LogPosition(0),
                epoch: Epoch(0),
            },
            LogPoint {
                position: LogPosition(1),
                epoch: Epoch(2),
            },
        )
        .expect("pos 1 ok");
    let err_a2 = oracle
        .observe_replica_append(
            "n1",
            LogPoint {
                position: LogPosition(1),
                epoch: Epoch(99),
            },
            LogPoint {
                position: LogPosition(2),
                epoch: Epoch(2),
            },
        )
        .expect_err("A2 mismatch");
    assert_eq!(err_a2.id, InvariantId::A2);

    // A4: commit before epoch activation fails.
    let err_a4 = oracle
        .check_commit(Epoch(2), LogPosition(1))
        .expect_err("A4 before activation");
    assert_eq!(err_a4.id, InvariantId::A4);

    // Activate epoch 2, then A3 fails until both replicas are durable at pos 1.
    oracle.observe_epoch_activated(Epoch(2)).expect("activate");
    let err_a3 = oracle
        .check_commit(Epoch(2), LogPosition(1))
        .expect_err("A3 single replica");
    assert_eq!(err_a3.id, InvariantId::A3);

    oracle
        .observe_replica_append(
            "n2",
            LogPoint {
                position: LogPosition(0),
                epoch: Epoch(0),
            },
            LogPoint {
                position: LogPosition(1),
                epoch: Epoch(2),
            },
        )
        .expect("n2 pos 1");
    oracle
        .check_commit(Epoch(2), LogPosition(1))
        .expect("RF 2 commit ok");
}

#[test]
fn protocol_oracle_enforces_a5_and_a6_degraded_and_archive_takeover() {
    let mut oracle = ProtocolOracle::default();

    // A6: archive takeover without fence must fail.
    oracle
        .register_epoch(EpochConfig {
            epoch: Epoch(3),
            owner: "n3".to_owned(),
            replicas: BTreeSet::from(["n3".to_owned()]),
            degraded: true,
            archive_takeover_fence: Some(("n1".to_owned(), 7)),
        })
        .expect("register epoch 3");
    let err_a6 = oracle
        .observe_epoch_activated(Epoch(3))
        .expect_err("A6 missing fence");
    assert_eq!(err_a6.id, InvariantId::A6);

    oracle.observe_archive_fence("n1", 7);
    oracle
        .observe_epoch_activated(Epoch(3))
        .expect("A6 satisfied");

    // A5: degraded RF-1 commit requires matching-epoch object-store upload.
    oracle
        .observe_replica_append(
            "n3",
            LogPoint {
                position: LogPosition(0),
                epoch: Epoch(0),
            },
            LogPoint {
                position: LogPosition(1),
                epoch: Epoch(3),
            },
        )
        .expect("n3 pos 1");
    let err_a5 = oracle
        .check_commit(Epoch(3), LogPosition(1))
        .expect_err("A5 missing upload");
    assert_eq!(err_a5.id, InvariantId::A5);

    oracle.observe_degraded_upload(Epoch(3), LogPosition(1));
    oracle
        .check_commit(Epoch(3), LogPosition(1))
        .expect("A5 satisfied");
}

fn committed(
    pos: u64,
    epoch: u64,
    owner: &str,
    payload: &Bytes,
    idem: Option<&str>,
) -> CommittedRecord {
    CommittedRecord {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        owner: owner.to_owned(),
        payload: payload.clone(),
        idempotency_key: idem.map(str::to_owned),
    }
}

#[test]
fn history_oracle_enforces_i1_through_i6() {
    let mut history = HistoryOracle::default();
    let p1 = Bytes::from_static(b"doc-v1");
    let p2 = Bytes::from_static(b"doc-v2");

    history
        .record_commit(committed(1, 1, "n1", &p1, Some("idem-1")))
        .expect("commit 1");
    history.record_ack(LogPosition(1), p1.clone());
    history.record_archived(LogPosition(1), p1.clone());

    // I4: conflicting commit in same epoch.
    assert_eq!(
        history
            .record_commit(committed(1, 1, "n2", &p2, None))
            .expect_err("I4")
            .id,
        InvariantId::I4
    );

    // I3: conflicting commit in different epoch.
    assert_eq!(
        history
            .record_commit(committed(1, 2, "n2", &p2, None))
            .expect_err("I3")
            .id,
        InvariantId::I3
    );

    // I6: duplicate idempotency key at a new position.
    assert_eq!(
        history
            .record_commit(committed(2, 1, "n1", &p2, Some("idem-1")))
            .expect_err("I6")
            .id,
        InvariantId::I6
    );

    // I1: durability check catches lost acked write.
    assert_eq!(
        history
            .verify_durability(&BTreeMap::new())
            .expect_err("I1 lost")
            .id,
        InvariantId::I1
    );
    history
        .verify_durability(&BTreeMap::from([(LogPosition(1), p1.clone())]))
        .expect("I1 ok");

    // I2: archive completeness catches missing archived entry.
    history
        .record_commit(committed(2, 1, "n1", &p2, None))
        .expect("commit 2");
    assert_eq!(
        history
            .verify_archive_completeness(LogPosition(2))
            .expect_err("I2 missing pos 2")
            .id,
        InvariantId::I2
    );
    history.record_archived(LogPosition(2), p2.clone());
    history
        .verify_archive_completeness(LogPosition(2))
        .expect("I2 ok");

    // I5: linearizable reads.
    history
        .check_read(ReadObservation {
            min_required_position: LogPosition(1),
            max_allowed_position: LogPosition(2),
            observed_position: LogPosition(2),
        })
        .expect("I5 ok");
    assert_eq!(
        history
            .check_read(ReadObservation {
                min_required_position: LogPosition(2),
                max_allowed_position: LogPosition(2),
                observed_position: LogPosition(1),
            })
            .expect_err("I5 stale")
            .id,
        InvariantId::I5
    );
}

#[test]
fn mutation_and_liveness_oracles_enforce_i13_i14_l1_and_l2() {
    // I13 & I14: patch splicing and delete before-image fidelity.
    let mut mutations = MutationOracle::default();
    let key = Bytes::from_static(b"k1");
    mutations.apply_put(key.clone(), Bytes::from_static(b"{\"a\":1}"));
    mutations
        .check_patch(
            key.clone(),
            &Bytes::from_static(b"{\"a\":2}"),
            &Bytes::from_static(b"{\"a\":2}"),
        )
        .expect("I13 ok");
    assert_eq!(
        mutations
            .check_patch(
                key.clone(),
                &Bytes::from_static(b"{\"a\":3}"),
                &Bytes::from_static(b"{\"a\":4}"),
            )
            .expect_err("I13 mismatch")
            .id,
        InvariantId::I13
    );
    assert_eq!(
        mutations
            .check_delete(&key, Some(&Bytes::from_static(b"{\"a\":999}")))
            .expect_err("I14 bad before-image")
            .id,
        InvariantId::I14
    );

    // L1 & L2: liveness bounds.
    LivenessOracle::check_writer_recovery(100, Some(350), 500).expect("L1 ok");
    assert_eq!(
        LivenessOracle::check_writer_recovery(100, Some(900), 500)
            .expect_err("L1 exceeded")
            .id,
        InvariantId::L1
    );
    LivenessOracle::check_rf2_regrow(200, Some(600), 500).expect("L2 ok");
    assert_eq!(
        LivenessOracle::check_rf2_regrow(200, None, 500)
            .expect_err("L2 never regrew")
            .id,
        InvariantId::L2
    );
}

#[test]
fn cluster_apply_fault_updates_wall_skew_and_heals_cleanly() {
    let mut cluster = SimCluster::new(55, Redundancy::MultiZone);
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    cluster.apply_fault(&FaultEvent::SetWallSkew {
        node_id: "n1".to_owned(),
        offset_us: 123_456,
    });
    assert_eq!(
        cluster.node("n1").expect("n1").clock.wall_offset_us(),
        123_456
    );
    cluster.apply_fault(&FaultEvent::HealAll);
    assert!(!cluster.store().faults().outage);
    assert_eq!(cluster.node("n1").expect("n1").clock.wall_offset_us(), 0);
}

#[test]
fn protocol_oracle_rejects_stale_epoch_quorum_unregistered_activation_and_epoch_regression() {
    let mut oracle = ProtocolOracle::default();

    // Unregistered epoch activation must fail so A6 cannot be bypassed.
    let err_unreg = oracle
        .observe_epoch_activated(Epoch(1))
        .expect_err("unregistered epoch activation must fail");
    assert_eq!(err_unreg.id, InvariantId::A4);

    // Epoch 1: n1 and n2 both persist (pos=1, epoch=1); n2 also holds stale uncommitted (pos=2, epoch=1).
    oracle
        .register_epoch(EpochConfig {
            epoch: Epoch(1),
            owner: "n1".to_owned(),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            degraded: false,
            archive_takeover_fence: None,
        })
        .expect("register epoch 1");
    oracle
        .observe_epoch_activated(Epoch(1))
        .expect("activate 1");
    let p0 = LogPoint {
        position: LogPosition(0),
        epoch: Epoch(0),
    };
    let p1 = LogPoint {
        position: LogPosition(1),
        epoch: Epoch(1),
    };
    let stale_p2 = LogPoint {
        position: LogPosition(2),
        epoch: Epoch(1),
    };
    oracle.observe_replica_append("n1", p0, p1).expect("n1 p1");
    oracle.observe_replica_append("n2", p0, p1).expect("n2 p1");
    oracle
        .observe_replica_append("n2", p1, stale_p2)
        .expect("n2 stale p2");

    // Epoch 2 activates with owner n1; n1 appends (pos=2, epoch=2) locally without replicating to n2.
    oracle
        .register_epoch(EpochConfig {
            epoch: Epoch(2),
            owner: "n1".to_owned(),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            degraded: false,
            archive_takeover_fence: None,
        })
        .expect("register epoch 2");
    oracle
        .observe_epoch_activated(Epoch(2))
        .expect("activate 2");
    let new_p2 = LogPoint {
        position: LogPosition(2),
        epoch: Epoch(2),
    };
    oracle
        .observe_replica_append("n1", p1, new_p2)
        .expect("n1 new p2");

    // Premature commit must fail A3 because n2 holds epoch 1 (stale tail) at pos 2, not epoch 2.
    let err_a3 = oracle
        .check_commit(Epoch(2), LogPosition(2))
        .expect_err("stale-epoch replica tail must not count toward quorum");
    assert_eq!(err_a3.id, InvariantId::A3);

    // Once n2 truncates and persists (pos=2, epoch=2), commit succeeds.
    oracle
        .observe_replica_append("n2", p1, new_p2)
        .expect("n2 overwrites stale p2");
    oracle
        .check_commit(Epoch(2), LogPosition(2))
        .expect("matching-epoch quorum commit ok");

    // Epoch regression in observe_replica_append must fail A2.
    let err_reg = oracle
        .observe_replica_append(
            "n1",
            new_p2,
            LogPoint {
                position: LogPosition(3),
                epoch: Epoch(1),
            },
        )
        .expect_err("entry epoch regression must fail A2");
    assert_eq!(err_reg.id, InvariantId::A2);
}

#[test]
fn history_oracle_catches_conflicting_acks_dual_owner_epochs_epoch_regression_and_archive_watermark()
 {
    let p_a = Bytes::from_static(b"payload-a");
    let p_b = Bytes::from_static(b"payload-b");

    // I1: conflicting record_ack at same position must never be masked by overwrite.
    let mut ack_oracle = HistoryOracle::default();
    ack_oracle.record_ack(LogPosition(1), p_a.clone());
    ack_oracle.record_ack(LogPosition(1), p_b.clone());
    assert_eq!(
        ack_oracle
            .verify_durability(&BTreeMap::from([(LogPosition(1), p_b.clone())]))
            .expect_err("conflicting acks must fail I1")
            .id,
        InvariantId::I1
    );

    // I4: dual-owner commits in the same epoch at different positions must fail I4.
    let mut history = HistoryOracle::default();
    history
        .record_commit(committed(1, 3, "n1", &p_a, None))
        .expect("commit pos 1 epoch 3");
    assert_eq!(
        history
            .record_commit(committed(2, 3, "n2", &p_b, None))
            .expect_err("dual owner in same epoch must fail I4")
            .id,
        InvariantId::I4
    );

    // I3: committed epoch regression across positions must fail I3 (both directions).
    assert_eq!(
        history
            .record_commit(committed(2, 2, "n0", &p_b, None))
            .expect_err("epoch regression after predecessor must fail I3")
            .id,
        InvariantId::I3
    );
    history
        .record_commit(committed(5, 4, "n3", &p_b, None))
        .expect("commit pos 5 epoch 4");
    assert_eq!(
        history
            .record_commit(committed(3, 5, "n4", &p_a, None))
            .expect_err("epoch exceeding successor must fail I3")
            .id,
        InvariantId::I3
    );

    // I2: archive watermark missing from archive or missing an acknowledged entry must fail I2.
    let mut archive_oracle = HistoryOracle::default();
    archive_oracle.record_ack(LogPosition(1), p_a.clone());
    assert_eq!(
        archive_oracle
            .verify_archive_completeness(LogPosition(1))
            .expect_err("missing watermark in archive must fail I2")
            .id,
        InvariantId::I2
    );
    archive_oracle.record_archived(LogPosition(2), p_b.clone());
    assert_eq!(
        archive_oracle
            .verify_archive_completeness(LogPosition(2))
            .expect_err("acknowledged pos 1 <= watermark 2 missing from archive must fail I2")
            .id,
        InvariantId::I2
    );
    archive_oracle.record_archived(LogPosition(1), p_a);
    archive_oracle
        .verify_archive_completeness(LogPosition(2))
        .expect("complete archive passes I2");
}

#[tokio::test]
async fn sim_log_device_reset_clears_corrupt_drop_cancels_inflight_and_process_crash_wipes() {
    let world = Arc::new(SimWorldClock::default());
    let log = Arc::new(SimLogDevice::new(
        21,
        DurabilityClass::Node,
        world.node_clock(),
    ));

    // Persist metadata + entry, then corrupt log.
    log.save_meta(&ReplicaMeta {
        promised_epoch: Epoch(7),
        ..ReplicaMeta::default()
    })
    .await
    .expect("save meta");
    log.append(None, &[entry(1, 7, b"before-corrupt")])
        .await
        .expect("append");
    log.set_faults(LogFaults {
        corrupt: true,
        ..LogFaults::default()
    });
    assert!(matches!(
        log.read(LogPosition(1), 10).await,
        Err(LogError::Corrupt(_))
    ));

    // Reset must succeed on corrupt log, clear corrupt state, and preserve ReplicaMeta (A1).
    log.reset(LogPoint {
        position: LogPosition(1),
        epoch: Epoch(7),
    })
    .await
    .expect("reset clears corruption");
    assert!(!log.faults().corrupt);
    assert_eq!(
        log.load_meta().await.expect("meta preserved"),
        Some(ReplicaMeta {
            promised_epoch: Epoch(7),
            ..ReplicaMeta::default()
        })
    );
    log.append(None, &[entry(2, 7, b"after-reset")])
        .await
        .expect("append after reset");

    // Cancelling an in-flight durable write must NOT leak volatile_inflight.
    log.set_faults(LogFaults {
        sync_delay_ms: 50,
        ..LogFaults::default()
    });
    let writer = Arc::clone(&log);
    let inflight =
        tokio::spawn(async move { writer.append(None, &[entry(3, 7, b"cancelled")]).await });
    tokio::task::yield_now().await;
    inflight.abort();
    let _ = inflight.await;

    // Crash on now-idle device must report zero torn tails discarded.
    log.crash();
    assert_eq!(log.stats().torn_tails_discarded, 0);

    // DurabilityClass::Process loses all durable entries and metadata on crash (LD5).
    let volatile_log = SimLogDevice::new(22, DurabilityClass::Process, world.node_clock());
    volatile_log
        .append(None, &[entry(1, 1, b"ephemeral")])
        .await
        .expect("volatile append");
    volatile_log
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(3),
            ..ReplicaMeta::default()
        })
        .await
        .expect("volatile meta");
    volatile_log.crash();
    assert_eq!(
        volatile_log.read(LogPosition(1), 10).await.expect("read"),
        Vec::<LogEntry>::new()
    );
    assert_eq!(volatile_log.load_meta().await.expect("meta"), None);
}

#[tokio::test]
async fn sim_object_store_rechecks_outage_isolation_and_handles_max_latency_without_overflow() {
    let world = Arc::new(SimWorldClock::default());
    let store = Arc::new(SimObjectStore::with_clock(
        33,
        Redundancy::MultiZone,
        Arc::clone(&world),
    ));
    store.set_faults(ObjectStoreFaults {
        min_latency_ms: 50,
        max_latency_ms: 50,
        ..ObjectStoreFaults::default()
    });

    // Inject total outage mid-flight: put must fail after delay without mutating inner store.
    let n1 = store.for_node("n1", world.node_clock());
    let path_outage = ObjectPath::parse("midflight/outage").expect("path");
    let n1_put = n1.clone();
    let p1 = path_outage.clone();
    let task_outage = tokio::spawn(async move {
        n1_put
            .put(&p1, Bytes::from_static(b"nope"), PutMode::Create)
            .await
    });
    tokio::task::yield_now().await;
    store.set_faults(ObjectStoreFaults {
        outage: true,
        min_latency_ms: 50,
        max_latency_ms: 50,
        ..ObjectStoreFaults::default()
    });
    world.advance(Duration::from_millis(50));
    assert!(matches!(
        task_outage.await.expect("join"),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.inner().head(&path_outage).await.is_err());

    // Inject per-node block mid-flight: put must fail after delay without mutating inner store.
    store.set_faults(ObjectStoreFaults {
        min_latency_ms: 50,
        max_latency_ms: 50,
        ..ObjectStoreFaults::default()
    });
    let path_block = ObjectPath::parse("midflight/block").expect("path");
    let n1_put2 = n1.clone();
    let p2 = path_block.clone();
    let task_block = tokio::spawn(async move {
        n1_put2
            .put(&p2, Bytes::from_static(b"blocked"), PutMode::Create)
            .await
    });
    tokio::task::yield_now().await;
    store.set_node_blocked("n1", true);
    world.advance(Duration::from_millis(50));
    assert!(matches!(
        task_block.await.expect("join"),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.inner().head(&path_block).await.is_err());

    // Full u64::MAX latency range must never overflow or poison the store mutex.
    store.heal_all();
    store.set_faults(ObjectStoreFaults {
        unavailable_prob: 1.0,
        min_latency_ms: 0,
        max_latency_ms: u64::MAX,
        ..ObjectStoreFaults::default()
    });
    assert!(matches!(
        store
            .put(&path_block, Bytes::from_static(b"x"), PutMode::Create)
            .await,
        Err(StoreError::Unavailable(_))
    ));
    store.heal_all();
    store
        .put(&path_block, Bytes::from_static(b"ok"), PutMode::Create)
        .await
        .expect("store mutex must remain healthy after max-range delay sampling");
}

#[tokio::test]
async fn vm_pause_stalls_zero_latency_io_and_incoming_rpcs() {
    let mut cluster = SimCluster::new(88, Redundancy::MultiZone);
    let h1 = Arc::new(CountingEchoHandler::new());
    let h2 = Arc::new(CountingEchoHandler::new());
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, Some(h1.clone()))
        .expect("n1");
    let _n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, Some(h2.clone()))
        .expect("n2");

    // Pause n1 for 500ms with default 0ms latencies across all seams.
    cluster.apply_fault(&FaultEvent::VmPause {
        node_id: "n1".to_owned(),
        duration_ms: 500,
    });
    let n1_store = cluster.node("n1").expect("n1").store.clone();
    let n1_log = Arc::clone(&cluster.node("n1").expect("n1").log);
    let n1_tx = cluster.node("n1").expect("n1").transport.clone();
    let n2_tx = cluster.node("n2").expect("n2").transport.clone();

    let store_task = tokio::spawn(async move {
        let p = ObjectPath::parse("pause/obj").expect("path");
        n1_store
            .put(&p, Bytes::from_static(b"v"), PutMode::Create)
            .await
    });
    let log_task = tokio::spawn(async move { n1_log.append(None, &[entry(1, 1, b"v")]).await });
    let out_rpc =
        tokio::spawn(async move { n1_tx.call("n2", "ping", Bytes::from_static(b"out")).await });
    let in_rpc =
        tokio::spawn(async move { n2_tx.call("n1", "ping", Bytes::from_static(b"in")).await });

    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    cluster.world_clock().advance(Duration::from_millis(200));
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert!(
        !store_task.is_finished(),
        "store put must stall during VM pause"
    );
    assert!(
        !log_task.is_finished(),
        "log append must stall during VM pause"
    );
    assert!(
        !out_rpc.is_finished(),
        "outbound RPC must stall during VM pause"
    );
    assert!(
        !in_rpc.is_finished(),
        "incoming RPC to paused callee must stall"
    );
    assert_eq!(h1.count(), 0, "paused callee must not execute handler");

    cluster.world_clock().advance(Duration::from_millis(300));
    store_task.await.expect("join").expect("store ok");
    log_task.await.expect("join").expect("log ok");
    out_rpc.await.expect("join").expect("out rpc ok");
    in_rpc.await.expect("join").expect("in rpc ok");
    assert_eq!(h1.count(), 1);
}

#[test]
fn failure_artifact_toml_roundtrips_high_bit_u64_seeds() {
    let topology = BTreeMap::from([("n1".to_owned(), "az-a".to_owned())]);
    for seed in [0xDEAD_BEEF_CAFE_BABE_u64, u64::MAX, 0] {
        let schedule = FaultSchedule::generate(seed, SimProfile::Safe, &topology, 1_000);
        let trace = strata_sim::SimTrace::default();
        let artifact = strata_sim::InvariantViolation::new(InvariantId::I1, "high-bit seed test")
            .into_artifact(schedule, trace);
        let toml_text = artifact
            .to_toml()
            .expect("high-bit u64 seed must serialize");
        let decoded = FailureArtifact::from_toml(&toml_text).expect("deserialize");
        assert_eq!(decoded, artifact);
    }

    // Backwards-compatible integer seed deserialization.
    let legacy = r#"
seed = 42
profile = "smoke"
horizon_ms = 500
events = []
"#;
    let parsed: FaultSchedule = toml::from_str(legacy).expect("legacy integer seed parses");
    assert_eq!(parsed.seed, 42);
}

#[tokio::test]
async fn boot_sim_node_and_crash_node_wire_identity_clock_and_offline_seams() {
    // boot_sim_node must wire caller's node_id and store's shared SimWorldClock.
    let world = Arc::new(SimWorldClock::default());
    let store = Arc::new(SimObjectStore::with_clock(
        7,
        Redundancy::MultiZone,
        Arc::clone(&world),
    ));
    let node = boot_sim_node("node-alpha", "az-b", 7, &store).expect("boot");

    let path = ObjectPath::parse("boot/check").expect("path");
    store.set_node_blocked("node-alpha", true);
    assert!(matches!(
        node.env()
            .primary_store()
            .put(&path, Bytes::from_static(b"x"), PutMode::Create)
            .await,
        Err(StoreError::Unavailable(_))
    ));
    store.set_node_blocked("node-alpha", false);

    store.set_faults(ObjectStoreFaults {
        min_latency_ms: 25,
        max_latency_ms: 25,
        ..ObjectStoreFaults::default()
    });
    let node_store = node.env().primary_store().clone();
    let p_clone = path.clone();
    let delayed = tokio::spawn(async move {
        node_store
            .put(&p_clone, Bytes::from_static(b"ok"), PutMode::Create)
            .await
    });
    tokio::task::yield_now().await;
    assert!(!delayed.is_finished());
    world.advance(Duration::from_millis(25));
    delayed
        .await
        .expect("join")
        .expect("shared world clock advances boot_sim_node store latency");

    // CrashNode must take store, log, and network offline until RestartNode (without clobbering blocks).
    let mut cluster = SimCluster::new(91, Redundancy::MultiZone);
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let _n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    cluster.apply_fault(&FaultEvent::BlockObjectStoreForNode {
        node_id: "n2".to_owned(),
        blocked: true,
    });
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: false,
    });

    let cpath = ObjectPath::parse("crash/test").expect("path");
    let n1 = cluster.node("n1").expect("n1");
    assert!(matches!(
        n1.store
            .put(&cpath, Bytes::from_static(b"dead"), PutMode::Create)
            .await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        n1.log.append(None, &[entry(1, 1, b"dead")]).await,
        Err(LogError::Io(_))
    ));
    assert!(matches!(
        n1.log.read(LogPosition(1), 10).await,
        Err(LogError::Io(_))
    ));

    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n1".to_owned(),
    });
    let n1 = cluster.node("n1").expect("n1");
    n1.store
        .put(&cpath, Bytes::from_static(b"alive"), PutMode::Create)
        .await
        .expect("store works after restart");
    n1.log
        .append(None, &[entry(1, 1, b"alive")])
        .await
        .expect("log works after restart");

    // Crash + restart of a blocked node preserves its explicit object-store block.
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n2".to_owned(),
        wipe_disk: false,
    });
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n2".to_owned(),
    });
    let n2 = cluster.node("n2").expect("n2");
    assert!(matches!(
        n2.store.head(&cpath).await,
        Err(StoreError::Unavailable(_))
    ));
}

#[tokio::test]
async fn crash_node_atomically_accounts_torn_tails_and_fences_write_gate_waiters() {
    let mut cluster = SimCluster::new(101, Redundancy::MultiZone);
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    cluster.apply_fault(&FaultEvent::SetLogFaults {
        node_id: "n1".to_owned(),
        faults: LogFaults {
            sync_delay_ms: 50,
            ..LogFaults::default()
        },
    });

    // In-flight append + queued save_meta & trim_before on write_gate.
    let log = Arc::clone(&cluster.node("n1").expect("n1").log);
    let l1 = Arc::clone(&log);
    let append_task =
        tokio::spawn(async move { l1.append(None, &[entry(1, 1, b"inflight")]).await });
    tokio::task::yield_now().await;

    let l2 = Arc::clone(&log);
    let meta_task = tokio::spawn(async move {
        l2.save_meta(&ReplicaMeta {
            promised_epoch: Epoch(9),
            ..ReplicaMeta::default()
        })
        .await
    });
    let l3 = Arc::clone(&log);
    let trim_task = tokio::spawn(async move { l3.trim_before(LogPosition(1)).await });
    tokio::task::yield_now().await;

    // Atomic CrashNode with wipe_disk must count torn tail AND reject queued pre-crash ops
    // even if RestartNode runs immediately before queued tasks poll.
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: true,
    });
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n1".to_owned(),
    });

    let err_append = append_task
        .await
        .expect("join append")
        .expect_err("in-flight append must fail on crash");
    assert!(
        matches!(&err_append, LogError::Io(msg) if msg.contains("torn tail")),
        "expected torn-tail crash error, got {err_append:?}"
    );
    assert!(matches!(
        meta_task.await.expect("join meta"),
        Err(LogError::Io(_))
    ));
    assert!(matches!(
        trim_task.await.expect("join trim"),
        Err(LogError::Io(_))
    ));
    assert_eq!(log.stats().wipes, 1);
    assert_eq!(log.stats().torn_tails_discarded, 1);
    assert_eq!(
        log.load_meta().await.expect("load_meta after restart"),
        None
    );

    // Suspended read and load_meta across a VM pause must also fail if crashed + restarted.
    log.set_faults(LogFaults::default());
    log.append(None, &[entry(1, 2, b"alive")])
        .await
        .expect("append after restart");
    cluster.apply_fault(&FaultEvent::VmPause {
        node_id: "n1".to_owned(),
        duration_ms: 200,
    });
    let l4 = Arc::clone(&log);
    let read_task = tokio::spawn(async move { l4.read(LogPosition(1), 10).await });
    let l5 = Arc::clone(&log);
    let load_task = tokio::spawn(async move { l5.load_meta().await });
    tokio::task::yield_now().await;

    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: false,
    });
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n1".to_owned(),
    });
    assert!(matches!(
        read_task.await.expect("join read"),
        Err(LogError::Io(_))
    ));
    assert!(matches!(
        load_task.await.expect("join load"),
        Err(LogError::Io(_))
    ));
}

#[tokio::test]
async fn sim_object_store_rejects_pre_crash_ops_across_crash_and_restart_aba() {
    let mut cluster = SimCluster::new(102, Redundancy::MultiZone);
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    cluster.apply_fault(&FaultEvent::SetObjectStoreFaults {
        faults: ObjectStoreFaults {
            min_latency_ms: 200,
            max_latency_ms: 200,
            ..ObjectStoreFaults::default()
        },
    });

    // Immediate CrashNode + RestartNode (ABA) before the 200ms delay completes must still
    // reject the dead pre-crash put without mutating the store.
    let n1_store = cluster.node("n1").expect("n1").store.clone();
    let path = ObjectPath::parse("coord/aba").expect("path");
    let p_clone = path.clone();
    let put_task = tokio::spawn(async move {
        n1_store
            .put(
                &p_clone,
                Bytes::from_static(b"stale-write"),
                PutMode::Create,
            )
            .await
    });
    tokio::task::yield_now().await;
    cluster.world_clock().advance(Duration::from_millis(30));

    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: false,
    });
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n1".to_owned(),
    });

    assert!(matches!(
        put_task.await.expect("join put"),
        Err(StoreError::Unavailable(_))
    ));
    assert!(
        cluster.store().inner().head(&path).await.is_err(),
        "dead pre-crash put must not mutate shared object store"
    );
}

#[tokio::test]
async fn sim_transport_fences_aba_restarts_stale_handlers_and_mid_duplicate_faults() {
    struct PartitionOnFirstCall {
        network: Arc<SimNetwork>,
        calls: AtomicU64,
    }
    impl PeerHandler for PartitionOnFirstCall {
        fn handle(
            &self,
            from_node: &str,
            _method: &str,
            _payload: Bytes,
        ) -> PeerResponseFuture<'_> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let net = Arc::clone(&self.network);
            let from = from_node.to_owned();
            Box::pin(async move {
                if n == 1 {
                    net.partition_link(from, "n2");
                    return Err(TransportError::Timeout);
                }
                Ok(Bytes::from_static(b"second-should-not-run"))
            })
        }
    }

    let mut cluster = SimCluster::new(103, Redundancy::MultiZone);
    let h_old = Arc::new(CountingEchoHandler::new());
    let h_new = Arc::new(CountingEchoHandler::new());
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let _n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, Some(h_old.clone()))
        .expect("n2");

    // Path A: callee VM-paused -> CrashNode + RestartNode + new handler must fail RPC
    // and never invoke either stale or new handler for the pre-crash RPC.
    cluster.apply_fault(&FaultEvent::VmPause {
        node_id: "n2".to_owned(),
        duration_ms: 500,
    });
    let t1 = cluster.node("n1").expect("n1").transport.clone();
    let rpc_aba =
        tokio::spawn(async move { t1.call("n2", "append", Bytes::from_static(b"aba")).await });
    tokio::task::yield_now().await;

    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n2".to_owned(),
        wipe_disk: false,
    });
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n2".to_owned(),
    });
    cluster.network().set_handler("n2", h_new.clone());

    assert!(matches!(
        rpc_aba.await.expect("join aba rpc"),
        Err(TransportError::Unreachable(_))
    ));
    assert_eq!(h_old.count(), 0, "stale pre-crash handler must not run");
    assert_eq!(
        h_new.count(),
        0,
        "pre-crash RPC must not run on new incarnation"
    );

    // Path B: handler replaced during VM pause (without crash) delivers to the fresh handler.
    let h_fresh = Arc::new(CountingEchoHandler::new());
    cluster.apply_fault(&FaultEvent::VmPause {
        node_id: "n2".to_owned(),
        duration_ms: 100,
    });
    let t1_b = cluster.node("n1").expect("n1").transport.clone();
    let rpc_swap =
        tokio::spawn(async move { t1_b.call("n2", "ping", Bytes::from_static(b"swap")).await });
    tokio::task::yield_now().await;
    cluster.network().set_handler("n2", h_fresh.clone());
    cluster.world_clock().advance(Duration::from_millis(100));
    rpc_swap
        .await
        .expect("join swap rpc")
        .expect("post-pause RPC succeeds");
    assert_eq!(h_new.count(), 0);
    assert_eq!(h_fresh.count(), 1);

    // Path C: duplicate RPC must re-verify reachability before invoking the primary call.
    let faulting = Arc::new(PartitionOnFirstCall {
        network: Arc::clone(cluster.network()),
        calls: AtomicU64::new(0),
    });
    cluster.network().set_handler("n2", faulting.clone());
    cluster.apply_fault(&FaultEvent::SetNetworkFaults {
        faults: NetworkFaults {
            duplicate_prob: 1.0,
            ..NetworkFaults::default()
        },
    });
    let t1_c = cluster.node("n1").expect("n1").transport.clone();
    assert!(matches!(
        t1_c.call("n2", "dup", Bytes::from_static(b"x")).await,
        Err(TransportError::Unreachable(_))
    ));
    assert_eq!(
        faulting.calls.load(Ordering::SeqCst),
        1,
        "primary call must not execute after link partitioned during duplicate"
    );
}

#[tokio::test]
async fn vm_pause_cleared_on_restart_and_heal_all_resets_pause_and_skew() {
    let mut cluster = SimCluster::new(104, Redundancy::MultiZone);
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");

    // Scenario A: HealAll immediately unpauses n1 and resets wall skew.
    cluster.apply_fault(&FaultEvent::VmPause {
        node_id: "n1".to_owned(),
        duration_ms: 5_000,
    });
    cluster.apply_fault(&FaultEvent::SetWallSkew {
        node_id: "n1".to_owned(),
        offset_us: -42_000,
    });
    let n1_store = cluster.node("n1").expect("n1").store.clone();
    let p_heal = ObjectPath::parse("heal/unpause").expect("path");
    let p_heal_clone = p_heal.clone();
    let stalled_put = tokio::spawn(async move {
        n1_store
            .put(
                &p_heal_clone,
                Bytes::from_static(b"healed"),
                PutMode::Create,
            )
            .await
    });
    tokio::task::yield_now().await;
    assert!(!stalled_put.is_finished());

    cluster.world_clock().advance(Duration::from_millis(100));
    cluster.apply_fault(&FaultEvent::HealAll);
    assert!(!cluster.node("n1").expect("n1").clock.is_paused());
    assert_eq!(cluster.node("n1").expect("n1").clock.wall_offset_us(), 0);
    stalled_put
        .await
        .expect("join healed put")
        .expect("HealAll must wake paused store op immediately");

    // Scenario B: CrashNode + RestartNode clears stale VM pause so restarted node is not frozen.
    cluster.apply_fault(&FaultEvent::VmPause {
        node_id: "n1".to_owned(),
        duration_ms: 5_000,
    });
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: false,
    });
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n1".to_owned(),
    });
    assert!(!cluster.node("n1").expect("n1").clock.is_paused());
    cluster
        .node("n1")
        .expect("n1")
        .log
        .append(None, &[entry(1, 1, b"post-restart")])
        .await
        .expect("restarted node must not inherit dead VM pause");
}

#[test]
fn protocol_oracle_rejects_conflicting_epoch_config_and_divergent_commit_prefixes() {
    let mut proto = ProtocolOracle::default();

    // Conflicting EpochConfig for same epoch must fail I4 and preserve original config (A6).
    let cfg3 = EpochConfig {
        epoch: Epoch(3),
        owner: "n3".to_owned(),
        replicas: BTreeSet::from(["n3".to_owned()]),
        degraded: true,
        archive_takeover_fence: Some(("n1".to_owned(), 7)),
    };
    proto.register_epoch(cfg3.clone()).expect("register 3");
    proto
        .register_epoch(cfg3)
        .expect("identical re-registration is idempotent");
    let err_i4 = proto
        .register_epoch(EpochConfig {
            epoch: Epoch(3),
            owner: "n2".to_owned(),
            replicas: BTreeSet::from(["n2".to_owned()]),
            degraded: false,
            archive_takeover_fence: None,
        })
        .expect_err("conflicting epoch config must fail I4");
    assert_eq!(err_i4.id, InvariantId::I4);
    assert_eq!(
        proto
            .observe_epoch_activated(Epoch(3))
            .expect_err("original A6 fence requirement must remain intact")
            .id,
        InvariantId::A6
    );

    // Divergent replica prefix at earlier position must fail A3 even when target slot matches.
    proto
        .register_epoch(EpochConfig {
            epoch: Epoch(2),
            owner: "n1".to_owned(),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            degraded: false,
            archive_takeover_fence: None,
        })
        .expect("register 2");
    proto.observe_epoch_activated(Epoch(2)).expect("activate 2");
    let p0 = LogPoint {
        position: LogPosition(0),
        epoch: Epoch(0),
    };
    let n1_p1 = LogPoint {
        position: LogPosition(1),
        epoch: Epoch(1),
    };
    let n2_p1 = LogPoint {
        position: LogPosition(1),
        epoch: Epoch(2),
    };
    let p2 = LogPoint {
        position: LogPosition(2),
        epoch: Epoch(2),
    };
    proto
        .observe_replica_append("n1", p0, n1_p1)
        .expect("n1 p1");
    proto
        .observe_replica_append("n1", n1_p1, p2)
        .expect("n1 p2");
    proto
        .observe_replica_append("n2", p0, n2_p1)
        .expect("n2 p1");
    proto
        .observe_replica_append("n2", n2_p1, p2)
        .expect("n2 p2");
    assert_eq!(
        proto
            .check_commit(Epoch(2), LogPosition(2))
            .expect_err("divergent prefix at pos 1 must fail A3")
            .id,
        InvariantId::A3
    );
    // Aligning n2's prefix makes the commit pass A3.
    proto
        .observe_replica_append("n2", p0, n1_p1)
        .expect("n2 realign p1");
    proto
        .observe_replica_append("n2", n1_p1, p2)
        .expect("n2 p2");
    proto
        .check_commit(Epoch(2), LogPosition(2))
        .expect("aligned prefix passes A3");
}

#[test]
fn history_oracle_rejects_conflicting_archived_payloads_at_same_position() {
    // Conflicting archived payloads at the same position must fail I2 even if later overwritten
    // with the expected bytes.
    let mut history = HistoryOracle::default();
    let good = Bytes::from_static(b"committed-B");
    let stale = Bytes::from_static(b"stale-A");
    history
        .record_commit(committed(5, 2, "n1", &good, None))
        .expect("commit 5");
    history.record_ack(LogPosition(5), good.clone());
    history.record_archived(LogPosition(5), stale);
    history.record_archived(LogPosition(5), good.clone());
    assert_eq!(
        history
            .verify_archive_completeness(LogPosition(5))
            .expect_err("conflicting archived payloads must fail I2")
            .id,
        InvariantId::I2
    );

    // Idempotent identical archive entries still pass I2.
    let mut clean = HistoryOracle::default();
    clean
        .record_commit(committed(1, 1, "n1", &good, None))
        .expect("commit 1");
    clean.record_archived(LogPosition(1), good.clone());
    clean.record_archived(LogPosition(1), good);
    clean
        .verify_archive_completeness(LogPosition(1))
        .expect("idempotent archive recording passes I2");
}

struct DropFlag(Arc<std::sync::atomic::AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct DelayedWriteHandler {
    clock: strata_sim::SimClock,
    log: Arc<SimLogDevice>,
    store: strata_sim::NodeObjectStore,
    entered: Arc<tokio::sync::Notify>,
    dropped: Arc<std::sync::atomic::AtomicBool>,
    wrote: Arc<std::sync::atomic::AtomicBool>,
}

impl PeerHandler for DelayedWriteHandler {
    fn handle(&self, _from_node: &str, _method: &str, _payload: Bytes) -> PeerResponseFuture<'_> {
        use strata_substrate::Clock;

        let clock = self.clock.clone();
        let log = Arc::clone(&self.log);
        let store = self.store.clone();
        let entered = Arc::clone(&self.entered);
        let dropped = Arc::clone(&self.dropped);
        let wrote = Arc::clone(&self.wrote);
        Box::pin(async move {
            let _guard = DropFlag(dropped);
            entered.notify_one();
            clock.sleep(Duration::from_millis(50)).await;
            log.append(None, &[entry(1, 1, b"zombie-log")])
                .await
                .map_err(|e| TransportError::Protocol(e.to_string()))?;
            let path = ObjectPath::parse("zombie/write").expect("path");
            store
                .put(&path, Bytes::from_static(b"zombie-store"), PutMode::Create)
                .await
                .map_err(|e| TransportError::Protocol(e.to_string()))?;
            wrote.store(true, Ordering::SeqCst);
            Ok(Bytes::from_static(b"ok"))
        })
    }
}

struct BlockedNotifyHandler {
    gate: Arc<tokio::sync::Notify>,
    entered: Arc<tokio::sync::Notify>,
    calls: AtomicU64,
    dropped: Arc<std::sync::atomic::AtomicBool>,
}

impl PeerHandler for BlockedNotifyHandler {
    fn handle(&self, _from_node: &str, _method: &str, _payload: Bytes) -> PeerResponseFuture<'_> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let gate = Arc::clone(&self.gate);
        let entered = Arc::clone(&self.entered);
        let dropped = Arc::clone(&self.dropped);
        Box::pin(async move {
            let _guard = DropFlag(dropped);
            entered.notify_one();
            gate.notified().await;
            Ok(Bytes::from_static(b"unblocked"))
        })
    }
}

struct DelayedEchoHandler {
    clock: strata_sim::SimClock,
    entered: Arc<tokio::sync::Notify>,
}

impl PeerHandler for DelayedEchoHandler {
    fn handle(&self, _from_node: &str, _method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        use strata_substrate::Clock;

        let clock = self.clock.clone();
        let entered = Arc::clone(&self.entered);
        Box::pin(async move {
            entered.notify_one();
            clock.sleep(Duration::from_millis(50)).await;
            Ok(payload)
        })
    }
}

#[tokio::test]
async fn sim_transport_drops_inflight_handler_on_crash_preventing_zombie_writes_after_restart() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    let mut cluster = SimCluster::new(105, Redundancy::MultiZone);
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let _n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    // CrashNode + RestartNode while handler is sleeping must immediately drop the
    // pre-crash handler future so it cannot perform zombie log/store writes after restart.
    let n2_handle = cluster.node("n2").expect("n2");
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let wrote = Arc::new(AtomicBool::new(false));
    let delayed_writer = Arc::new(DelayedWriteHandler {
        clock: n2_handle.clock.clone(),
        log: Arc::clone(&n2_handle.log),
        store: n2_handle.store.clone(),
        entered: Arc::clone(&entered),
        dropped: Arc::clone(&dropped),
        wrote: Arc::clone(&wrote),
    });
    cluster.network().set_handler("n2", delayed_writer);

    let t1 = cluster.node("n1").expect("n1").transport.clone();
    let entered_wait = entered.notified();
    tokio::pin!(entered_wait);
    entered_wait.as_mut().enable();
    let rpc =
        tokio::spawn(async move { t1.call("n2", "replicate", Bytes::from_static(b"v1")).await });
    entered_wait.await;

    cluster.world_clock().advance(Duration::from_millis(10));
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n2".to_owned(),
        wipe_disk: false,
    });
    cluster.world_clock().advance(Duration::from_millis(10));
    cluster.apply_fault(&FaultEvent::RestartNode {
        node_id: "n2".to_owned(),
    });

    assert!(matches!(
        rpc.await.expect("join rpc"),
        Err(TransportError::Unreachable(_))
    ));
    assert!(
        dropped.load(Ordering::SeqCst),
        "pre-crash handler future must be dropped on CrashNode"
    );

    // Advance well past the handler's 50ms sleep and confirm zero zombie writes occurred.
    cluster.world_clock().advance(Duration::from_millis(100));
    tokio::task::yield_now().await;
    assert!(!wrote.load(Ordering::SeqCst));
    assert_eq!(
        cluster
            .node("n2")
            .expect("n2")
            .log
            .read(LogPosition(1), 10)
            .await
            .expect("read n2 log"),
        Vec::<LogEntry>::new()
    );
    let zombie_path = ObjectPath::parse("zombie/write").expect("path");
    assert!(cluster.store().inner().head(&zombie_path).await.is_err());
}

#[tokio::test]
async fn sim_transport_cancels_blocked_dup_and_caller_handlers_without_affecting_unrelated_rpcs() {
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    let mut cluster = SimCluster::new(106, Redundancy::MultiZone);
    let _n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let _n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let _n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");

    // 1. Duplicate delivery blocked on an unfired Notify must cancel immediately on CrashNode
    // without hanging or invoking the primary call.
    let dup_entered = Arc::new(Notify::new());
    let dup_dropped = Arc::new(AtomicBool::new(false));
    let blocked = Arc::new(BlockedNotifyHandler {
        gate: Arc::new(Notify::new()),
        entered: Arc::clone(&dup_entered),
        calls: AtomicU64::new(0),
        dropped: Arc::clone(&dup_dropped),
    });
    cluster.network().set_handler("n2", blocked.clone());
    cluster.apply_fault(&FaultEvent::SetNetworkFaults {
        faults: NetworkFaults {
            duplicate_prob: 1.0,
            ..NetworkFaults::default()
        },
    });
    let t1_dup = cluster.node("n1").expect("n1").transport.clone();
    let dup_wait = dup_entered.notified();
    tokio::pin!(dup_wait);
    dup_wait.as_mut().enable();
    let dup_rpc =
        tokio::spawn(async move { t1_dup.call("n2", "dup", Bytes::from_static(b"x")).await });
    dup_wait.await;
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n2".to_owned(),
        wipe_disk: false,
    });
    assert!(matches!(
        dup_rpc.await.expect("join dup rpc"),
        Err(TransportError::Unreachable(_))
    ));
    assert!(dup_dropped.load(Ordering::SeqCst));
    assert_eq!(
        blocked.calls.load(Ordering::SeqCst),
        1,
        "primary call must not execute after CrashNode cancels duplicate handler"
    );

    // 2. Caller CrashNode also cancels an in-flight blocked handler without hanging.
    cluster.apply_fault(&FaultEvent::HealAll);
    let caller_entered = Arc::new(Notify::new());
    let caller_dropped = Arc::new(AtomicBool::new(false));
    let blocked2 = Arc::new(BlockedNotifyHandler {
        gate: Arc::new(Notify::new()),
        entered: Arc::clone(&caller_entered),
        calls: AtomicU64::new(0),
        dropped: Arc::clone(&caller_dropped),
    });
    cluster.network().set_handler("n2", blocked2);
    let t1_caller = cluster.node("n1").expect("n1").transport.clone();
    let caller_wait = caller_entered.notified();
    tokio::pin!(caller_wait);
    caller_wait.as_mut().enable();
    let caller_rpc = tokio::spawn(async move { t1_caller.call("n2", "ping", Bytes::new()).await });
    caller_wait.await;
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: false,
    });
    assert!(matches!(
        caller_rpc.await.expect("join caller rpc"),
        Err(TransportError::Unreachable(_))
    ));
    assert!(caller_dropped.load(Ordering::SeqCst));

    // 3. Unrelated third-node crash (n3) must NOT cancel an in-flight n1 -> n2 handler.
    cluster.apply_fault(&FaultEvent::HealAll);
    let echo_entered = Arc::new(Notify::new());
    let echo = Arc::new(DelayedEchoHandler {
        clock: cluster.node("n2").expect("n2").clock.clone(),
        entered: Arc::clone(&echo_entered),
    });
    cluster.network().set_handler("n2", echo);
    let t1_ok = cluster.node("n1").expect("n1").transport.clone();
    let echo_wait = echo_entered.notified();
    tokio::pin!(echo_wait);
    echo_wait.as_mut().enable();
    let ok_rpc =
        tokio::spawn(async move { t1_ok.call("n2", "echo", Bytes::from_static(b"alive")).await });
    echo_wait.await;
    cluster.world_clock().advance(Duration::from_millis(10));
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n3".to_owned(),
        wipe_disk: false,
    });
    cluster.world_clock().advance(Duration::from_millis(40));
    assert_eq!(
        ok_rpc
            .await
            .expect("join ok rpc")
            .expect("unrelated crash must not abort n1->n2 RPC"),
        Bytes::from_static(b"alive")
    );
}
