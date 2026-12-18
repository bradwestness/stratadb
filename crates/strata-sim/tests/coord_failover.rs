//! Deterministic simulation tests for `strata-node::coord` (liveness records, head records
//! with epochs, preference-staggered fenced takeover, storm guard, ambiguous CAS recovery,
//! and archive takeover fencing) verified against `strata-sim` fault profiles & oracles.

use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use strata_node::coord::{
    ArchiveFenceRef, CoordError, DEFAULT_BASE_STAGGER, DEFAULT_LIVENESS_EXPIRY, HeadCasOutcome,
    LivenessRenewer, LivenessTracker, MAX_OWNER_HISTORY, PartitionHead, StormGuard,
    StormGuardConfig, TakeoverOutcome, archive_fence_path, attempt_takeover, cas_update_head,
    create_head, fence_local_promised_epoch, liveness_path, load_head, stagger_delay_for,
};
use strata_sim::{
    EpochConfig, FaultEvent, LogFaults, ObjectStoreFaults, ProtocolOracle, SimCluster,
};
use strata_substrate::{
    Clock, DurabilityClass, Env, Epoch, LogDevice, ObjectStore, PutMode, Redundancy, ReplicaMeta,
};

#[tokio::test]
async fn liveness_renewal_discovery_and_monotonic_expiry_are_immune_to_wall_clock_skew() {
    let mut cluster = SimCluster::new(101, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    let mut r1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("r1");
    let mut r2 = LivenessRenewer::new("n2", "az-b", "10.0.0.2:7000", 1).expect("r2");

    let tok1 = r1.renew(n1.env()).await.expect("r1 create");
    let tok2 = r2.renew(n2.env()).await.expect("r2 create");
    assert_eq!(r1.heartbeat_seq(), 1);
    assert_eq!(r2.heartbeat_seq(), 1);

    // Second renewal mutates bytes and produces a distinct VersionToken (OS3).
    let tok1_b = r1.renew(n1.env()).await.expect("r1 update");
    assert_ne!(tok1, tok1_b);
    assert_eq!(r1.heartbeat_seq(), 2);

    // Observer polls all peers at t = 0.
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let live = tracker
        .poll_all(n2.env().primary_store(), n2.env().clock())
        .await
        .expect("poll_all");
    assert_eq!(live.len(), 2);
    assert_eq!(live["n1"].advertise_addr, "10.0.0.1:7000");

    // Inject huge +/- 30s wall-clock jumps; monotonic expiry must NOT false-trigger.
    cluster.apply_fault(&FaultEvent::SetWallSkew {
        node_id: "n1".to_owned(),
        offset_us: -30_000_000,
    });
    cluster.apply_fault(&FaultEvent::SetWallSkew {
        node_id: "n2".to_owned(),
        offset_us: 30_000_000,
    });
    cluster.world_clock().advance(Duration::from_secs(10));
    assert!(
        tracker
            .poll_node(n2.env().primary_store(), "n1", n2.env().clock())
            .await
            .expect("poll n1")
    );

    // Advance past 15s with no renewal from n1 -> n1 expires cleanly.
    cluster.world_clock().advance(Duration::from_secs(6));
    assert!(
        !tracker
            .poll_node(n2.env().primary_store(), "n1", n2.env().clock())
            .await
            .expect("poll n1 expired")
    );
    assert!(tracker.is_expired("n1", n2.env().clock().now()));
    let _ = tok2;
}

#[tokio::test]
async fn head_record_lifecycle_and_bounded_owner_history() {
    let cluster = SimCluster::new(202, Redundancy::MultiZone);
    let store = cluster.store();

    // Epoch 1: RF 2 (n1, n2), unactivated -> activate.
    let mut head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        11,
    )
    .expect("initial");
    assert!(!head.degraded);
    assert!(!head.activated);
    let mut tok = create_head(store.as_ref(), &head).await.expect("create");

    head = head.next_activate(12).expect("activate");
    tok = match cas_update_head(store.as_ref(), &tok, &head)
        .await
        .expect("cas activate")
    {
        HeadCasOutcome::Committed { token, .. } => token,
        HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    };
    assert!(head.activated);

    // Shrink to degraded RF 1 at Epoch 2, add learner n3, promote regrow to RF 2 at Epoch 3.
    head = head.next_shrink_degraded("n1", 13).expect("shrink");
    assert_eq!(head.epoch, Epoch(2));
    assert!(head.degraded);
    assert!(!head.activated);
    tok = match cas_update_head(store.as_ref(), &tok, &head)
        .await
        .expect("cas shrink")
    {
        HeadCasOutcome::Committed { token, .. } => token,
        HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    };

    head = head.next_add_learner("n3", 14).expect("add learner");
    assert_eq!(head.epoch, Epoch(2));
    assert!(head.learners.contains("n3"));
    tok = match cas_update_head(store.as_ref(), &tok, &head)
        .await
        .expect("cas learner")
    {
        HeadCasOutcome::Committed { token, .. } => token,
        HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    };

    head = head.next_promote_regrow("n3", 15).expect("promote");
    assert_eq!(head.epoch, Epoch(3));
    assert!(!head.degraded);
    assert!(head.learners.is_empty());
    assert_eq!(
        head.replicas,
        BTreeSet::from(["n1".to_owned(), "n3".to_owned()])
    );
    tok = match cas_update_head(store.as_ref(), &tok, &head)
        .await
        .expect("cas promote")
    {
        HeadCasOutcome::Committed { token, .. } => token,
        HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
    };

    // 80 sequential takeovers keep owner_history bounded to MAX_OWNER_HISTORY (64).
    for i in 0..80_u64 {
        let next_owner = if i % 2 == 0 { "n2" } else { "n3" };
        let fence = head.degraded.then(|| ArchiveFenceRef {
            survivor_node: head.owner.clone(),
            next_seq: i + 1,
        });
        let next = head
            .next_takeover(next_owner, 100 + i, fence)
            .expect("takeover");
        (head, tok) = match cas_update_head(store.as_ref(), &tok, &next)
            .await
            .expect("cas takeover")
        {
            HeadCasOutcome::Committed { head, token } => (head, token),
            HeadCasOutcome::Conflict { .. } => panic!("unexpected conflict"),
        };
        assert!(head.owner_history.len() <= MAX_OWNER_HISTORY);
    }
    let (loaded, _) = load_head(store.as_ref(), "p0").await.expect("load head");
    assert_eq!(loaded.epoch, Epoch(83));
    assert_eq!(loaded.owner_history.len(), MAX_OWNER_HISTORY);
    assert_eq!(
        loaded.owner_history.get(&83).map(|e| e.node_id.as_str()),
        Some("n3")
    );
}

async fn drive_clock_until<F: std::future::Future>(
    world: std::sync::Arc<strata_sim::SimWorldClock>,
    step: Duration,
    fut: F,
) -> F::Output {
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_driver = std::sync::Arc::clone(&done);
    let driver = tokio::spawn(async move {
        while !done_driver.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world.advance(step);
        }
    });
    let out = fut.await;
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    driver.await.expect("clock driver");
    out
}

async fn setup_three_node_cluster(
    seed: u64,
    renew_all: bool,
) -> (
    SimCluster,
    strata_node::StrataNode<strata_sim::SimEnv>,
    strata_node::StrataNode<strata_sim::SimEnv>,
    strata_node::StrataNode<strata_sim::SimEnv>,
    PartitionHead,
) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");
    if renew_all {
        for (node, id, zone, ip) in [
            (&n1, "n1", "az-a", "10.0.0.1:7000"),
            (&n2, "n2", "az-b", "10.0.0.2:7000"),
            (&n3, "n3", "az-c", "10.0.0.3:7000"),
        ] {
            LivenessRenewer::new(id, zone, ip, 1)
                .expect("renewer")
                .renew(node.env())
                .await
                .expect("renew");
        }
    }
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    (cluster, n1, n2, n3, head)
}

#[tokio::test]
async fn preference_staggered_takeover_elects_secondary_replica_and_fences_epoch() {
    let (mut cluster, _n1, n2, n3, head) = setup_three_node_cluster(303, true).await;

    let mut t2 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut t3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let live2 = t2
        .poll_all(n2.env().primary_store(), n2.env().clock())
        .await
        .expect("t2 poll");
    let _ = t3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("t3 poll");

    assert_eq!(
        stagger_delay_for("n2", &head, Some("az-a"), &live2, DEFAULT_BASE_STAGGER),
        Duration::ZERO
    );
    assert_eq!(
        stagger_delay_for("n3", &head, Some("az-a"), &live2, DEFAULT_BASE_STAGGER),
        Duration::from_millis(1000)
    );

    let mut g2 = StormGuard::default();
    let mut g3 = StormGuard::default();
    assert!(matches!(
        attempt_takeover(n2.env(), "n2", "p0", &mut t2, &mut g2, DEFAULT_BASE_STAGGER, None).await,
        Err(CoordError::OwnerStillLive { ref owner }) if owner == "n1"
    ));

    crash_n1_and_keep_peers_live(&mut cluster, &n2, &n3).await;

    let (out2, out3) = drive_clock_until(
        cluster.world_clock().clone(),
        Duration::from_millis(25),
        async {
            tokio::join!(
                attempt_takeover(
                    n2.env(),
                    "n2",
                    "p0",
                    &mut t2,
                    &mut g2,
                    DEFAULT_BASE_STAGGER,
                    None
                ),
                attempt_takeover(
                    n3.env(),
                    "n3",
                    "p0",
                    &mut t3,
                    &mut g3,
                    DEFAULT_BASE_STAGGER,
                    None
                ),
            )
        },
    )
    .await;

    let won_head = match out2.expect("n2 takeover") {
        TakeoverOutcome::Won { head, .. } => head,
        other => panic!("expected n2 to win preference-staggered takeover, got {other:?}"),
    };
    assert_eq!(won_head.epoch, Epoch(2));
    assert_eq!(won_head.owner, "n2");
    assert!(won_head.degraded && !won_head.activated);
    assert!(matches!(
        out3.expect("n3 takeover"),
        TakeoverOutcome::AlreadyTakenOver { current, .. }
            | TakeoverOutcome::LostRace { current, .. }
            if current.epoch == Epoch(2) && current.owner == "n2"
    ));

    let meta = n2
        .env()
        .log_device()
        .expect("log")
        .load_meta()
        .await
        .expect("meta");
    assert_eq!(
        meta,
        Some(ReplicaMeta {
            promised_epoch: Epoch(2),
            ..ReplicaMeta::default()
        })
    );

    let mut oracle = ProtocolOracle::default();
    oracle.observe_promise("n2", Epoch(2)).expect("A1 ok");
    oracle
        .register_epoch(EpochConfig {
            epoch: won_head.epoch,
            owner: won_head.owner,
            replicas: won_head.replicas,
            degraded: won_head.degraded,
            archive_takeover_fence: None,
        })
        .expect("I4 single epoch owner");
}

async fn crash_n1_and_keep_peers_live(
    cluster: &mut SimCluster,
    n2: &strata_node::StrataNode<strata_sim::SimEnv>,
    n3: &strata_node::StrataNode<strata_sim::SimEnv>,
) {
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: false,
    });
    let mut r2 = LivenessRenewer::new("n2", "az-b", "10.0.0.2:7000", 1).expect("r2");
    let mut r3 = LivenessRenewer::new("n3", "az-c", "10.0.0.3:7000", 1).expect("r3");
    for _ in 0..2 {
        cluster.world_clock().advance(Duration::from_secs(8));
        r2.renew(n2.env()).await.expect("r2 renew");
        r3.renew(n3.env()).await.expect("r3 renew");
    }
    cluster.apply_fault(&FaultEvent::SetObjectStoreFaults {
        faults: ObjectStoreFaults {
            min_latency_ms: 5,
            max_latency_ms: 5,
            ..ObjectStoreFaults::default()
        },
    });
}

#[tokio::test]
async fn simultaneous_zero_stagger_takeover_race_produces_single_winner() {
    let (mut cluster, _n1, n2, n3, _head) = setup_three_node_cluster(309, false).await;
    cluster.apply_fault(&FaultEvent::SetObjectStoreFaults {
        faults: ObjectStoreFaults {
            min_latency_ms: 5,
            max_latency_ms: 5,
            ..ObjectStoreFaults::default()
        },
    });

    let mut t2 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut t3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut g2 = StormGuard::default();
    let mut g3 = StormGuard::default();

    let (r2, r3) = drive_clock_until(
        cluster.world_clock().clone(),
        Duration::from_millis(5),
        async {
            tokio::join!(
                attempt_takeover(n2.env(), "n2", "p0", &mut t2, &mut g2, Duration::ZERO, None),
                attempt_takeover(n3.env(), "n3", "p0", &mut t3, &mut g3, Duration::ZERO, None),
            )
        },
    )
    .await;
    let outs = [r2.expect("r2"), r3.expect("r3")];
    let winners: Vec<&PartitionHead> = outs
        .iter()
        .filter_map(|o| match o {
            TakeoverOutcome::Won { head, .. } => Some(head),
            _ => None,
        })
        .collect();
    let losers: Vec<&PartitionHead> = outs
        .iter()
        .filter_map(|o| match o {
            TakeoverOutcome::LostRace { current, .. } => Some(current),
            _ => None,
        })
        .collect();
    assert_eq!(
        winners.len(),
        1,
        "exactly one candidate must win epoch 2 (I4)"
    );
    assert_eq!(losers.len(), 1, "loser must observe LostRace");
    assert_eq!(winners[0].epoch, Epoch(2));
    assert_eq!(losers[0].epoch, Epoch(2));
    assert_eq!(losers[0].owner, winners[0].owner);
}

#[tokio::test]
async fn resolves_indeterminate_cas_writes_cleanly_without_bumping_epoch() {
    let mut cluster = SimCluster::new(404, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        7,
    )
    .expect("initial");
    create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");

    // n1 never renewed liveness -> immediately missing/expired.
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::default();

    // Inject 100% Indeterminate on PUTs: write lands in object store yet returns Indeterminate!
    cluster.apply_fault(&FaultEvent::SetObjectStoreFaults {
        faults: ObjectStoreFaults {
            indeterminate_prob: 1.0,
            ..ObjectStoreFaults::default()
        },
    });

    // Takeover must self-resolve via write_nonce and return Won at Epoch 2!
    let outcome = attempt_takeover(
        n2.env(),
        "n2",
        "p0",
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        None,
    )
    .await
    .expect("indeterminate takeover self-resolves");
    match outcome {
        TakeoverOutcome::Won { head, .. } => {
            assert_eq!(head.epoch, Epoch(2));
            assert_eq!(head.owner, "n2");
        }
        other => panic!("expected Won after Indeterminate resolution, got {other:?}"),
    }

    // LivenessRenewer must also self-resolve Indeterminate writes via (incarnation, heartbeat_seq).
    let mut renewer = LivenessRenewer::new("n2", "az-b", "10.0.0.2:7000", 9).expect("renewer");
    renewer
        .renew(n2.env())
        .await
        .expect("indeterminate liveness renewal self-resolves");
    assert_eq!(renewer.heartbeat_seq(), 1);
}

#[tokio::test]
async fn storm_guard_halts_takeovers_during_osdown_and_recovers_after_cooldown() {
    let mut cluster = SimCluster::new(505, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");

    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 2,
        cooldown: Duration::from_secs(10),
        max_takeovers_per_window: 2,
        window: Duration::from_secs(60),
    });

    // Simulate object-store outage (`osdown` profile).
    cluster.apply_fault(&FaultEvent::SetObjectStoreFaults {
        faults: ObjectStoreFaults {
            outage: true,
            ..ObjectStoreFaults::default()
        },
    });

    for _ in 0..2 {
        assert!(matches!(
            attempt_takeover(
                n2.env(),
                "n2",
                "p0",
                &mut tracker,
                &mut guard,
                Duration::ZERO,
                None,
            )
            .await,
            Err(CoordError::Store(_))
        ));
    }
    assert!(guard.is_open(n2.env().clock().now()));

    // Heal store immediately: storm guard MUST still block until cooldown elapses.
    cluster.apply_fault(&FaultEvent::HealAll);
    assert!(matches!(
        attempt_takeover(
            n2.env(),
            "n2",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            None,
        )
        .await,
        Err(CoordError::StormGuardOpen { .. })
    ));

    // Advance virtual clock past cooldown -> takeover succeeds (L1).
    cluster.world_clock().advance(Duration::from_secs(11));
    let out = attempt_takeover(
        n2.env(),
        "n2",
        "p0",
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        None,
    )
    .await
    .expect("takeover succeeds after cooldown");
    assert!(matches!(out, TakeoverOutcome::Won { head, .. } if head.epoch == Epoch(2)));
}

#[tokio::test]
async fn archive_takeover_places_create_only_fence_before_head_cas() {
    let mut cluster = SimCluster::new(606, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");

    // Degraded RF-1 partition owned by n1.
    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("initial degraded");
    assert!(head.degraded);
    create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");

    // Survivor n1 dies with disk wipe.
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: true,
    });

    let fence = ArchiveFenceRef {
        survivor_node: "n1".to_owned(),
        next_seq: 42,
    };
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::default();
    let out = attempt_takeover(
        n3.env(),
        "n3",
        "p0",
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        Some(fence.clone()),
    )
    .await
    .expect("archive takeover succeeds");

    let won_head = match out {
        TakeoverOutcome::Won { head, .. } => head,
        other => panic!("expected Won, got {other:?}"),
    };
    assert_eq!(won_head.epoch, Epoch(2));
    assert_eq!(won_head.owner, "n3");
    assert_eq!(won_head.archive_fence, Some(fence.clone()));

    // Verify the create-only fence object exists in object storage (A6).
    let fpath = archive_fence_path("p0", "n1", Epoch(2), 42).expect("fence path");
    cluster
        .store()
        .head(&fpath)
        .await
        .expect("fence object must exist in object storage");

    // Verify with ProtocolOracle (A6).
    let mut oracle = ProtocolOracle::default();
    oracle
        .register_epoch(EpochConfig {
            epoch: won_head.epoch,
            owner: won_head.owner,
            replicas: won_head.replicas,
            degraded: won_head.degraded,
            archive_takeover_fence: Some((fence.survivor_node, fence.next_seq)),
        })
        .expect("register");
    oracle.observe_archive_fence("n1", 42);
    oracle
        .observe_epoch_activated(Epoch(2))
        .expect("A6 fence verified");
}

#[tokio::test]
async fn degraded_takeover_rejects_missing_or_wrong_survivor_archive_fence() {
    let mut cluster = SimCluster::new(701, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");

    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("initial degraded");
    create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");

    // 1. Missing archive fence on degraded RF-1 takeover MUST fail without mutating promised_epoch.
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::default();
    assert!(matches!(
        attempt_takeover(
            n3.env(),
            "n3",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            None
        )
        .await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert_eq!(
        n3.env()
            .log_device()
            .expect("log")
            .load_meta()
            .await
            .expect("meta"),
        None
    );

    // 2. Wrong survivor_node in archive fence MUST fail without placing wrong fence or mutating meta.
    let wrong_fence = ArchiveFenceRef {
        survivor_node: "n0".to_owned(),
        next_seq: 9,
    };
    assert!(matches!(
        attempt_takeover(
            n3.env(),
            "n3",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            Some(wrong_fence),
        )
        .await,
        Err(CoordError::InvalidTransition(_))
    ));
    let wrong_path = archive_fence_path("p0", "n0", Epoch(2), 9).expect("wrong path");
    assert!(cluster.store().head(&wrong_path).await.is_err());
    assert_eq!(
        n3.env()
            .log_device()
            .expect("log")
            .load_meta()
            .await
            .expect("meta"),
        None
    );

    // PartitionHead::next_takeover directly enforces A6 as well.
    assert!(matches!(
        head.next_takeover("n3", 2, None),
        Err(CoordError::InvalidTransition(_))
    ));
    assert!(matches!(
        head.next_takeover(
            "n3",
            2,
            Some(ArchiveFenceRef {
                survivor_node: "n0".to_owned(),
                next_seq: 1,
            })
        ),
        Err(CoordError::InvalidTransition(_))
    ));
}

#[tokio::test]
async fn concurrent_fence_local_promised_epoch_is_monotonic_and_blocks_lower_takeover() {
    let mut cluster = SimCluster::new(702, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    // Seed Epoch(2) and inject sync delay so concurrent fence calls overlap across load_meta/save_meta.
    fence_local_promised_epoch(n2.env(), Epoch(2))
        .await
        .expect("seed epoch 2");
    cluster.apply_fault(&FaultEvent::SetLogFaults {
        node_id: "n2".to_owned(),
        faults: LogFaults {
            sync_delay_ms: 20,
            ..LogFaults::default()
        },
    });

    // Spawn Epoch(5) first, then Epoch(3); SimLogDevice serializes save_meta monotonically.
    let (res_hi, res_lo) = drive_clock_until(
        cluster.world_clock().clone(),
        Duration::from_millis(5),
        async {
            tokio::join!(
                fence_local_promised_epoch(n2.env(), Epoch(5)),
                fence_local_promised_epoch(n2.env(), Epoch(3)),
            )
        },
    )
    .await;
    res_hi.expect("higher epoch 5 succeeds");
    assert!(
        matches!(res_lo, Err(CoordError::InvalidTransition(_))),
        "stale lower epoch 3 must be rejected instead of claiming below promised_epoch: {res_lo:?}"
    );

    let meta = n2
        .env()
        .log_device()
        .expect("log")
        .load_meta()
        .await
        .expect("meta");
    assert_eq!(
        meta,
        Some(ReplicaMeta {
            promised_epoch: Epoch(5),
            ..ReplicaMeta::default()
        })
    );

    // Calling attempt_takeover for an Epoch(1) head (next_epoch = 2 < promised_epoch = 5) MUST fail.
    cluster.apply_fault(&FaultEvent::HealAll);
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::default();
    assert!(matches!(
        attempt_takeover(
            n2.env(),
            "n2",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            None
        )
        .await,
        Err(CoordError::InvalidTransition(_))
    ));
    let (loaded, _) = load_head(n1.env().primary_store(), "p0")
        .await
        .expect("load head");
    assert_eq!(loaded.epoch, Epoch(1), "head must remain untouched");
}

#[tokio::test]
async fn cross_zone_stagger_preference_elects_other_zone_peer_after_owner_expires() {
    let mut cluster = SimCluster::new(703, Redundancy::MultiZone);
    // Owner n1 is in az-a; n0 is also in az-a (lexicographically smaller than n3!); n3 is in az-c.
    let n0 = cluster
        .add_node("n0", "az-a", DurabilityClass::Node, None)
        .expect("n0");
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");
    let n3 = cluster
        .add_node("n3", "az-c", DurabilityClass::Node, None)
        .expect("n3");

    let mut r0 = LivenessRenewer::new("n0", "az-a", "10.0.0.0:7000", 1).expect("r0");
    let mut r1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("r1");
    let mut r3 = LivenessRenewer::new("n3", "az-c", "10.0.0.3:7000", 1).expect("r3");
    r0.renew(n0.env()).await.expect("r0");
    r1.renew(n1.env()).await.expect("r1");
    r3.renew(n3.env()).await.expect("r3");

    // Partition RF-2 owned by n1 with replica n2 (both n1 and n2 go down; n0 and n3 are non-replica peers).
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    create_head(n1.env().primary_store(), &head)
        .await
        .expect("create");
    let _ = n2;

    let mut t0 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut t3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let _ = t0
        .poll_all(n0.env().primary_store(), n0.env().clock())
        .await
        .expect("t0 poll");
    let _ = t3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("t3 poll");

    // Crash n1, keep n0 and n3 live past n1's expiry window.
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: false,
    });
    for _ in 0..2 {
        cluster.world_clock().advance(Duration::from_secs(8));
        r0.renew(n0.env()).await.expect("r0 renew");
        r3.renew(n3.env()).await.expect("r3 renew");
    }
    let _ = t0
        .poll_all(n0.env().primary_store(), n0.env().clock())
        .await
        .expect("t0 refresh");
    let _ = t3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("t3 refresh");

    let mut g0 = StormGuard::default();
    let mut g3 = StormGuard::default();
    let (out0, out3) = drive_clock_until(
        cluster.world_clock().clone(),
        Duration::from_millis(25),
        async {
            tokio::join!(
                attempt_takeover(
                    n0.env(),
                    "n0",
                    "p0",
                    &mut t0,
                    &mut g0,
                    DEFAULT_BASE_STAGGER,
                    None
                ),
                attempt_takeover(
                    n3.env(),
                    "n3",
                    "p0",
                    &mut t3,
                    &mut g3,
                    DEFAULT_BASE_STAGGER,
                    None
                ),
            )
        },
    )
    .await;

    // Cross-zone peer n3 (az-c, Tier 3 = 1000ms) MUST beat same-zone peer n0 (az-a, Tier 4 = 1500ms).
    let won = match out3.expect("n3 takeover") {
        TakeoverOutcome::Won { head, .. } => head,
        other => panic!("expected cross-zone peer n3 to win Tier-3 takeover, got {other:?}"),
    };
    assert_eq!(won.owner, "n3");
    assert!(matches!(
        out0.expect("n0 takeover"),
        TakeoverOutcome::AlreadyTakenOver { current, .. }
            | TakeoverOutcome::LostRace { current, .. }
            if current.owner == "n3"
    ));
}

#[tokio::test]
async fn liveness_poll_after_long_vm_pause_does_not_backdate_fresh_heartbeat() {
    let mut cluster = SimCluster::new(704, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    let mut r1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("r1");
    r1.renew(n1.env()).await.expect("r1 initial");

    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    assert!(
        tracker
            .poll_node(n2.env().primary_store(), "n1", n2.env().clock())
            .await
            .expect("initial poll")
    );

    // Pause observer n2 for 18s (> 15s expiry window) while healthy owner n1 renews at t=17s.
    cluster.apply_fault(&FaultEvent::VmPause {
        node_id: "n2".to_owned(),
        duration_ms: 18_000,
    });

    let n2_store = n2.env().primary_store().clone();
    let n2_clock = n2.env().clock().clone();
    let poll_fut = async move {
        let live = tracker
            .poll_node(&n2_store, "n1", &n2_clock)
            .await
            .expect("poll across pause");
        (live, tracker)
    };
    let renew_and_advance = async {
        // Advance to 17s so n1 renews while n2 is paused, then advance past 18s so n2 unpauses.
        for sec in 1..=19_u64 {
            tokio::task::yield_now().await;
            cluster.world_clock().advance(Duration::from_secs(1));
            if sec == 17 {
                r1.renew(n1.env()).await.expect("r1 renew while n2 paused");
            }
        }
    };
    let ((is_live, mut tracker), ()) = tokio::join!(poll_fut, renew_and_advance);
    assert!(is_live, "fresh heartbeat read after pause must be live");

    // Immediate subsequent poll at t=19s (unchanged token fast path) must STILL report n1 live!
    assert!(
        tracker
            .poll_node(n2.env().primary_store(), "n1", n2.env().clock())
            .await
            .expect("immediate re-poll"),
        "unchanged_since must not be backdated to pre-pause time"
    );
}

#[tokio::test]
async fn poll_all_skips_corrupt_and_oversized_peer_records_and_prunes_vanished_peers() {
    let mut cluster = SimCluster::new(705, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");
    let n2 = cluster
        .add_node("n2", "az-b", DurabilityClass::Node, None)
        .expect("n2");

    let mut r1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("r1");
    let mut r2 = LivenessRenewer::new("n2", "az-b", "10.0.0.2:7000", 1).expect("r2");
    r1.renew(n1.env()).await.expect("r1");
    r2.renew(n2.env()).await.expect("r2");

    // First poll sees both n1 and n2.
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let initial = tracker
        .poll_all(n1.env().primary_store(), n1.env().clock())
        .await
        .expect("initial poll_all");
    assert_eq!(initial.len(), 2);

    // Inject corrupt JSON and oversized (>256 KiB) objects sorting BEFORE "n1" and "n2",
    // and delete "n2" to verify retain() still prunes vanished peers.
    let corrupt_path = liveness_path("a-corrupt").expect("corrupt path");
    cluster
        .store()
        .put(
            &corrupt_path,
            Bytes::from_static(b"{not-json"),
            PutMode::Create,
        )
        .await
        .expect("put corrupt");
    let huge_path = liveness_path("a-huge").expect("huge path");
    cluster
        .store()
        .put(
            &huge_path,
            Bytes::from(vec![b'x'; 300 * 1024]),
            PutMode::Create,
        )
        .await
        .expect("put huge");
    cluster
        .store()
        .delete(&liveness_path("n2").expect("n2 path"))
        .await
        .expect("delete n2");

    let live = tracker
        .poll_all(n1.env().primary_store(), n1.env().clock())
        .await
        .expect("poll_all must survive corrupt/oversized peer objects");
    assert!(
        live.contains_key("n1"),
        "healthy peer n1 must still be discovered"
    );
    assert!(!live.contains_key("n2"), "deleted peer n2 must be pruned");
    assert!(!live.contains_key("a-corrupt"));
    assert!(!live.contains_key("a-huge"));

    // Targeted poll_node on oversized record surfaces CoordError::Codec cleanly.
    assert!(matches!(
        tracker
            .poll_node(n1.env().primary_store(), "a-huge", n1.env().clock())
            .await,
        Err(CoordError::Codec(_))
    ));
}

#[tokio::test]
async fn superseded_liveness_incarnation_cannot_overwrite_newer_incarnation() {
    let mut cluster = SimCluster::new(706, Redundancy::MultiZone);
    let n1 = cluster
        .add_node("n1", "az-a", DurabilityClass::Node, None)
        .expect("n1");

    let mut old_inc = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("inc 1");
    old_inc.renew(n1.env()).await.expect("inc 1 initial");

    // Replacement process starts with higher incarnation=2 and new advertise_addr.
    let mut new_inc = LivenessRenewer::new("n1", "az-a", "10.0.0.99:7000", 2).expect("inc 2");
    new_inc.renew(n1.env()).await.expect("inc 2 takes over");

    // Zombie incarnation 1 wakes and tries to renew -> MUST fail with InvalidTransition
    // and leave incarnation 2's advertise_addr untouched!
    assert!(matches!(
        old_inc.renew(n1.env()).await,
        Err(CoordError::InvalidTransition(_))
    ));

    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let live = tracker
        .poll_all(n1.env().primary_store(), n1.env().clock())
        .await
        .expect("poll_all");
    assert_eq!(live["n1"].incarnation, 2);
    assert_eq!(live["n1"].advertise_addr, "10.0.0.99:7000");
}
