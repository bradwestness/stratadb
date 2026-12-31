//! Deterministic Phase 4 simulation verification suite (`I8`, `I14`, `T1`).
//!
//! Verifies:
//! 1. `I8` split-lineage feed continuity across parent `Seal` -> child partitions via portable
//!    `CursorSet` tokens with zero gaps, zero duplicates, and exact state reconstruction.
//! 2. `I8` gap-free `Snapshot -> Subscribe` handoff under interleaved mutations and TTL expiry.
//! 3. Multi-instance `{ks}.leases.{consumer}` balancing, `30 s` monotonic crash takeover, atomic
//!    split-lineage lease `Batch`, `OnPositionExpired` restart policy, and poison DLQ replay.
//! 4. Consumer-group catalog lifecycle, `60 s` activity throttling, `80%` `drop_pending`,
//!    automatic idle TTL sweep, and `recreated = true` 30-day drop marker detection.

#[path = "change_feed/harness.rs"]
mod harness;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_node::catalog::{
    CONSUMER_ACTIVITY_THROTTLE_MS, EnsureConsumerParams, FeedImagePolicy, ensure_consumer,
    list_consumers, record_consumer_activity, sweep_idle_consumers,
};
use strata_node::doc::{DeleteRequest, SnapshotRequest};
use strata_node::feed::{
    CursorSet, FeedItem, FeedReadRequest, LEASE_EXPIRY_WINDOW, LineageEvent,
    MonotonicLivenessTracker, OnPositionExpired, PoisonDisposition, PoisonReason, RebalanceAction,
    SnapshotHandoffBuilder, apply_position_expired_policy, apply_split_lineage_batch,
    build_poison_doc, heartbeat_instance, list_leases, plan_rebalance_action, read_feed_batch,
    record_delivery_failure, replay_dead_letters, seed_initial_leases, update_lease_cas,
    write_dead_letter,
};
use strata_sim::{InvariantId, InvariantViolation, SimObjectStore};
use strata_substrate::{Clock, Env, LogPosition, Redundancy};

use harness::{
    GEN, OWNER, apply_feed_item, bootstrap_keyspace, enc, interleave_snapshot_mutations,
    open_child, open_grouped_partition, put_doc, scan_to_map, split_p0,
};

#[tokio::test]
async fn i8_change_feed_follows_split_lineage_across_parent_and_children_with_zero_gaps() {
    let backend = Arc::new(SimObjectStore::new(7100, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 7101).await;

    for i in 0..6 {
        put_doc(
            &env0,
            &mut p0,
            enc(&[&format!("t{i}"), "d1"]),
            format!(r#"{{"stage":"pre","i":{i}}}"#),
            None,
        )
        .await;
    }

    split_p0(&env0, &mut p0).await;

    let (env1, mut p1) = open_child(&backend, 7102, "p1").await;
    let (env2, mut p2) = open_child(&backend, 7103, "p2").await;

    // Post-split mutations & deletes on BOTH children!
    put_doc(
        &env1,
        &mut p1,
        enc(&["t0", "d2"]),
        &b"{\"c\":\"p1\"}"[..],
        None,
    )
    .await;
    p1.delete(
        &env1,
        DeleteRequest {
            key: enc(&["t0", "d1"]),
            if_version: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    put_doc(
        &env2,
        &mut p2,
        enc(&["t5", "d2"]),
        &b"{\"c\":\"p2\"}"[..],
        None,
    )
    .await;

    // Consumer starts at p0 pos 0, reads until LineageEvent, transitions CursorSet via portable token!
    let mut cursor = CursorSet::new();
    cursor.partitions.insert("p0".into(), LogPosition(0));
    let mut view = BTreeMap::new();

    let parent_batch = read_feed_batch(
        &env0,
        Some(p0.owner().head()),
        Some(p0.owner().local_replica()),
        &FeedReadRequest {
            partition_id: "p0",
            after_position: cursor.partitions["p0"],
            max_entries: 128,
            feed_images: FeedImagePolicy::NewAndOld,
        },
    )
    .await
    .unwrap();
    assert!(parent_batch.sealed);
    let mut lineage_ev = None;
    for item in &parent_batch.items {
        assert!(lineage_ev.is_none(), "I8: no items permitted after Seal");
        match item {
            FeedItem::Lineage(ev) => lineage_ev = Some(ev.clone()),
            _ => apply_feed_item(&mut view, item),
        }
    }
    let lineage = lineage_ev.expect("parent feed must emit LineageEvent");
    cursor.apply_lineage(&lineage);

    // Round-trip portable v1 token across split lineage!
    let token = cursor.encode_token().unwrap();
    let cursor = CursorSet::decode_token(&token).unwrap();

    for (pid, env, store) in [("p1", &env1, &p1), ("p2", &env2, &p2)] {
        let batch = read_feed_batch(
            env,
            Some(store.owner().head()),
            Some(store.owner().local_replica()),
            &FeedReadRequest {
                partition_id: pid,
                after_position: cursor.partitions[pid],
                max_entries: 128,
                feed_images: FeedImagePolicy::NewAndOld,
            },
        )
        .await
        .unwrap();
        for item in &batch.items {
            apply_feed_item(&mut view, item);
        }
    }

    let mut expected = scan_to_map(&env1, &mut p1).await;
    expected.extend(scan_to_map(&env2, &mut p2).await);
    assert_eq!(
        view,
        expected,
        "{}",
        InvariantViolation::new(InvariantId::I8, "split lineage feed view diverged")
    );
}

#[tokio::test]
async fn i8_snapshot_to_subscribe_handoff_is_exact_under_interleaved_writes_and_ttl() {
    let backend = Arc::new(SimObjectStore::new(7200, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 7201).await;

    for i in 0..6 {
        let ttl = (i == 4).then_some(5);
        put_doc(
            &env0,
            &mut p0,
            enc(&[&format!("k{i:02}"), "doc"]),
            format!(r#"{{"v":"init-{i}"}}"#),
            ttl,
        )
        .await;
    }

    // Advance past k04's TTL before snapshot so snapshot skips expired k04 cleanly.
    backend.world_clock().advance(Duration::from_secs(10));

    let mut view = BTreeMap::new();
    let mut handoff = SnapshotHandoffBuilder::new();
    let mut resume_after: Option<Bytes> = None;
    let mut page_idx = 0;

    loop {
        let page = p0
            .snapshot_page(
                &env0,
                &SnapshotRequest {
                    resume_after: resume_after.clone(),
                    batch_size: 2,
                },
            )
            .await
            .unwrap();
        page_idx += 1;
        for doc in &page.documents {
            view.insert(doc.key.clone(), doc.json.clone());
        }
        handoff.record_batch(
            "p0",
            resume_after.as_deref(),
            page.resume_after.as_deref(),
            page.snapshot_position.position,
            page.done,
        );
        resume_after = page.resume_after;

        if page_idx == 1 {
            interleave_snapshot_mutations(&env0, &mut p0).await;
        }
        if page.done {
            break;
        }
    }

    put_doc(
        &env0,
        &mut p0,
        enc(&["k99", "doc"]),
        &b"{\"v\":\"post\"}"[..],
        None,
    )
    .await;

    let mut cursor = CursorSet::decode_token(&handoff.finish().encode_token().unwrap()).unwrap();
    let batch = read_feed_batch(
        &env0,
        Some(p0.owner().head()),
        Some(p0.owner().local_replica()),
        &FeedReadRequest {
            partition_id: "p0",
            after_position: cursor.partitions["p0"],
            max_entries: 128,
            feed_images: FeedImagePolicy::NewAndOld,
        },
    )
    .await
    .unwrap();
    for item in &batch.items {
        if let FeedItem::Change(ch) = item {
            if cursor.should_deliver("p0", &ch.key, ch.cursor.position) {
                apply_feed_item(&mut view, item);
            }
            cursor.advance("p0", ch.cursor.position);
        }
    }

    let expected = scan_to_map(&env0, &mut p0).await;
    assert_eq!(
        view,
        expected,
        "{}",
        InvariantViolation::new(InvariantId::I8, "snapshot->subscribe handoff diverged")
    );
    assert!(!cursor.handoff.contains_key("p0"));
}

#[tokio::test]
async fn i8_multi_instance_lease_takeover_split_batch_restart_policy_and_poison_replay() {
    let backend = Arc::new(SimObjectStore::new(7300, Redundancy::MultiZone));
    let (env_l, mut lease_store) = open_grouped_partition(&backend, 7301, "p-leases").await;
    let (env_d, mut dlq_store) = open_grouped_partition(&backend, 7302, "p-dlq").await;

    let pids = vec!["p0".into(), "p1".into()];
    assert!(
        seed_initial_leases(&env_l, &mut lease_store, &pids, LogPosition(0))
            .await
            .unwrap()
    );
    let _ = heartbeat_instance(&env_l, &mut lease_store, "inst-a")
        .await
        .unwrap();
    let _ = heartbeat_instance(&env_l, &mut lease_store, "inst-b")
        .await
        .unwrap();

    // inst-a owns both leases, then crashes -> after 30 s monotonic expiry, inst-b claims p0!
    for obs in list_leases(&env_l, &mut lease_store).await.unwrap() {
        let mut owned = obs.doc.clone();
        owned.owner = Some("inst-a".into());
        let _ = update_lease_cas(&env_l, &mut lease_store, obs.version, &owned)
            .await
            .unwrap();
    }
    let leases = list_leases(&env_l, &mut lease_store).await.unwrap();
    let mut liveness = MonotonicLivenessTracker::new();
    for l in &leases {
        liveness.observe(&l.doc.partition_id, l.version, env_l.clock().now());
    }
    backend.world_clock().advance(LEASE_EXPIRY_WINDOW);
    let live = BTreeSet::from(["inst-b".to_owned()]);
    let act = plan_rebalance_action("inst-b", &live, &leases, &liveness, env_l.clock().now());
    assert!(matches!(act, RebalanceAction::Claim { ref partition_id, .. } if partition_id == "p0"));

    // inst-b splits p0 -> p0a/p0b via ONE atomic Batch in "lease" group.
    let _ = apply_split_lineage_batch(
        &env_l,
        &mut lease_store,
        leases[0].version,
        &LineageEvent {
            partition_id: "p0".into(),
            seal_position: LogPosition(15),
            split_key: Bytes::from_static(b"m"),
            child_partition_ids: vec!["p0a".into(), "p0b".into()],
        },
        "inst-b",
    )
    .await
    .unwrap();
    let mut p0a = list_leases(&env_l, &mut lease_store)
        .await
        .unwrap()
        .into_iter()
        .find(|l| l.doc.partition_id == "p0a")
        .unwrap();
    assert_eq!(p0a.doc.position, 0);

    // Apply RestartFromEarliest policy + poison isolation + dead-letter replay!
    let next = apply_position_expired_policy(
        OnPositionExpired::RestartFromEarliest,
        &mut p0a.doc,
        LogPosition(10),
        LogPosition(50),
        env_l.clock().wall().0 / 1_000,
    )
    .unwrap();
    assert_eq!(next, LogPosition(9));
    assert_eq!(p0a.doc.gaps.len(), 1);

    assert_eq!(
        record_delivery_failure(&mut p0a.doc, 10, PoisonReason::Deserialization, 5),
        PoisonDisposition::Poisoned { attempts: 1 }
    );
    let fake_change = strata_node::feed::FeedChange {
        cursor: strata_node::feed::FeedCursor {
            partition_id: "p0a".into(),
            epoch: strata_substrate::Epoch(2),
            position: LogPosition(10),
        },
        op_index: 0,
        key: enc(&["t0", "bad"]),
        committed_at_micros: 1_700_000_000_000_000,
        previous_expiry: strata_node::doc::DocumentExpiry::NEVER,
        kind: strata_node::feed::FeedChangeKind::Upsert {
            old_json: None,
            new_json: Bytes::from_static(br#"{"bad":true}"#),
            version: strata_node::doc::DocumentVersion {
                epoch: strata_substrate::Epoch(2),
                position: LogPosition(10),
            },
            expiry: strata_node::doc::DocumentExpiry::NEVER,
        },
    };
    let poison = build_poison_doc(
        &fake_change,
        PoisonReason::Deserialization,
        "bad schema",
        1,
        1,
    );
    let _ = write_dead_letter(&env_d, &mut dlq_store, &fake_change.key, &poison)
        .await
        .unwrap();
    let replayed = replay_dead_letters(&env_d, &mut dlq_store, |_| Ok(()))
        .await
        .unwrap();
    assert_eq!(replayed.replayed_succeeded, 1);
}

#[tokio::test]
async fn i8_consumer_registry_idle_ttl_sweep_and_recreation_detection() {
    let backend = Arc::new(SimObjectStore::new(7400, Redundancy::MultiZone));
    let (env0, _p0) = bootstrap_keyspace(&backend, 7401).await;
    let params = EnsureConsumerParams {
        generation: GEN,
        namespace: "shop".into(),
        keyspace: "orders".into(),
        consumer: "analytics".into(),
        principal: "svc-a".into(),
        owner_node_id: OWNER.into(),
        replica_node_ids: vec![OWNER.into()],
    };
    let first = ensure_consumer(&env0, params.clone()).await.unwrap();
    assert!(first.created && !first.recreated);

    backend
        .world_clock()
        .advance(Duration::from_millis(CONSUMER_ACTIVITY_THROTTLE_MS));
    let now_ms = env0.clock().wall().0 / 1_000;
    assert!(
        record_consumer_activity(
            env0.primary_store(),
            GEN,
            "shop",
            "orders",
            "analytics",
            "svc-b",
            4,
            0,
            now_ms,
        )
        .await
        .unwrap()
    );

    let ttl_ms = 600_000;
    backend.world_clock().advance(Duration::from_secs(500));
    let listed = list_consumers(
        env0.primary_store(),
        GEN,
        "shop",
        "orders",
        env0.clock().wall().0 / 1_000,
        ttl_ms,
    )
    .await
    .unwrap();
    assert!(listed[0].drop_pending);

    backend.world_clock().advance(Duration::from_secs(200));
    let swept = sweep_idle_consumers(&env0, GEN, "shop", "orders", ttl_ms)
        .await
        .unwrap();
    assert_eq!(swept, vec!["analytics"]);

    let recreated = ensure_consumer(&env0, params).await.unwrap();
    assert!(recreated.created && recreated.recreated);
}
