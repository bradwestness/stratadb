//! Deterministic Phase 2 simulation suite for brokerless competing-consumer scaling (`Consume`).
//!
//! Verifies:
//! 1. 1 physical partition + 16 concurrent KEDA workers (`KeySticky` mode): all 16 workers pull
//!    simultaneously across distinct `group_depth` prefixes while preserving strict per-group FIFO.
//! 2. `Unordered` mode on a single hot key: unlimited parallelism without head-of-line blocking.
//! 3. Worker crash, visibility-timeout reclamation, stale-ack rejection, lease extension,
//!    graceful scale-in attempt refund, and poison DLQ auto-isolation.

#[allow(dead_code)]
#[path = "change_feed/harness.rs"]
mod harness;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_node::feed::{
    CompetingDispatcher, DEFAULT_VISIBILITY_TIMEOUT, DispatchMode, DispatcherConfig, FeedChange,
    FeedChangeKind, NackOutcome, build_poison_doc, write_dead_letter,
};
use strata_sim::SimObjectStore;
use strata_substrate::{Clock, Env, Redundancy};

use harness::{GEN, bootstrap_keyspace, enc, open_grouped_partition, put_doc, scan_to_map};

fn apply_change(view: &mut BTreeMap<Bytes, Bytes>, ch: &FeedChange) {
    match &ch.kind {
        FeedChangeKind::Upsert { new_json, .. } => {
            view.insert(ch.key.clone(), new_json.clone());
        }
        FeedChangeKind::Delete { .. } => {
            view.remove(&ch.key);
        }
    }
}

#[tokio::test]
async fn key_sticky_scales_to_16_workers_on_1_partition_with_strict_per_group_order() {
    let backend = Arc::new(SimObjectStore::new(8100, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 8101).await;

    for round in 0..4_u32 {
        for tenant in 0..16_u32 {
            put_doc(
                &env0,
                &mut p0,
                enc(&[&format!("t{tenant:02}"), &format!("doc-{round}")]),
                format!(r#"{{"tenant":{tenant},"seq":{round}}}"#),
                None,
            )
            .await;
        }
    }

    let mut disp = CompetingDispatcher::open(
        env0.primary_store(),
        GEN,
        "shop",
        "orders",
        "keda_workers",
        "p0",
        DispatcherConfig {
            mode: DispatchMode::KeySticky,
            group_depth: 1,
            ..DispatcherConfig::default()
        },
    )
    .await
    .unwrap();
    let ingested = disp
        .ingest_from_log(
            &env0,
            Some(p0.owner().head()),
            Some(p0.owner().local_replica()),
        )
        .await
        .unwrap();
    assert_eq!(ingested, 64);

    // Wave 1: 16 KEDA pods pull concurrently -> every pod gets 1 distinct tenant's seq=0!
    let now = env0.clock().now();
    let mut active_tenants = BTreeSet::new();
    let mut wave1 = Vec::new();
    for w in 0..16 {
        let pulled = disp.pull(&format!("pod-{w}"), 1, now);
        assert_eq!(pulled.len(), 1);
        let parsed: serde_json::Value = match &pulled[0].change.kind {
            FeedChangeKind::Upsert { new_json, .. } => serde_json::from_slice(new_json).unwrap(),
            FeedChangeKind::Delete { .. } => panic!("unexpected delete"),
        };
        assert_eq!(parsed["seq"], 0);
        assert!(active_tenants.insert(parsed["tenant"].as_u64().unwrap()));
        wave1.push((
            format!("pod-{w}"),
            pulled[0].delivery_id,
            pulled[0].change.clone(),
        ));
    }
    assert_eq!(active_tenants.len(), 16);
    assert_eq!(disp.pull("pod-16", 4, now).len(), 0);

    let mut view = BTreeMap::new();
    let mut last_seq: BTreeMap<u64, u64> = BTreeMap::new();
    for (pod, did, ch) in wave1 {
        apply_change(&mut view, &ch);
        if let FeedChangeKind::Upsert { new_json, .. } = &ch.kind {
            let v: serde_json::Value = serde_json::from_slice(new_json).unwrap();
            last_seq.insert(v["tenant"].as_u64().unwrap(), 0);
        }
        assert_eq!(disp.ack(&pod, &[did]).unwrap().acked_count, 1);
    }

    drain_remaining_key_sticky(&env0, &mut disp, &mut view, &mut last_seq);

    let tip = p0.owner().local_replica().commit_index().await;
    let m = disp.metrics(tip);
    assert_eq!(m.lag_entries, 0);
    assert_eq!(m.in_flight, 0);
    assert_eq!(m.acked_floor, tip.0);
    assert_eq!(view, scan_to_map(&env0, &mut p0).await);
}

fn drain_remaining_key_sticky<E: Env>(
    env: &E,
    disp: &mut CompetingDispatcher,
    view: &mut BTreeMap<Bytes, Bytes>,
    last_seq: &mut BTreeMap<u64, u64>,
) {
    loop {
        let mut any = false;
        for w in 0..16 {
            let pod = format!("pod-{w}");
            for rec in disp.pull(&pod, 1, env.clock().now()) {
                any = true;
                apply_change(view, &rec.change);
                if let FeedChangeKind::Upsert { new_json, .. } = &rec.change.kind {
                    let v: serde_json::Value = serde_json::from_slice(new_json).unwrap();
                    let t = v["tenant"].as_u64().unwrap();
                    let seq = v["seq"].as_u64().unwrap();
                    assert_eq!(seq, last_seq[&t] + 1);
                    last_seq.insert(t, seq);
                }
                disp.ack(&pod, &[rec.delivery_id]).unwrap();
            }
        }
        if !any {
            break;
        }
    }
}

#[tokio::test]
async fn unordered_mode_dispatches_single_hot_key_in_parallel() {
    let backend = Arc::new(SimObjectStore::new(8200, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 8201).await;
    for i in 0..10_u32 {
        put_doc(
            &env0,
            &mut p0,
            enc(&["hot", "k"]),
            format!(r#"{{"v":{i}}}"#),
            None,
        )
        .await;
    }

    let mut disp = CompetingDispatcher::open(
        env0.primary_store(),
        GEN,
        "shop",
        "orders",
        "unordered_grp",
        "p0",
        DispatcherConfig {
            mode: DispatchMode::Unordered,
            ..DispatcherConfig::default()
        },
    )
    .await
    .unwrap();
    disp.ingest_from_log(
        &env0,
        Some(p0.owner().head()),
        Some(p0.owner().local_replica()),
    )
    .await
    .unwrap();

    let now = env0.clock().now();
    let mut leases = Vec::new();
    for w in 0..10 {
        let pulled = disp.pull(&format!("w-{w}"), 1, now);
        assert_eq!(pulled.len(), 1);
        leases.push((format!("w-{w}"), pulled[0].delivery_id));
    }
    for (w, did) in leases.into_iter().rev() {
        disp.ack(&w, &[did]).unwrap();
    }
    let tip = p0.owner().local_replica().commit_index().await;
    assert_eq!(disp.metrics(tip).acked_floor, tip.0);
    assert_eq!(disp.metrics(tip).lag_entries, 0);
}

#[tokio::test]
async fn crash_visibility_timeout_lease_extension_graceful_scale_in_and_dlq_advancement() {
    let backend = Arc::new(SimObjectStore::new(8300, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 8301).await;
    let (env_dlq, mut dlq_store) = open_grouped_partition(&backend, 8302, "p-dlq").await;

    put_doc(
        &env0,
        &mut p0,
        enc(&["t0", "d1"]),
        br#"{"step":1}"#.as_slice(),
        None,
    )
    .await;
    put_doc(
        &env0,
        &mut p0,
        enc(&["t0", "d2"]),
        br#"{"step":2}"#.as_slice(),
        None,
    )
    .await;
    put_doc(
        &env0,
        &mut p0,
        enc(&["t1", "d1"]),
        br#"{"ok":true}"#.as_slice(),
        None,
    )
    .await;

    let mut disp = CompetingDispatcher::open(
        env0.primary_store(),
        GEN,
        "shop",
        "orders",
        "resilient",
        "p0",
        DispatcherConfig {
            mode: DispatchMode::KeySticky,
            group_depth: 1,
            max_delivery_attempts: 2,
            ..DispatcherConfig::default()
        },
    )
    .await
    .unwrap();
    disp.ingest_from_log(
        &env0,
        Some(p0.owner().head()),
        Some(p0.owner().local_replica()),
    )
    .await
    .unwrap();

    let r1 = disp.pull("w1", 1, env0.clock().now()).pop().unwrap();
    let r2 = disp.pull("w2", 1, env0.clock().now()).pop().unwrap();
    assert_eq!(r1.attempt, 1);

    assert_eq!(disp.release_worker("w2", false), 1);
    let r2_re = disp.pull("w3", 1, env0.clock().now()).pop().unwrap();
    assert_eq!(r2_re.record_id, r2.record_id);
    assert_eq!(r2_re.attempt, 1);

    backend.world_clock().advance(Duration::from_secs(20));
    assert_eq!(
        disp.extend_lease("w3", &[r2_re.delivery_id], env0.clock().now()),
        1
    );
    backend.world_clock().advance(Duration::from_secs(15));
    assert_eq!(disp.reclaim_expired(env0.clock().now()), 1);

    assert_eq!(disp.ack("w1", &[r1.delivery_id]).unwrap().acked_count, 0);
    assert_eq!(disp.ack("w3", &[r2_re.delivery_id]).unwrap().acked_count, 1);

    let r1_try2 = disp.pull("w4", 1, env0.clock().now()).pop().unwrap();
    assert_eq!(r1_try2.attempt, 2);
    assert_eq!(
        disp.nack("w4", r1_try2.delivery_id, "poison payload", false),
        NackOutcome::PendingDeadLetter { attempts: 2 }
    );
    assert_eq!(disp.pull("w4", 4, env0.clock().now()).len(), 0);

    let pending = disp.pending_dead_letters();
    assert_eq!(pending.len(), 1);
    let pdoc = build_poison_doc(
        &pending[0].change,
        pending[0].reason,
        &pending[0].error_message,
        pending[0].attempts,
        env0.clock().wall().0 / 1_000,
    );
    write_dead_letter(&env_dlq, &mut dlq_store, &pending[0].change.key, &pdoc)
        .await
        .unwrap();
    assert!(disp.confirm_dead_lettered(pending[0].record_id).unwrap());

    let d2 = disp.pull("w4", 1, env0.clock().now()).pop().unwrap();
    disp.ack("w4", &[d2.delivery_id]).unwrap();
    let tip = p0.owner().local_replica().commit_index().await;
    let m = disp.metrics(tip);
    assert_eq!(m.dlq_total, 1);
    assert_eq!(m.lag_entries, 0);
    assert_eq!(m.acked_floor, tip.0);
    assert_eq!(DEFAULT_VISIBILITY_TIMEOUT, Duration::from_secs(30));
}
