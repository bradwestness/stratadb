//! Deterministic Phase 2 simulation suite for competing-consumer failover & split lineage.
//!
//! Verifies:
//! 1. Partition owner failover mid-window preserving out-of-order `acked_bitmap`, partial multi-op
//!    `Batch` acks, and `delivery_counts`.
//! 2. Mid-dispatch `SplitPartition` lineage handoff (`p0 -> p1 + p2`), including failover after
//!    seal while parent records remain unacknowledged.

#[allow(dead_code)]
#[path = "change_feed/harness.rs"]
mod harness;

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use strata_node::doc::{BatchMutation, BatchRequest, PartitionDocumentStore, PutRequest};
use strata_node::feed::{
    CompetingDispatcher, DispatchMode, DispatcherConfig, FeedChange, FeedChangeKind, NackOutcome,
};
use strata_sim::SimObjectStore;
use strata_substrate::{Clock, Env, Redundancy};

use harness::{GEN, bootstrap_keyspace, enc, open_child, put_doc, scan_to_map, split_p0};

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

async fn open_and_ingest<E: Env>(
    env: &E,
    store: &PartitionDocumentStore,
    group: &str,
    pid: &str,
    cfg: DispatcherConfig,
) -> (CompetingDispatcher, usize) {
    let mut disp =
        CompetingDispatcher::open(env.primary_store(), GEN, "shop", "orders", group, pid, cfg)
            .await
            .unwrap();
    let added = disp
        .ingest_from_log(
            env,
            Some(store.owner().head()),
            Some(store.owner().local_replica()),
        )
        .await
        .unwrap();
    (disp, added)
}

#[tokio::test]
async fn owner_failover_preserves_bitmap_partial_batch_acks_and_delivery_counts() {
    let backend = Arc::new(SimObjectStore::new(8400, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 8401).await;

    put_doc(
        &env0,
        &mut p0,
        enc(&["t0", "a"]),
        br#"{"k":"a"}"#.as_slice(),
        None,
    )
    .await;
    p0.batch(
        &env0,
        BatchRequest {
            ops: vec![
                BatchMutation::Put(PutRequest {
                    key: enc(&["t1", "b0"]),
                    json: Bytes::from_static(br#"{"k":"b0"}"#),
                    ..PutRequest::default()
                }),
                BatchMutation::Put(PutRequest {
                    key: enc(&["t1", "b1"]),
                    json: Bytes::from_static(br#"{"k":"b1"}"#),
                    ..PutRequest::default()
                }),
            ],
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    put_doc(
        &env0,
        &mut p0,
        enc(&["t2", "c"]),
        br#"{"k":"c"}"#.as_slice(),
        None,
    )
    .await;

    let cfg = DispatcherConfig {
        mode: DispatchMode::KeySticky,
        group_depth: 1,
        max_delivery_attempts: 3,
        ..DispatcherConfig::default()
    };
    let (mut old_owner, _) = open_and_ingest(&env0, &p0, "failover_grp", "p0", cfg.clone()).await;

    let r_a = old_owner.pull("w1", 1, env0.clock().now()).pop().unwrap();
    let r_b0 = old_owner.pull("w2", 1, env0.clock().now()).pop().unwrap();
    let r_c = old_owner.pull("w3", 1, env0.clock().now()).pop().unwrap();
    assert_eq!(
        old_owner.nack("w1", r_a.delivery_id, "transient", false),
        NackOutcome::Requeued { attempts: 1 }
    );
    old_owner.ack("w2", &[r_b0.delivery_id]).unwrap();
    old_owner.ack("w3", &[r_c.delivery_id]).unwrap();
    assert!(old_owner.persist(env0.primary_store()).await.unwrap());
    drop(old_owner);

    let (mut new_owner, newly_buffered) =
        open_and_ingest(&env0, &p0, "failover_grp", "p0", cfg).await;
    assert_eq!(newly_buffered, 2);

    let pulled = new_owner.pull("w-new", 4, env0.clock().now());
    assert_eq!(pulled.len(), 2);
    assert_eq!(pulled[0].change.key, enc(&["t0", "a"]));
    assert_eq!(pulled[0].attempt, 2);
    assert_eq!(pulled[1].change.key, enc(&["t1", "b1"]));
    assert_eq!(pulled[1].attempt, 1);

    let dids: Vec<u64> = pulled.iter().map(|r| r.delivery_id).collect();
    new_owner.ack("w-new", &dids).unwrap();
    let tip = p0.owner().local_replica().commit_index().await;
    assert_eq!(new_owner.metrics(tip).acked_floor, tip.0);
    assert_eq!(new_owner.metrics(tip).lag_entries, 0);
}

#[tokio::test]
async fn mid_dispatch_split_drains_parent_across_failover_and_hands_off_to_children() {
    let backend = Arc::new(SimObjectStore::new(8500, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 8501).await;

    for i in 0..4_u32 {
        put_doc(
            &env0,
            &mut p0,
            enc(&[&format!("t{i}"), "d1"]),
            format!(r#"{{"i":{i}}}"#),
            None,
        )
        .await;
    }
    split_p0(&env0, &mut p0).await;

    let (env1, mut p1) = open_child(&backend, 8502, "p1").await;
    let (env2, mut p2) = open_child(&backend, 8503, "p2").await;
    put_doc(
        &env1,
        &mut p1,
        enc(&["t0", "d2"]),
        br#"{"child":"p1"}"#.as_slice(),
        None,
    )
    .await;
    put_doc(
        &env2,
        &mut p2,
        enc(&["t3", "d2"]),
        br#"{"child":"p2"}"#.as_slice(),
        None,
    )
    .await;

    let cfg = DispatcherConfig {
        mode: DispatchMode::KeySticky,
        group_depth: 1,
        ..DispatcherConfig::default()
    };
    let (mut parent, _) = open_and_ingest(&env0, &p0, "split_grp", "p0", cfg.clone()).await;

    let mut view = BTreeMap::new();
    let first2 = parent.pull("w1", 2, env0.clock().now());
    assert_eq!(first2.len(), 2);
    for r in &first2 {
        apply_change(&mut view, &r.change);
        parent.ack("w1", &[r.delivery_id]).unwrap();
    }
    assert!(parent.drained_lineage().is_none());
    parent.persist(env0.primary_store()).await.unwrap();
    drop(parent);

    let (mut parent2, _) = open_and_ingest(&env0, &p0, "split_grp", "p0", cfg.clone()).await;
    let rest = parent2.pull("w2", 4, env0.clock().now());
    assert_eq!(rest.len(), 2);
    for r in &rest {
        apply_change(&mut view, &r.change);
        parent2.ack("w2", &[r.delivery_id]).unwrap();
    }
    let lineage = parent2
        .drained_lineage()
        .expect("parent must drain cleanly")
        .clone();
    assert_eq!(lineage.child_partition_ids, vec!["p1", "p2"]);

    for (pid, env, store) in [("p1", &env1, &p1), ("p2", &env2, &p2)] {
        let (mut child, _) = open_and_ingest(env, store, "split_grp", pid, cfg.clone()).await;
        for r in child.pull("w-child", 16, env.clock().now()) {
            apply_change(&mut view, &r.change);
            child.ack("w-child", &[r.delivery_id]).unwrap();
        }
    }

    let mut expected = scan_to_map(&env1, &mut p1).await;
    expected.extend(scan_to_map(&env2, &mut p2).await);
    assert_eq!(view, expected);
}

#[tokio::test]
async fn concurrent_cas_merge_collapses_split_batch_ops_and_advances_loaded_through() {
    let backend = Arc::new(SimObjectStore::new(8600, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 8601).await;

    p0.batch(
        &env0,
        BatchRequest {
            ops: vec![
                BatchMutation::Put(PutRequest {
                    key: enc(&["t0", "op0"]),
                    json: Bytes::from_static(br#"{"op":0}"#),
                    ..PutRequest::default()
                }),
                BatchMutation::Put(PutRequest {
                    key: enc(&["t1", "op1"]),
                    json: Bytes::from_static(br#"{"op":1}"#),
                    ..PutRequest::default()
                }),
            ],
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    put_doc(
        &env0,
        &mut p0,
        enc(&["t2", "tail"]),
        br#"{"tail":true}"#.as_slice(),
        None,
    )
    .await;

    let cfg = DispatcherConfig {
        mode: DispatchMode::KeySticky,
        group_depth: 1,
        ..DispatcherConfig::default()
    };
    let (mut owner_a, _) = open_and_ingest(&env0, &p0, "cas_grp", "p0", cfg.clone()).await;
    let (mut owner_b, _) = open_and_ingest(&env0, &p0, "cas_grp", "p0", cfg.clone()).await;

    // Owner A acks op0 of the 2-op batch + the tail record, then persists.
    let a_pull = owner_a.pull("wa", 3, env0.clock().now());
    owner_a
        .ack("wa", &[a_pull[0].delivery_id, a_pull[2].delivery_id])
        .unwrap();
    assert!(owner_a.persist(env0.primary_store()).await.unwrap());

    // Owner B independently acks op1 of the same 2-op batch and hits CAS conflict on persist!
    let b_pull = owner_b.pull("wb", 3, env0.clock().now());
    owner_b.ack("wb", &[b_pull[1].delivery_id]).unwrap();
    assert!(owner_b.persist(env0.primary_store()).await.unwrap());

    // Merging op0 + op1 against expected_ops MUST collapse acked_floor all the way to tip!
    let tip = p0.owner().local_replica().commit_index().await;
    let m = owner_b.metrics(tip);
    assert_eq!(m.acked_floor, tip.0);
    assert_eq!(m.loaded_through, tip.0);
    assert_eq!(m.lag_entries, 0);
    // Second persist flushes the newly collapsed floor cleanly.
    assert!(owner_b.persist(env0.primary_store()).await.unwrap());
}
