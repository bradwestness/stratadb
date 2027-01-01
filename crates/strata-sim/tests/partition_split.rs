//! Deterministic Phase 3 simulation verification suite (`I7`, `S1`, `I10`, and handoff).

#[path = "partition_split/harness.rs"]
mod harness;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_node::TierProfile;
use strata_node::catalog::{KeyLevelDef, KeyLevelKind, load_latest_routing};
use strata_node::coord::{KeyRangeHex, PartitionHead, create_head, load_head};
use strata_node::doc::{
    DeleteRequest, DocStoreConfig, PartitionDocumentStore, ScanPattern, ScanRequest,
};
use strata_node::repl::{
    DEFAULT_HANDOFF_CATCHUP_BUDGET, LogRecord, PartitionOwner, ReplicaState,
    execute_graceful_handoff,
};
use strata_node::split::{
    RollForwardPlan, SplitCrashPoint, SplitRequest, abort_unsealed_split,
    execute_metadata_only_split, find_seal_record, roll_forward_split,
};
use strata_node::sst::gc::{DEFAULT_GC_GRACE, GarbageCollector, GcConfig, GcPinnedRoots};
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_sim::{InvariantId, InvariantViolation, SimCluster, SimObjectStore};
use strata_substrate::{DurabilityClass, Env, Epoch, ObjectStore, Redundancy};

use harness::{
    GEN, OWNER, ReplicaRpcHandler, bootstrap_keyspace, check_i7_partitioning, enc, open_child,
    put_doc, two_level_schema,
};

async fn run_post_seal_crash_case(seed: u64, crash_point: SplitCrashPoint) {
    let backend = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, seed + 1, two_level_schema(), 1).await;
    let mut oracle = BTreeMap::new();
    for i in 0..8 {
        let key = enc(&[&format!("t{i:02}"), "doc"]);
        let val = Bytes::from(format!(r#"{{"i":{i}}}"#));
        put_doc(&env0, &mut p0, key.clone(), val.clone(), None).await;
        oracle.insert(key, val);
    }

    let err = execute_metadata_only_split(
        &env0,
        &mut p0,
        SplitRequest {
            generation: GEN,
            namespace: "shop".into(),
            keyspace: "orders".into(),
            left_child_id: "p1".into(),
            right_child_id: "p2".into(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: None,
            crash_after: Some(crash_point),
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, strata_node::split::SplitError::Conflict(_)));

    let (seal_pos, seal_rec) = find_seal_record(p0.owner().local_replica())
        .await
        .unwrap()
        .expect("Seal must be committed before post-Seal crash");
    let LogRecord::Seal {
        left_child_id,
        right_child_id,
        split_key,
        ..
    } = seal_rec
    else {
        panic!("expected Seal record");
    };
    let plan = RollForwardPlan {
        generation: GEN,
        namespace: "shop".into(),
        keyspace: "orders".into(),
        parent_partition_id: "p0".into(),
        parent_epoch: p0.owner().head().epoch,
        parent_range: KeyRangeHex {
            min_key_hex: String::new(),
            max_key_hex: String::new(),
        },
        parent_replicas: BTreeSet::from([OWNER.into()]),
        parent_owner: OWNER.into(),
        right_child_owner: OWNER.into(),
        tier_profile: TierProfile::Full,
        retention_class: strata_node::coord::RetentionClass::default(),
        split_key: split_key.clone(),
        left_child_id,
        right_child_id,
        seal_position: seal_pos,
        target_routing_version: NonZeroU64::new(2).unwrap(),
    };

    let first = roll_forward_split(&env0, &plan).await.unwrap();
    let second = roll_forward_split(&env0, &plan).await.unwrap();
    assert_eq!(first.routing_version, second.routing_version);
    assert_eq!(first.split_key, second.split_key);

    let (env1, mut p1) = open_child(&backend, seed + 2, "p1").await;
    let (env2, mut p2) = open_child(&backend, seed + 3, "p2").await;
    let left: BTreeMap<Bytes, Bytes> = p1
        .scan_linearizable(&env1, &ScanRequest::default())
        .await
        .unwrap()
        .documents
        .into_iter()
        .map(|d| (d.key, d.json))
        .collect();
    let right: BTreeMap<Bytes, Bytes> = p2
        .scan_linearizable(&env2, &ScanRequest::default())
        .await
        .unwrap()
        .documents
        .into_iter()
        .map(|d| (d.key, d.json))
        .collect();
    check_i7_partitioning(&oracle, &left, &right, &split_key).unwrap();
}

#[tokio::test]
async fn i7_exhaustive_crash_matrix_pre_seal_aborts_and_all_post_seal_points_roll_forward() {
    let backend = Arc::new(SimObjectStore::new(6000, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 6001, two_level_schema(), 1).await;
    for i in 0..4 {
        put_doc(
            &env0,
            &mut p0,
            enc(&[&format!("t{i}"), "d"]),
            &b"{}"[..],
            None,
        )
        .await;
    }
    let _ = execute_metadata_only_split(
        &env0,
        &mut p0,
        SplitRequest {
            generation: GEN,
            namespace: "shop".into(),
            keyspace: "orders".into(),
            left_child_id: "p1".into(),
            right_child_id: "p2".into(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: None,
            crash_after: Some(SplitCrashPoint::AfterSplitIntentBeforeSeal),
        },
    )
    .await
    .unwrap_err();
    assert!(
        find_seal_record(p0.owner().local_replica())
            .await
            .unwrap()
            .is_none()
    );
    let aborted = abort_unsealed_split(&env0, "p0").await.unwrap();
    assert!(aborted.split_intent.is_none());
    put_doc(
        &env0,
        &mut p0,
        enc(&["t9", "after_abort"]),
        &b"{}"[..],
        None,
    )
    .await;

    let post_seal_points = [
        SplitCrashPoint::AfterSealBeforeChildManifests,
        SplitCrashPoint::AfterLeftChildManifest,
        SplitCrashPoint::AfterChildManifestsBeforeHeads,
        SplitCrashPoint::AfterChildHeadsBeforeParentSplit,
        SplitCrashPoint::AfterParentSplitBeforeRouting,
    ];
    for (idx, cp) in post_seal_points.into_iter().enumerate() {
        run_post_seal_crash_case(6100 + (idx as u64) * 10, cp).await;
    }
}

async fn scan_all_pages<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
    pattern: &ScanPattern,
    limit: usize,
) -> BTreeMap<Bytes, Bytes> {
    let mut out = BTreeMap::new();
    let mut page_token = None;
    loop {
        let page = store
            .scan_linearizable(
                env,
                &ScanRequest {
                    pattern: pattern.clone(),
                    limit,
                    page_token,
                    ..ScanRequest::default()
                },
            )
            .await
            .unwrap();
        for doc in page.documents {
            out.insert(doc.key, doc.json);
        }
        if page.next_page_token.is_none() {
            break;
        }
        page_token = page.next_page_token;
    }
    out
}

#[tokio::test]
async fn s1_multi_partition_scan_and_skip_scan_oracle_matches_across_split_children() {
    let backend = Arc::new(SimObjectStore::new(6200, Redundancy::MultiZone));
    let levels = vec![
        KeyLevelDef {
            name: "tenant".into(),
            level_type: KeyLevelKind::String,
        },
        KeyLevelDef {
            name: "kind".into(),
            level_type: KeyLevelKind::String,
        },
        KeyLevelDef {
            name: "id".into(),
            level_type: KeyLevelKind::String,
        },
    ];
    let (env0, mut p0) = bootstrap_keyspace(&backend, 6201, levels, 1).await;
    let mut oracle = BTreeMap::new();
    for t in ["a", "b", "c", "d"] {
        for k in ["invoice", "order"] {
            for id in ["1", "2"] {
                let key = enc(&[t, k, id]);
                let val = Bytes::from(format!(r#"{{"t":"{t}","k":"{k}","id":"{id}"}}"#));
                let ttl = (id == "2" && k == "invoice").then_some(5);
                put_doc(&env0, &mut p0, key.clone(), val.clone(), ttl).await;
                if ttl.is_none() {
                    oracle.insert(key, val);
                }
            }
        }
    }

    let split = execute_metadata_only_split(
        &env0,
        &mut p0,
        SplitRequest {
            generation: GEN,
            namespace: "shop".into(),
            keyspace: "orders".into(),
            left_child_id: "p1".into(),
            right_child_id: "p2".into(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: None,
            crash_after: None,
        },
    )
    .await
    .unwrap();
    let (env1, mut p1) = open_child(&backend, 6202, "p1").await;
    let (env2, mut p2) = open_child(&backend, 6203, "p2").await;

    backend.world_clock().advance(Duration::from_secs(10));
    let del_key = enc(&["a", "order", "1"]);
    p1.delete(
        &env1,
        DeleteRequest {
            key: del_key.clone(),
            if_version: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    oracle.remove(&del_key);
    let new_key = enc(&["d", "order", "9"]);
    let new_val = Bytes::from_static(br#"{"post_split":true}"#);
    put_doc(&env2, &mut p2, new_key.clone(), new_val.clone(), None).await;
    oracle.insert(new_key, new_val);

    let (routing, _) = load_latest_routing(env0.primary_store(), GEN, "shop", "orders")
        .await
        .unwrap();
    assert_eq!(routing.version, split.routing_version);
    assert_eq!(routing.overlapping_partitions(b"", b"").unwrap().len(), 2);

    let pattern = ScanPattern::new()
        .any()
        .eq(KeyElement::String("order".into()))
        .any();
    let mut merged = scan_all_pages(&env1, &mut p1, &pattern, 2).await;
    merged.extend(scan_all_pages(&env2, &mut p2, &pattern, 2).await);

    let expected_orders: BTreeMap<Bytes, Bytes> = oracle
        .iter()
        .filter(|(k, _)| k.windows(5).any(|w| w == b"order"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(
        merged,
        expected_orders,
        "{}",
        InvariantViolation::new(InvariantId::S1, "multi-partition skip-scan mismatch")
    );
}

#[tokio::test]
async fn i10_parent_ssts_reclaimed_only_after_all_children_compact_and_grace_elapses() {
    let backend = Arc::new(SimObjectStore::new(6300, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_keyspace(&backend, 6301, two_level_schema(), 1).await;
    for i in 0..6 {
        put_doc(
            &env0,
            &mut p0,
            enc(&[&format!("t{i}"), "d"]),
            &b"{}"[..],
            None,
        )
        .await;
    }
    let _ = execute_metadata_only_split(
        &env0,
        &mut p0,
        SplitRequest {
            generation: GEN,
            namespace: "shop".into(),
            keyspace: "orders".into(),
            left_child_id: "p1".into(),
            right_child_id: "p2".into(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: None,
            crash_after: None,
        },
    )
    .await
    .unwrap();
    let p0_manifest = ManifestStore::new(&env0, ManifestScope::new(GEN, "p0").unwrap())
        .unwrap()
        .load()
        .await
        .unwrap()
        .unwrap()
        .manifest
        .unwrap();
    let parent_sst = p0_manifest.levels[0][0].path.clone();

    let (env1, p1) = open_child(&backend, 6302, "p1").await;
    let (env2, p2) = open_child(&backend, 6303, "p2").await;
    let m1 = ManifestStore::new(&env1, ManifestScope::new(GEN, "p1").unwrap()).unwrap();
    let m2 = ManifestStore::new(&env2, ManifestScope::new(GEN, "p2").unwrap()).unwrap();

    while let Some(mut res) = m1.reserve_compaction(p1.owner().head()).await.unwrap() {
        let _ = res.publish().await.unwrap();
    }
    let mut gc = GarbageCollector::new(GcConfig::new(GEN)).unwrap();
    let pins = GcPinnedRoots::default();
    let _ = gc.sweep(&env0, &pins).await.unwrap();
    backend.world_clock().advance(DEFAULT_GC_GRACE);
    let _ = gc.sweep(&env0, &pins).await.unwrap();
    assert!(env0.primary_store().head(&parent_sst).await.is_ok());

    while let Some(mut res) = m2.reserve_compaction(p2.owner().head()).await.unwrap() {
        let _ = res.publish().await.unwrap();
    }
    let m1_after = m1.load().await.unwrap().unwrap().manifest.unwrap();
    let m2_after = m2.load().await.unwrap().unwrap().manifest.unwrap();
    assert!(m1_after.inherited_partitions.is_empty());
    assert!(m2_after.inherited_partitions.is_empty());
}

#[tokio::test]
async fn graceful_handoff_round_trip_under_writes_preserves_linearizability() {
    let mut cluster = SimCluster::new(6400, Redundancy::MultiZone);
    let pid = "p-rt";
    let n1 = cluster
        .add_node("node-1", "az-a", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1;
    let n2 = cluster
        .add_node("node-2", "az-b", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1;
    let r1 = Arc::new(
        ReplicaState::open(pid, n1.log_device().unwrap())
            .await
            .unwrap(),
    );
    let r2 = Arc::new(
        ReplicaState::open(pid, n2.log_device().unwrap())
            .await
            .unwrap(),
    );
    cluster.network().set_handler(
        "node-1",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r1),
            log: Arc::clone(n1.sim_log().unwrap()),
        }),
    );
    cluster.network().set_handler(
        "node-2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: Arc::clone(n2.sim_log().unwrap()),
        }),
    );

    let head = PartitionHead::initial(
        pid,
        "node-1",
        BTreeSet::from(["node-1".into(), "node-2".into()]),
        1,
    )
    .unwrap();
    let tok = create_head(n1.primary_store(), &head).await.unwrap();
    let mut s1 = PartitionDocumentStore::open_and_activate(
        PartitionOwner::new("node-1", head, tok, Arc::clone(&r1)).unwrap(),
        &n1,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    put_doc(&n1, &mut s1, enc(&["k", "1"]), &b"{\"e\":1}"[..], None).await;

    let h12 = execute_graceful_handoff(
        &n1,
        s1.owner_mut(),
        "node-2",
        DEFAULT_HANDOFF_CATCHUP_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(h12.new_epoch, Epoch(2));

    let (head2, tok2) = load_head(n2.primary_store(), pid).await.unwrap();
    let mut s2 = PartitionDocumentStore::open_and_activate(
        PartitionOwner::new("node-2", head2, tok2, Arc::clone(&r2)).unwrap(),
        &n2,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    put_doc(&n2, &mut s2, enc(&["k", "2"]), &b"{\"e\":2}"[..], None).await;

    let h21 = execute_graceful_handoff(
        &n2,
        s2.owner_mut(),
        "node-1",
        DEFAULT_HANDOFF_CATCHUP_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(h21.new_epoch, Epoch(3));

    let (head3, tok3) = load_head(n1.primary_store(), pid).await.unwrap();
    let mut s3 = PartitionDocumentStore::open_and_activate(
        PartitionOwner::new("node-1", head3, tok3, r1).unwrap(),
        &n1,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    put_doc(&n1, &mut s3, enc(&["k", "3"]), &b"{\"e\":3}"[..], None).await;

    let docs = s3
        .scan_linearizable(&n1, &ScanRequest::default())
        .await
        .unwrap()
        .documents;
    assert_eq!(docs.len(), 3);
}
