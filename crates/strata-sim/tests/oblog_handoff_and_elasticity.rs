//! Deterministic simulation tests for zero-fence stateless handoff (`execute_stateless_handoff`)
//! and QPS-triggered auto-split policy (`AutoSplitPolicy` / `should_auto_split`).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind, create_keyspace_catalog,
    load_latest_routing,
};
use strata_node::coord::NodeCapabilities;
use strata_node::coord::{LivenessRenewer, PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind, DocumentExpiry};
use strata_node::oblog::{
    OblogConfig, OblogMemoryPolicy, OblogOwner, execute_stateless_handoff, takeover_oblog_partition,
};
use strata_node::ops::{
    AutoSplitPolicy, AutoSplitTrigger, DiscoveredPeer, PartitionLoad,
    plan_rebalance_with_replica_constraint, should_auto_split,
};
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_sim::{SimEnv, SimObjectStore};
use strata_substrate::{Clock, Env, LogPosition, Redundancy};

const GEN: NonZeroU64 = NonZeroU64::MIN;
const PART_A: &str = "0000000000000001";
const PART_B: &str = "0000000000000002";

fn start_clock_driver(
    store: &Arc<SimObjectStore>,
) -> (Arc<AtomicBool>, tokio::task::JoinHandle<()>) {
    let driver_store = Arc::clone(store);
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let handle = tokio::spawn(async move {
        while !flag.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            driver_store
                .world_clock()
                .advance(Duration::from_millis(30));
            tokio::task::yield_now().await;
        }
    });
    (stop, handle)
}

async fn stop_clock_driver(stop: Arc<AtomicBool>, handle: tokio::task::JoinHandle<()>) {
    stop.store(true, Ordering::SeqCst);
    let _ = handle.await;
}

fn encode_key(tenant: &str, id: &str) -> Bytes {
    encode_tuple(&[
        KeyElement::String(tenant.to_owned()),
        KeyElement::String(id.to_owned()),
    ])
    .unwrap()
}

fn put_payload(key: Bytes, json: &str, now_us: i64) -> Bytes {
    DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations: vec![CommittedMutation::Put {
            key,
            new_json: Bytes::from(json.as_bytes().to_vec()),
            previous: None,
            expiry: DocumentExpiry::default(),
        }],
    }
    .encode()
    .unwrap()
}

fn fast_cfg() -> OblogConfig {
    OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    }
}

async fn create_catalog_for(env: &SimEnv, ks: &str, partition_id: &str, owner: &str) {
    create_keyspace_catalog(
        env,
        CreateKeyspaceParams {
            generation: GEN,
            namespace: "default".into(),
            keyspace: ks.into(),
            tier_profile: TierProfile::Object,
            retention_class: RetentionClass::Standard,
            key_levels: vec![
                KeyLevelDef {
                    name: "tenant".into(),
                    level_type: KeyLevelKind::String,
                },
                KeyLevelDef {
                    name: "id".into(),
                    level_type: KeyLevelKind::String,
                },
            ],
            group_depth: 1,
            default_ttl_s: None,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            indexes: Vec::new(),
            initial_partition_id: partition_id.into(),
            owner_node_id: owner.into(),
            replica_node_ids: vec![owner.into()],
            if_not_exists: true,
        },
    )
    .await
    .unwrap();
}

async fn open_multiplexed_owner(
    env: &SimEnv,
    node_id: &str,
    inc: NonZeroU64,
    partition_id: &str,
    nonce: u64,
    handle: strata_node::archive::UploadHandle,
) -> OblogOwner {
    let head = PartitionHead::initial_stateless(
        partition_id,
        node_id,
        inc,
        TierProfile::Object,
        RetentionClass::Standard,
        Vec::new(),
        nonce,
    )
    .unwrap();
    let tok = create_head(env.primary_store(), &head).await.unwrap();
    let mut owner = OblogOwner::new(node_id, inc, head, tok, handle, Vec::new()).unwrap();
    owner.activate(env).await.unwrap();
    owner
}

#[tokio::test]
async fn zero_fence_stateless_handoff_preserves_sibling_canonical_stream() {
    let store = Arc::new(SimObjectStore::new(3201, Redundancy::MultiZone));
    let inc1 = NonZeroU64::new(3).unwrap();
    let inc2 = NonZeroU64::new(7).unwrap();
    let env1 =
        Arc::new(SimEnv::for_node("n1", "az-a", 3202, &store, false).with_boot_incarnation(inc1));
    let env2 =
        Arc::new(SimEnv::for_node("n2", "az-b", 3203, &store, false).with_boot_incarnation(inc2));
    LivenessRenewer::new("n1", "az-a", "http://127.0.0.1:7001", inc1.get())
        .unwrap()
        .renew(env1.as_ref())
        .await
        .unwrap();
    LivenessRenewer::new("n2", "az-b", "http://127.0.0.1:7002", inc2.get())
        .unwrap()
        .renew(env2.as_ref())
        .await
        .unwrap();

    let (stop, clk) = start_clock_driver(&store);

    // Multiplex TWO canonical partitions onto ONE shared node-wide uploader stream on n1.
    let (h1, u1) = fast_cfg()
        .spawn_uploader(Arc::clone(&env1), GEN, "n1", inc1, None)
        .unwrap();
    let t1 = tokio::spawn(async move {
        let _ = u1.run().await;
    });

    create_catalog_for(env1.as_ref(), "ks_a", PART_A, "n1").await;
    create_catalog_for(env1.as_ref(), "ks_b", PART_B, "n1").await;

    let mut owner_a =
        open_multiplexed_owner(env1.as_ref(), "n1", inc1, PART_A, 10, h1.clone()).await;
    let mut owner_b = open_multiplexed_owner(env1.as_ref(), "n1", inc1, PART_B, 11, h1).await;

    let now_us = i64::try_from(env1.clock().wall().0).unwrap();
    let ka1 = encode_key("t1", "a1");
    let ka2 = encode_key("t2", "a2");
    let kb1 = encode_key("t1", "b1");
    owner_a
        .commit_batch(
            env1.as_ref(),
            vec![
                put_payload(ka1.clone(), r#"{"v":"a1"}"#, now_us),
                put_payload(ka2.clone(), r#"{"v":"a2"}"#, now_us + 1),
            ],
        )
        .await
        .unwrap();
    owner_b
        .commit_batch(
            env1.as_ref(),
            vec![put_payload(kb1.clone(), r#"{"v":"b1"}"#, now_us + 2)],
        )
        .await
        .unwrap();

    // Hand off PART_A to n2 (at inc2) with ZERO STFN fence on n1's shared canonical stream.
    let outcome = execute_stateless_handoff(
        env1.as_ref(),
        &mut owner_a,
        "n2",
        inc2,
        Some((GEN, "default", "ks_a")),
    )
    .await
    .unwrap();
    assert_eq!(outcome.from_owner, "n1");
    assert_eq!(outcome.to_owner, "n2");
    assert!(outcome.folded_manifest_version.is_some());
    assert_eq!(outcome.routing_version, Some(2));
    assert!(owner_a.is_stepped_down());

    let (routing_a, _) = load_latest_routing(env2.primary_store(), GEN, "default", "ks_a")
        .await
        .unwrap();
    assert_eq!(routing_a.version.get(), 2);
    assert_eq!(routing_a.partitions[0].owner, "n2");
    assert_eq!(routing_a.partitions[0].epoch, outcome.new_epoch);

    let ka3 = verify_n2_fast_adoption(&env1, &env2, inc2, &mut owner_b, now_us, &ka1).await;
    verify_n3_later_takeover_no_n1_fence(&store, &env1, &mut owner_b, now_us, &ka1, &ka3).await;

    t1.abort();
    stop_clock_driver(stop, clk).await;
}

async fn verify_n2_fast_adoption(
    env1: &Arc<SimEnv>,
    env2: &Arc<SimEnv>,
    inc2: NonZeroU64,
    owner_b: &mut OblogOwner,
    now_us: i64,
    ka1: &Bytes,
) -> Bytes {
    let (h2, u2) = fast_cfg()
        .spawn_uploader(Arc::clone(env2), GEN, "n2", inc2, None)
        .unwrap();
    let t2 = tokio::spawn(async move {
        let _ = u2.run().await;
    });
    let (loaded_head_a, loaded_tok_a) = load_head(env2.primary_store(), PART_A).await.unwrap();
    assert_eq!(loaded_head_a.owner, "n2");
    assert_eq!(loaded_head_a.owner_node_epoch, inc2.get());
    assert!(!loaded_head_a.activated);
    let mstore =
        ManifestStore::new(env2.as_ref(), ManifestScope::new(GEN, PART_A).unwrap()).unwrap();
    let msnap = mstore
        .load()
        .await
        .unwrap()
        .expect("folded manifest present");
    let base_pos = msnap
        .manifest
        .as_ref()
        .map_or(LogPosition(0), |m| m.applied_position);
    let mut owner_a2 = OblogOwner::new_with_base(
        "n2",
        inc2,
        loaded_head_a,
        loaded_tok_a,
        h2,
        Vec::new(),
        msnap.manifest.is_some(),
        base_pos,
        OblogMemoryPolicy::default(),
    )
    .unwrap();
    owner_a2.activate(env2.as_ref()).await.unwrap();
    assert!(owner_a2.has_sst_base());

    let fetched_a1 = owner_a2
        .get_document_merged(env2.as_ref(), ka1)
        .await
        .unwrap()
        .expect("a1 readable on n2 from folded SST");
    assert!(
        std::str::from_utf8(&fetched_a1.json)
            .unwrap()
            .contains("a1")
    );
    let ka3 = encode_key("t3", "a3");
    owner_a2
        .commit_batch(
            env2.as_ref(),
            vec![put_payload(ka3.clone(), r#"{"v":"a3"}"#, now_us + 10)],
        )
        .await
        .unwrap();

    // Critical invariant: n1's sibling canonical partition PART_B on the SAME shared stream
    // MUST continue committing cleanly with zero STFN fence errors!
    let kb2 = encode_key("t2", "b2");
    owner_b
        .commit_batch(
            env1.as_ref(),
            vec![put_payload(kb2.clone(), r#"{"v":"b2"}"#, now_us + 20)],
        )
        .await
        .unwrap();
    let fetched_sibling = owner_b
        .get_document_merged(env1.as_ref(), &kb2)
        .await
        .unwrap()
        .expect("sibling partition b2 committed cleanly");
    assert!(
        std::str::from_utf8(&fetched_sibling.json)
            .unwrap()
            .contains("b2")
    );
    t2.abort();
    ka3
}

async fn verify_n3_later_takeover_no_n1_fence(
    store: &Arc<SimObjectStore>,
    env1: &Arc<SimEnv>,
    owner_b: &mut OblogOwner,
    now_us: i64,
    ka1: &Bytes,
    ka3: &Bytes,
) {
    // Critical invariant (C2 regression): even if n2 later crashes and n3 runs involuntary
    // takeover_oblog_partition on PART_A, n3 MUST NOT place an STFN fence on live n1's shared
    // canonical stream (because n1's epoch 1 is <= folded_handoff_epoch).
    let inc3 = NonZeroU64::new(9).unwrap();
    let env3 =
        Arc::new(SimEnv::for_node("n3", "az-c", 3204, store, false).with_boot_incarnation(inc3));
    LivenessRenewer::new("n3", "az-c", "http://127.0.0.1:7003", inc3.get())
        .unwrap()
        .renew(env3.as_ref())
        .await
        .unwrap();
    let (h3, u3) = fast_cfg()
        .spawn_uploader(Arc::clone(&env3), GEN, "n3", inc3, None)
        .unwrap();
    let t3 = tokio::spawn(async move {
        let _ = u3.run().await;
    });
    let (mut owner_a3, takeover_out) =
        takeover_oblog_partition(env3.as_ref(), "n3", inc3, PART_A, h3)
            .await
            .unwrap();
    assert!(
        takeover_out
            .fences_placed
            .iter()
            .all(|(path, _)| !path.as_str().contains("/n1/")),
        "takeover must not STFN-fence live former owner n1's shared canonical stream"
    );
    for (k, expected) in [(ka1, "a1"), (ka3, "a3")] {
        let got = owner_a3
            .get_document_merged(env3.as_ref(), k)
            .await
            .unwrap()
            .expect("doc survives handoff + later takeover");
        assert!(std::str::from_utf8(&got.json).unwrap().contains(expected));
    }
    let kb3 = encode_key("t3", "b3");
    owner_b
        .commit_batch(
            env1.as_ref(),
            vec![put_payload(kb3.clone(), r#"{"v":"b3"}"#, now_us + 30)],
        )
        .await
        .unwrap();
    assert!(
        owner_b
            .get_document_merged(env1.as_ref(), &kb3)
            .await
            .unwrap()
            .is_some()
    );
    t3.abort();
}

#[test]
fn replica_constrained_rebalance_avoids_non_replica_starvation() {
    let peers: Vec<DiscoveredPeer> = ["n1", "n2", "n3"]
        .into_iter()
        .map(|id| DiscoveredPeer {
            node_id: id.into(),
            zone: "az-a".into(),
            advertise_addr: format!("http://{id}:7000"),
            incarnation: 1,
            capabilities: NodeCapabilities::default(),
            live: true,
            owned_partitions: 0,
            heartbeat_seq: 1,
        })
        .collect();
    // n1 owns 3 partitions replicated on {n1, n2}; n3 is idlest (0) but holds no replicas;
    // n2 holds 1 partition -> gap(n1=3, n2=1) == 2 >= delta.
    let loads = vec![
        PartitionLoad {
            partition_id: "p1".into(),
            owner: "n1".into(),
            replicas: BTreeSet::from(["n1".into(), "n2".into()]),
            ..PartitionLoad::default()
        },
        PartitionLoad {
            partition_id: "p2".into(),
            owner: "n1".into(),
            replicas: BTreeSet::from(["n1".into(), "n2".into()]),
            ..PartitionLoad::default()
        },
        PartitionLoad {
            partition_id: "p3".into(),
            owner: "n1".into(),
            replicas: BTreeSet::from(["n1".into(), "n2".into()]),
            ..PartitionLoad::default()
        },
        PartitionLoad {
            partition_id: "p4".into(),
            owner: "n2".into(),
            replicas: BTreeSet::from(["n2".into(), "n3".into()]),
            ..PartitionLoad::default()
        },
    ];
    let plan = plan_rebalance_with_replica_constraint(&peers, &loads, 2, true)
        .expect("must pick valid replica-bearing target n2 instead of starving on n3");
    assert_eq!(plan.from_owner, "n1");
    assert_eq!(plan.to_owner, "n2");
}

#[test]
fn auto_split_policy_write_qps_sustained_and_cooldown() {
    let policy = AutoSplitPolicy {
        max_partition_bytes: 100 * 1024 * 1024,
        max_sst_count: 100,
        max_write_qps: 500,
        min_hot_duration_ms: 10_000,
        cooldown_ms: 30_000,
    };
    let mut load = PartitionLoad {
        partition_id: PART_A.into(),
        owner: "n1".into(),
        replicas: BTreeSet::from(["n1".into()]),
        live_bytes: 1024,
        sst_count: 1,
        write_qps: 499,
        sustained_hot_ms: 20_000,
        last_split_at_ms: 0,
    };
    assert_eq!(should_auto_split(&load, &policy, 100_000), None);

    load.write_qps = 500;
    load.sustained_hot_ms = 9_999;
    assert_eq!(should_auto_split(&load, &policy, 100_000), None);

    load.sustained_hot_ms = 10_000;
    assert_eq!(
        should_auto_split(&load, &policy, 100_000),
        Some(AutoSplitTrigger::WriteQps)
    );

    // Cooldown suppresses repeated splits even while hot.
    load.last_split_at_ms = 85_000;
    assert_eq!(should_auto_split(&load, &policy, 100_000), None);
    assert_eq!(
        should_auto_split(&load, &policy, 115_000),
        Some(AutoSplitTrigger::WriteQps)
    );
}
