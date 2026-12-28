//! Deterministic simulation tests for:
//! 1. Inherited-SST compaction prioritization (fan-out > 2), sibling key stripping, and
//!    post-compaction parent SST GC reclamation (`I7`, `I10`).
//! 2. Graceful partition handoff across an RF=2 replica pair with zero lost writes.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind, create_keyspace_catalog,
    decode_hex,
};
use strata_node::coord::{PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore, PutRequest, ScanRequest};
use strata_node::repl::{
    DEFAULT_HANDOFF_CATCHUP_BUDGET, PartitionOwner, ReplicaState, execute_graceful_handoff,
};
use strata_node::split::{SplitRequest, execute_metadata_only_split};
use strata_node::sst::gc::{DEFAULT_GC_GRACE, GarbageCollector, GcConfig, GcPinnedRoots};
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_node::sst::{
    INHERITED_FANOUT_PRIORITY_THRESHOLD, should_prioritize_inherited_compaction,
};
use strata_sim::{
    NodeObjectStore, PeerHandler, PeerResponseFuture, SimClock, SimCluster, SimEnv, SimLogDevice,
    SimObjectStore, SimTransport,
};
use strata_substrate::{DurabilityClass, Env, Epoch, ObjectStore, Redundancy, SharedPrimaryStore};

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

const GEN: NonZeroU64 = NonZeroU64::MIN;
const OWNER: &str = "owner-a";

struct PartitionEnv {
    sim: SimEnv,
    partition: String,
}

impl PartitionEnv {
    fn open(backend: &Arc<SimObjectStore>, seed: u64, partition: &str) -> Self {
        let sim = SimEnv::for_node(OWNER, "az-a", seed, backend, true)
            .with_boot_incarnation(NonZeroU64::MIN);
        Self {
            sim,
            partition: partition.to_owned(),
        }
    }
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

impl SharedPrimaryStore for PartitionEnv {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        Arc::new(self.sim.primary_store().clone())
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        Arc::new(self.sim.clock().clone())
    }
}

fn enc(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts
        .iter()
        .map(|s| KeyElement::String((*s).to_owned()))
        .collect();
    encode_tuple(&elems).expect("encode tuple")
}

async fn reopen_child(env: &PartitionEnv, pid: &str) -> PartitionDocumentStore {
    let (head, token) = load_head(env.primary_store(), pid).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(pid, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    owner.recover_and_activate(env).await.unwrap();
    PartitionDocumentStore::open_recovered_with_overlay(owner, env, DocStoreConfig::default())
        .await
        .unwrap()
}

async fn open_child(
    backend: &Arc<SimObjectStore>,
    seed: u64,
    pid: &str,
) -> (PartitionEnv, PartitionDocumentStore) {
    let env = PartitionEnv::open(backend, seed, pid);
    let docs = reopen_child(&env, pid).await;
    (env, docs)
}

async fn split_once(
    env: &PartitionEnv,
    store: &mut PartitionDocumentStore,
    left: &str,
    right: &str,
) {
    let _ = execute_metadata_only_split(
        env,
        store,
        SplitRequest {
            generation: GEN,
            namespace: "shop".to_owned(),
            keyspace: "orders".to_owned(),
            left_child_id: left.to_owned(),
            right_child_id: right.to_owned(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: None,
            crash_after: None,
        },
    )
    .await
    .expect("split");
}

async fn put_doc<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
    key: Bytes,
    json: impl Into<Bytes>,
) {
    store
        .put(
            env,
            PutRequest {
                key,
                json: json.into(),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
}

async fn bootstrap_p0(backend: &Arc<SimObjectStore>) -> (PartitionEnv, PartitionDocumentStore) {
    let env0 = PartitionEnv::open(backend, 5101, "p0");
    let _ = create_keyspace_catalog(
        &env0,
        CreateKeyspaceParams {
            generation: GEN,
            namespace: "shop".to_owned(),
            keyspace: "orders".to_owned(),
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::default(),
            key_levels: vec![
                KeyLevelDef {
                    name: "tenant".to_owned(),
                    level_type: KeyLevelKind::String,
                },
                KeyLevelDef {
                    name: "id".to_owned(),
                    level_type: KeyLevelKind::String,
                },
            ],
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            default_ttl_s: None,
            indexes: Vec::new(),
            initial_partition_id: "p0".to_owned(),
            owner_node_id: OWNER.to_owned(),
            replica_node_ids: vec![OWNER.to_owned()],
            if_not_exists: false,
        },
    )
    .await
    .unwrap();
    let head = PartitionHead::initial("p0", OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env0.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open("p0", env0.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let mut p0 = PartitionDocumentStore::open_and_activate(owner, &env0, DocStoreConfig::default())
        .await
        .unwrap();
    for idx in 0..16 {
        let t = format!("t{idx:02}");
        put_doc(
            &env0,
            &mut p0,
            enc(&[&t, "d1"]),
            format!(r#"{{"t":"{t}"}}"#),
        )
        .await;
    }
    (env0, p0)
}

#[tokio::test]
async fn cascading_splits_prioritize_inherited_compaction_strip_siblings_and_unlock_gc() {
    let backend = Arc::new(SimObjectStore::new(5100, Redundancy::MultiZone));
    let (env0, mut p0) = bootstrap_p0(&backend).await;

    // 3 cascading splits: p0 -> p1/p2 -> p1a/p1b -> p1a1/p1a2 (writing 1 doc at each level so
    // the grandchild inherits SSTs from 3 distinct ancestor partitions > fanout threshold 2!).
    split_once(&env0, &mut p0, "p1", "p2").await;
    let (env1, mut p1) = open_child(&backend, 5102, "p1").await;
    put_doc(
        &env1,
        &mut p1,
        enc(&["t00", "d2"]),
        &b"{\"from\":\"p1\"}"[..],
    )
    .await;
    split_once(&env1, &mut p1, "p1a", "p1b").await;

    let (env1a, mut p1a) = open_child(&backend, 5103, "p1a").await;
    put_doc(
        &env1a,
        &mut p1a,
        enc(&["t00", "d3"]),
        &b"{\"from\":\"p1a\"}"[..],
    )
    .await;
    split_once(&env1a, &mut p1a, "p1a1", "p1a2").await;

    let (env_leaf, mut leaf) = open_child(&backend, 5104, "p1a1").await;
    let leaf_scope = ManifestScope::new(GEN, "p1a1").unwrap();
    let manifest_store = ManifestStore::new(&env_leaf, leaf_scope).unwrap();
    let before = manifest_store
        .load()
        .await
        .unwrap()
        .unwrap()
        .manifest
        .unwrap();
    assert!(before.inherited_partitions.len() > INHERITED_FANOUT_PRIORITY_THRESHOLD);
    assert!(should_prioritize_inherited_compaction(&before));

    let expected_docs: BTreeMap<Bytes, Bytes> = leaf
        .scan_linearizable(&env_leaf, &ScanRequest::default())
        .await
        .unwrap()
        .documents
        .into_iter()
        .map(|d| (d.key, d.json))
        .collect();

    // Run prioritized compactions until every inherited ancestor SST on p1a1 is rewritten into
    // child-owned SSTs stripped of sibling keys.
    for _ in 0..8 {
        let Some(mut reserved) = manifest_store
            .reserve_compaction(leaf.owner().head())
            .await
            .unwrap()
        else {
            break;
        };
        let _ = reserved.publish().await.unwrap();
    }

    let after = manifest_store
        .load()
        .await
        .unwrap()
        .unwrap()
        .manifest
        .unwrap();
    assert!(
        after.inherited_partitions.is_empty(),
        "all inherited partitions should be rewritten and dropped, remaining: {:?}",
        after.inherited_partitions
    );
    assert!(
        after
            .levels
            .iter()
            .flatten()
            .all(|t| t.source_partition_id == "p1a1")
    );

    drop(leaf);
    verify_stripped_reopen_and_gc(&backend, &env_leaf, &after, &expected_docs).await;
}

async fn verify_stripped_reopen_and_gc(
    backend: &Arc<SimObjectStore>,
    env_leaf: &PartitionEnv,
    after: &strata_node::sst::manifest::SstManifest,
    expected_docs: &BTreeMap<Bytes, Bytes>,
) {
    let kr = after.key_range.as_ref().unwrap();
    let min_bound = decode_hex(&kr.min_key_hex).unwrap();
    let max_bound = decode_hex(&kr.max_key_hex).unwrap();
    for table in after.levels.iter().flatten() {
        assert!(table.min_key.as_ref() >= min_bound.as_ref());
        if !max_bound.is_empty() {
            assert!(table.max_key.as_ref() < max_bound.as_ref());
        }
    }

    let mut leaf_reopened = reopen_child(env_leaf, "p1a1").await;
    let actual_docs: BTreeMap<Bytes, Bytes> = leaf_reopened
        .scan_linearizable(env_leaf, &ScanRequest::default())
        .await
        .unwrap()
        .documents
        .into_iter()
        .map(|d| (d.key, d.json))
        .collect();
    assert_eq!(actual_docs, *expected_docs);

    let mut gc = GarbageCollector::new(GcConfig::new(GEN)).unwrap();
    let pins = GcPinnedRoots::default();
    let _ = gc.sweep(env_leaf, &pins).await.unwrap();
    backend.world_clock().advance(DEFAULT_GC_GRACE);
    let _ = gc.sweep(env_leaf, &pins).await.unwrap();
    for table in after.levels.iter().flatten() {
        assert!(env_leaf.primary_store().head(&table.path).await.is_ok());
    }
}

async fn setup_rf2_handoff(
    pid: &str,
) -> (
    SimCluster,
    SimEnv,
    SimEnv,
    Arc<ReplicaState>,
    PartitionDocumentStore,
) {
    let mut cluster = SimCluster::new(5200, Redundancy::MultiZone);
    let n1_env = cluster
        .add_node("node-1", "az-a", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1;
    let n2_env = cluster
        .add_node("node-2", "az-b", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1;

    let r1 = Arc::new(
        ReplicaState::open(pid, n1_env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let r2 = Arc::new(
        ReplicaState::open(pid, n2_env.log_device().unwrap())
            .await
            .unwrap(),
    );
    cluster.network().set_handler(
        "node-1",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r1),
            log: Arc::clone(n1_env.sim_log().unwrap()),
        }),
    );
    cluster.network().set_handler(
        "node-2",
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&r2),
            log: Arc::clone(n2_env.sim_log().unwrap()),
        }),
    );

    let head = PartitionHead::initial(
        pid,
        "node-1",
        BTreeSet::from(["node-1".to_owned(), "node-2".to_owned()]),
        1,
    )
    .unwrap();
    let token = create_head(n1_env.primary_store(), &head).await.unwrap();
    let owner1 = PartitionOwner::new("node-1", head, token, r1).unwrap();
    let store1 =
        PartitionDocumentStore::open_and_activate(owner1, &n1_env, DocStoreConfig::default())
            .await
            .unwrap();
    (cluster, n1_env, n2_env, r2, store1)
}

#[tokio::test]
async fn graceful_partition_handoff_transfers_ownership_with_zero_lost_writes() {
    let pid = "p-handoff";
    let (_cluster, n1_env, n2_env, r2, mut store1) = setup_rf2_handoff(pid).await;

    for i in 0..5 {
        put_doc(
            &n1_env,
            &mut store1,
            enc(&["k", &format!("{i}")]),
            format!(r#"{{"i":{i}}}"#),
        )
        .await;
    }

    let outcome = execute_graceful_handoff(
        &n1_env,
        store1.owner_mut(),
        "node-2",
        DEFAULT_HANDOFF_CATCHUP_BUDGET,
    )
    .await
    .expect("graceful handoff");
    assert_eq!(outcome.previous_owner, "node-1");
    assert_eq!(outcome.target_owner, "node-2");
    assert_eq!(outcome.new_epoch, Epoch(2));
    assert!(store1.owner().is_stepped_down());

    let (h2, t2) = load_head(n2_env.primary_store(), pid).await.unwrap();
    assert_eq!(h2.owner, "node-2");
    assert_eq!(h2.epoch, Epoch(2));
    let owner2 = PartitionOwner::new("node-2", h2, t2, r2).unwrap();
    let mut store2 =
        PartitionDocumentStore::open_and_activate(owner2, &n2_env, DocStoreConfig::default())
            .await
            .unwrap();

    let page = store2
        .scan_linearizable(&n2_env, &ScanRequest::default())
        .await
        .unwrap();
    assert_eq!(page.documents.len(), 5);

    put_doc(
        &n2_env,
        &mut store2,
        enc(&["k", "after_handoff"]),
        &b"{\"owner\":\"node-2\"}"[..],
    )
    .await;
    assert_eq!(
        store2
            .scan_linearizable(&n2_env, &ScanRequest::default())
            .await
            .unwrap()
            .documents
            .len(),
        6
    );
}
