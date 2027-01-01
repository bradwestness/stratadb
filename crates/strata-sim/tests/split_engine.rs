//! Deterministic tests for the metadata-only `Split` engine (`I7`):
//! - group-aligned `choose_split_key`
//! - zero-copy inherited child v1 manifests with strict sibling key isolation
//! - child writes at `parent_epoch + 1` overriding inherited parent records + subsequent fold
//! - pre-`Seal` crash clean abort and post-`Seal` idempotent roll-forward.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_keys::{KeyElement, decode_tuple, encode_tuple};
use strata_node::TierProfile;
use strata_node::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind, create_keyspace_catalog,
    load_latest_routing,
};
use strata_node::coord::{PartitionHead, PartitionState, RetentionClass, create_head, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore, PutRequest, ScanRequest};
use strata_node::repl::{LogRecord, PartitionOwner, ReplicaState};
use strata_node::split::{
    RollForwardPlan, SplitCrashPoint, SplitError, SplitRequest, abort_unsealed_split,
    choose_split_key, execute_metadata_only_split, find_seal_record, roll_forward_split,
};
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{Env, Redundancy, SharedPrimaryStore};

const GEN: NonZeroU64 = NonZeroU64::MIN;
const OWNER: &str = "owner-a";
const PARENT_PID: &str = "p0";
const LEFT_PID: &str = "p0_l";
const RIGHT_PID: &str = "p0_r";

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

async fn setup_parent(
    seed: u64,
) -> (
    Arc<SimObjectStore>,
    PartitionEnv,
    PartitionDocumentStore,
    BTreeMap<Bytes, Bytes>,
) {
    let backend = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let env = PartitionEnv::open(&backend, seed + 1, PARENT_PID);

    let _ = create_keyspace_catalog(
        &env,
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
                    name: "order".to_owned(),
                    level_type: KeyLevelKind::String,
                },
            ],
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            default_ttl_s: None,
            indexes: Vec::new(),
            initial_partition_id: PARENT_PID.to_owned(),
            owner_node_id: OWNER.to_owned(),
            replica_node_ids: vec![OWNER.to_owned()],
            if_not_exists: false,
        },
    )
    .await
    .expect("create catalog");

    let head = PartitionHead::initial(PARENT_PID, OWNER, BTreeSet::from([OWNER.into()]), 1)
        .expect("init parent head");
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(PARENT_PID, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let mut docs =
        PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();

    let mut oracle = BTreeMap::new();
    for tenant in ["t1", "t2", "t3", "t4"] {
        for ord in ["o1", "o2", "o3"] {
            let k = enc(&[tenant, ord]);
            let v = Bytes::from(format!(r#"{{"tenant":"{tenant}","ord":"{ord}"}}"#));
            docs.put(
                &env,
                PutRequest {
                    key: k.clone(),
                    json: v.clone(),
                    ..PutRequest::default()
                },
            )
            .await
            .unwrap();
            oracle.insert(k, v);
        }
    }
    (backend, env, docs, oracle)
}

async fn open_child_store(
    backend: &Arc<SimObjectStore>,
    seed: u64,
    child_pid: &str,
) -> (PartitionEnv, PartitionDocumentStore) {
    let child_env = PartitionEnv::open(backend, seed, child_pid);
    let (head, token) = load_head(child_env.primary_store(), child_pid)
        .await
        .expect("load child head");
    let replica = Arc::new(
        ReplicaState::open(child_pid, child_env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    owner.recover_and_activate(&child_env).await.unwrap();
    let store = PartitionDocumentStore::open_recovered_with_overlay(
        owner,
        &child_env,
        DocStoreConfig::default(),
    )
    .await
    .expect("open child with zero-copy inherited SST base");
    (child_env, store)
}

#[test]
fn choose_split_key_never_cuts_inside_transaction_group() {
    let entries = vec![
        (enc(&["t1", "a"]), 10),
        (enc(&["t1", "b"]), 10),
        (enc(&["t1", "c"]), 10),
        (enc(&["t2", "a"]), 30),
    ];
    let split = choose_split_key(&entries, Some(1)).expect("split between t1 and t2");
    assert_eq!(decode_tuple(&split).unwrap().0, vec![KeyElement::str("t2")]);

    let single_group = vec![(enc(&["t1", "a"]), 10), (enc(&["t1", "b"]), 10)];
    assert!(matches!(
        choose_split_key(&single_group, Some(1)),
        Err(SplitError::NoValidSplitKey(_))
    ));
}

fn split_req(crash_after: Option<SplitCrashPoint>) -> SplitRequest {
    SplitRequest {
        generation: GEN,
        namespace: "shop".to_owned(),
        keyspace: "orders".to_owned(),
        left_child_id: LEFT_PID.to_owned(),
        right_child_id: RIGHT_PID.to_owned(),
        group_depth: Some(1),
        explicit_split_key: None,
        right_child_owner: None,
        crash_after,
    }
}

#[tokio::test]
async fn metadata_only_split_inherits_sst_zero_copy_isolates_children_and_accepts_writes() {
    let (backend, env, mut parent, oracle) = setup_parent(4100).await;
    let outcome = execute_metadata_only_split(&env, &mut parent, split_req(None))
        .await
        .expect("execute split");

    assert_eq!(parent.owner().head().state, PartitionState::Split);
    assert!(parent.owner().is_stepped_down());
    let seal = find_seal_record(parent.owner().local_replica())
        .await
        .unwrap();
    assert!(matches!(seal, Some((_, LogRecord::Seal { .. }))));

    let (routing, _) = load_latest_routing(env.primary_store(), GEN, "shop", "orders")
        .await
        .unwrap();
    assert_eq!(routing.version.get(), 2);
    assert_eq!(routing.version, outcome.routing_version);

    let left_manifest = ManifestStore::new(&env, ManifestScope::new(GEN, LEFT_PID).unwrap())
        .unwrap()
        .load()
        .await
        .unwrap()
        .unwrap()
        .manifest
        .unwrap();
    assert!(left_manifest.inherited_partitions.contains(PARENT_PID));
    assert!(
        left_manifest
            .levels
            .iter()
            .flatten()
            .all(|t| t.source_partition_id == PARENT_PID)
    );

    let (left_env, mut left_store) = open_child_store(&backend, 4110, LEFT_PID).await;
    let (right_env, mut right_store) = open_child_store(&backend, 4111, RIGHT_PID).await;

    let left_docs = left_store
        .scan_linearizable(&left_env, &ScanRequest::default())
        .await
        .unwrap()
        .documents;
    let right_docs = right_store
        .scan_linearizable(&right_env, &ScanRequest::default())
        .await
        .unwrap()
        .documents;

    let mut combined = BTreeMap::new();
    for doc in left_docs {
        assert!(doc.key < outcome.split_key, "left leaked right key");
        assert!(combined.insert(doc.key, doc.json).is_none());
    }
    for doc in right_docs {
        assert!(doc.key >= outcome.split_key, "right leaked left key");
        assert!(combined.insert(doc.key, doc.json).is_none());
    }
    assert_eq!(combined, oracle);

    let right_only_key = enc(&["t4", "o1"]);
    assert!(
        left_store
            .capture_get(&left_env, &right_only_key)
            .await
            .unwrap()
            .resolve()
            .await
            .unwrap()
            .is_none()
    );

    let updated_json = Bytes::from_static(br#"{"updated_on_child":true}"#);
    right_store
        .put(
            &right_env,
            PutRequest {
                key: right_only_key.clone(),
                json: updated_json.clone(),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    let _ = right_store
        .capture_fold()
        .unwrap()
        .publish(&right_env)
        .await
        .unwrap()
        .unwrap();
    let got = right_store
        .capture_get(&right_env, &right_only_key)
        .await
        .unwrap()
        .resolve()
        .await
        .unwrap()
        .expect("updated doc visible");
    assert_eq!(got.json, updated_json);
    assert_eq!(got.version.epoch, outcome.child_epoch);
}

#[tokio::test]
async fn pre_seal_crash_aborts_cleanly_and_post_seal_crash_rolls_forward_idempotently() {
    let (_b1, env1, mut parent1, _) = setup_parent(4101).await;
    let err = execute_metadata_only_split(
        &env1,
        &mut parent1,
        split_req(Some(SplitCrashPoint::AfterSplitIntentBeforeSeal)),
    )
    .await;
    assert!(matches!(err, Err(SplitError::AbortedBeforeSeal)));
    assert!(
        find_seal_record(parent1.owner().local_replica())
            .await
            .unwrap()
            .is_none()
    );
    let cleaned = abort_unsealed_split(&env1, PARENT_PID).await.unwrap();
    assert_eq!(cleaned.state, PartitionState::Active);
    assert!(cleaned.split_intent.is_none());

    let (b2, env2, mut parent2, oracle) = setup_parent(4102).await;
    let crash = execute_metadata_only_split(
        &env2,
        &mut parent2,
        split_req(Some(SplitCrashPoint::AfterLeftChildManifest)),
    )
    .await;
    assert!(crash.is_err());

    let (seal_pos, seal_rec) = find_seal_record(parent2.owner().local_replica())
        .await
        .unwrap()
        .expect("Seal must be committed in parent log");
    let LogRecord::Seal {
        split_key,
        left_child_id,
        right_child_id,
    } = seal_rec
    else {
        panic!("expected Seal");
    };
    let (p_head, _) = load_head(env2.primary_store(), PARENT_PID).await.unwrap();
    let intent = p_head.split_intent.as_ref().expect("sealed intent");
    let plan = RollForwardPlan {
        generation: GEN,
        namespace: "shop".to_owned(),
        keyspace: "orders".to_owned(),
        parent_partition_id: p_head.partition_id,
        parent_epoch: p_head.epoch,
        parent_range: p_head.range.unwrap_or(strata_node::coord::KeyRangeHex {
            min_key_hex: String::new(),
            max_key_hex: String::new(),
        }),
        parent_replicas: p_head.replicas,
        parent_owner: p_head.owner.clone(),
        right_child_owner: p_head.owner,
        tier_profile: p_head.tier_profile,
        retention_class: p_head.retention_class,
        split_key,
        left_child_id,
        right_child_id,
        seal_position: seal_pos,
        target_routing_version: intent.target_routing_version,
    };

    let out1 = roll_forward_split(&env2, &plan)
        .await
        .expect("roll forward 1");
    let out2 = roll_forward_split(&env2, &plan)
        .await
        .expect("roll forward 2");
    assert_eq!(out1.routing_version, out2.routing_version);

    let (left_env, mut left_store) = open_child_store(&b2, 4120, LEFT_PID).await;
    let (right_env, mut right_store) = open_child_store(&b2, 4121, RIGHT_PID).await;
    let total = left_store
        .scan_linearizable(&left_env, &ScanRequest::default())
        .await
        .unwrap()
        .documents
        .len()
        + right_store
            .scan_linearizable(&right_env, &ScanRequest::default())
            .await
            .unwrap()
            .documents
            .len();
    assert_eq!(total, oracle.len());
}
