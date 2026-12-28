//! Shared deterministic test harness and `I7` partitioning checker for `partition_split` tests.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind, create_keyspace_catalog,
};
use strata_node::coord::{PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore, PutRequest, WriteExpiry};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_sim::{
    InvariantId, InvariantViolation, NodeObjectStore, PeerHandler, PeerResponseFuture, SimClock,
    SimEnv, SimLogDevice, SimObjectStore, SimTransport,
};
use strata_substrate::{Env, SharedPrimaryStore};

pub const GEN: NonZeroU64 = NonZeroU64::MIN;
pub const OWNER: &str = "owner-a";

pub struct PartitionEnv {
    sim: SimEnv,
    partition: String,
}

impl PartitionEnv {
    pub fn open(backend: &Arc<SimObjectStore>, seed: u64, partition: &str) -> Self {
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

pub struct ReplicaRpcHandler {
    pub replica: Arc<ReplicaState>,
    pub log: Arc<SimLogDevice>,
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

pub fn enc(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts
        .iter()
        .map(|s| KeyElement::String((*s).to_owned()))
        .collect();
    encode_tuple(&elems).expect("encode tuple")
}

pub fn two_level_schema() -> Vec<KeyLevelDef> {
    vec![
        KeyLevelDef {
            name: "tenant".into(),
            level_type: KeyLevelKind::String,
        },
        KeyLevelDef {
            name: "id".into(),
            level_type: KeyLevelKind::String,
        },
    ]
}

pub async fn put_doc<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
    key: Bytes,
    json: impl Into<Bytes>,
    ttl_s: Option<u32>,
) {
    store
        .put(
            env,
            PutRequest {
                key,
                json: json.into(),
                expiry: ttl_s.map(WriteExpiry::TtlSeconds),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
}

pub async fn bootstrap_keyspace(
    backend: &Arc<SimObjectStore>,
    seed: u64,
    levels: Vec<KeyLevelDef>,
    group_depth: u32,
) -> (PartitionEnv, PartitionDocumentStore) {
    let env0 = PartitionEnv::open(backend, seed, "p0");
    let _ = create_keyspace_catalog(
        &env0,
        CreateKeyspaceParams {
            generation: GEN,
            namespace: "shop".to_owned(),
            keyspace: "orders".to_owned(),
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::default(),
            key_levels: levels,
            group_depth,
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
    let store = PartitionDocumentStore::open_and_activate(owner, &env0, DocStoreConfig::default())
        .await
        .unwrap();
    (env0, store)
}

pub async fn open_child(
    backend: &Arc<SimObjectStore>,
    seed: u64,
    pid: &str,
) -> (PartitionEnv, PartitionDocumentStore) {
    let env = PartitionEnv::open(backend, seed, pid);
    let (head, token) = load_head(env.primary_store(), pid).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(pid, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    owner.recover_and_activate(&env).await.unwrap();
    let store =
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    (env, store)
}

pub fn check_i7_partitioning(
    expected: &BTreeMap<Bytes, Bytes>,
    left: &BTreeMap<Bytes, Bytes>,
    right: &BTreeMap<Bytes, Bytes>,
    split_key: &[u8],
) -> Result<(), InvariantViolation> {
    if left.keys().any(|k| k.as_ref() >= split_key) {
        return Err(InvariantViolation::new(
            InvariantId::I7,
            "left child returned key >= split_key",
        ));
    }
    if right.keys().any(|k| k.as_ref() < split_key) {
        return Err(InvariantViolation::new(
            InvariantId::I7,
            "right child returned key < split_key",
        ));
    }
    let mut union = BTreeMap::new();
    for (k, v) in left.iter().chain(right.iter()) {
        if union.insert(k.clone(), v.clone()).is_some() {
            return Err(InvariantViolation::new(
                InvariantId::I7,
                "duplicate key present in both split children",
            ));
        }
    }
    if &union != expected {
        return Err(InvariantViolation::new(
            InvariantId::I7,
            format!(
                "child union ({}) != parent oracle ({})",
                union.len(),
                expected.len()
            ),
        ));
    }
    Ok(())
}
