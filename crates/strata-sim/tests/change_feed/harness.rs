//! Shared deterministic simulation harness for Phase 4 change-feed (`I8`) verification.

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
use strata_node::feed::{FeedChangeKind, FeedItem};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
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

pub fn enc(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts
        .iter()
        .map(|s| KeyElement::String((*s).to_owned()))
        .collect();
    encode_tuple(&elems).expect("encode tuple")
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

pub async fn open_grouped_partition(
    backend: &Arc<SimObjectStore>,
    seed: u64,
    pid: &str,
) -> (PartitionEnv, PartitionDocumentStore) {
    let env = PartitionEnv::open(backend, seed, pid);
    let head = PartitionHead::initial(pid, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(pid, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let store = PartitionDocumentStore::open_and_activate(
        owner,
        &env,
        DocStoreConfig {
            group_depth: Some(1),
            ..DocStoreConfig::default()
        },
    )
    .await
    .unwrap();
    (env, store)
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

pub async fn split_p0(env: &PartitionEnv, store: &mut PartitionDocumentStore) {
    let _ = strata_node::split::execute_metadata_only_split(
        env,
        store,
        strata_node::split::SplitRequest {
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
}

pub fn apply_feed_item(view: &mut BTreeMap<Bytes, Bytes>, item: &FeedItem) {
    if let FeedItem::Change(ch) = item {
        match &ch.kind {
            FeedChangeKind::Upsert { new_json, .. } => {
                view.insert(ch.key.clone(), new_json.clone());
            }
            FeedChangeKind::Delete { .. } => {
                view.remove(&ch.key);
            }
        }
    }
}

pub async fn scan_to_map(
    env: &PartitionEnv,
    store: &mut PartitionDocumentStore,
) -> BTreeMap<Bytes, Bytes> {
    store
        .scan_linearizable(env, &strata_node::doc::ScanRequest::default())
        .await
        .unwrap()
        .documents
        .into_iter()
        .map(|d| (d.key, d.json))
        .collect()
}

pub async fn interleave_snapshot_mutations(env: &PartitionEnv, store: &mut PartitionDocumentStore) {
    put_doc(
        env,
        store,
        enc(&["k00", "doc"]),
        &b"{\"v\":\"mut0\"}"[..],
        None,
    )
    .await;
    put_doc(
        env,
        store,
        enc(&["k05", "doc"]),
        &b"{\"v\":\"mut5\"}"[..],
        None,
    )
    .await;
    store
        .delete(
            env,
            strata_node::doc::DeleteRequest {
                key: enc(&["k01", "doc"]),
                if_version: None,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
}
