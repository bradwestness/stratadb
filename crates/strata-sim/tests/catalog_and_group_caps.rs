//! Deterministic simulation tests for keyspace ID claims, schema records, versioned routing
//! tables with forward crash probing, and per-group `max_group_bytes` enforcement.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, KeyspaceId, encode_tuple};
use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind,
    PartitionRoutingEntry, RoutingTable, claim_next_keyspace_id, create_keyspace_catalog,
    encode_hex, list_keyspaces, load_keyspace_schema, load_latest_routing, load_routing_version,
    publish_routing_version, routing_version_path, update_keyspace_schema,
};
use strata_node::coord::{PartitionHead, RetentionClass, create_head};
use strata_node::doc::{
    BatchMutation, BatchRequest, DeleteRequest, DocError, DocStoreConfig, PartitionDocumentStore,
    PatchOp, PatchRequest, PutRequest, WriteExpiry,
};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{Env, Epoch, ObjectStore, PutMode, Redundancy, SharedPrimaryStore};

const PID: &str = "0000000000000001";
const OWNER: &str = "owner-a";

struct PartitionEnv {
    sim: SimEnv,
    partition: String,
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

fn gen1() -> NonZeroU64 {
    NonZeroU64::MIN
}

fn enc(elems: &[&str]) -> Bytes {
    let tuple: Vec<KeyElement> = elems
        .iter()
        .map(|s| KeyElement::String((*s).to_owned()))
        .collect();
    encode_tuple(&tuple).expect("encode tuple")
}

async fn open_store(
    seed: u64,
    cfg: DocStoreConfig,
) -> (Arc<SimObjectStore>, PartitionEnv, PartitionDocumentStore) {
    let store_backend = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let sim = SimEnv::for_node(OWNER, "az-a", seed + 1, &store_backend, true)
        .with_boot_incarnation(NonZeroU64::MIN);
    let env = PartitionEnv {
        sim,
        partition: PID.into(),
    };
    let head = PartitionHead::initial(PID, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(PID, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let docs = PartitionDocumentStore::open_and_activate(owner, &env, cfg)
        .await
        .unwrap();
    (store_backend, env, docs)
}

#[tokio::test]
async fn keyspace_id_claims_are_monotonic_and_crash_idempotent() {
    let store = SimObjectStore::new(42, Redundancy::MultiZone);

    let c1 = claim_next_keyspace_id(&store, gen1(), "default", "orders", 1_000)
        .await
        .expect("claim 1");
    assert_eq!(c1.keyspace_id, KeyspaceId::new(1).unwrap());

    // Idempotent retry for the same keyspace returns the existing claim without burning ID 2.
    let c1_retry = claim_next_keyspace_id(&store, gen1(), "default", "orders", 2_000)
        .await
        .expect("claim 1 retry");
    assert_eq!(c1_retry.keyspace_id, c1.keyspace_id);

    // Second distinct keyspace claims ID 2.
    let c2 = claim_next_keyspace_id(&store, gen1(), "default", "users", 3_000)
        .await
        .expect("claim 2");
    assert_eq!(c2.keyspace_id, KeyspaceId::new(2).unwrap());

    // Concurrent claims advance cleanly to the next free IDs.
    let c3 = claim_next_keyspace_id(&store, gen1(), "analytics", "events", 4_000)
        .await
        .expect("claim 3");
    assert_eq!(c3.keyspace_id, KeyspaceId::new(3).unwrap());
    let c4 = claim_next_keyspace_id(&store, gen1(), "default", "sessions", 5_000)
        .await
        .expect("claim 4");
    assert_eq!(c4.keyspace_id, KeyspaceId::new(4).unwrap());
}

fn orders_params(if_not_exists: bool) -> CreateKeyspaceParams {
    CreateKeyspaceParams {
        generation: gen1(),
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
                name: "order_id".to_owned(),
                level_type: KeyLevelKind::String,
            },
        ],
        group_depth: 1,
        max_group_bytes: Some(4096),
        feed_images: FeedImagePolicy::NewAndOld,
        default_ttl_s: Some(3600),
        indexes: Vec::new(),
        initial_partition_id: "p0".to_owned(),
        owner_node_id: "node-1".to_owned(),
        replica_node_ids: vec!["node-1".to_owned()],
        if_not_exists,
    }
}

fn split_routing_v2(keyspace_id: KeyspaceId, updated_at_ms: u64) -> RoutingTable {
    let split_hex = encode_hex(&enc(&["m"]));
    RoutingTable {
        generation: gen1(),
        keyspace_id,
        namespace: "shop".to_owned(),
        keyspace: "orders".to_owned(),
        version: NonZeroU64::new(2).unwrap(),
        updated_at_ms,
        partitions: vec![
            PartitionRoutingEntry {
                partition_id: "p1".to_owned(),
                min_key_hex: String::new(),
                max_key_hex: split_hex.clone(),
                epoch: Epoch(1),
                owner: "node-1".to_owned(),
                replicas: vec!["node-1".to_owned()],
                sealed: false,
                child_partition_ids: Vec::new(),
            },
            PartitionRoutingEntry {
                partition_id: "p2".to_owned(),
                min_key_hex: split_hex,
                max_key_hex: String::new(),
                epoch: Epoch(1),
                owner: "node-1".to_owned(),
                replicas: vec!["node-1".to_owned()],
                sealed: false,
                child_partition_ids: Vec::new(),
            },
        ],
    }
}

#[tokio::test]
async fn schema_crud_and_routing_forward_probe_recover_from_lagging_pointer() {
    let backend = Arc::new(SimObjectStore::new(7, Redundancy::MultiZone));
    let env = SimEnv::for_node("node-1", "az-a", 8, &backend, false);

    let created = create_keyspace_catalog(&env, orders_params(false))
        .await
        .expect("create shop/orders");
    assert!(created.created);
    assert_eq!(created.routing.version.get(), 1);
    assert_eq!(created.schema.max_group_bytes, Some(4096));

    let dup = create_keyspace_catalog(&env, orders_params(false)).await;
    assert!(matches!(dup, Err(CatalogError::KeyspaceExists { .. })));

    let store = env.primary_store();
    let (schema, tok) = load_keyspace_schema(store, gen1(), "shop", "orders")
        .await
        .expect("load schema");
    let mut updated = schema.clone();
    updated.schema_version = NonZeroU64::new(2).unwrap();
    updated.max_group_bytes = Some(8192);
    updated.updated_at_ms = schema.updated_at_ms + 100;
    let _ = update_keyspace_schema(store, &tok, &schema, &updated)
        .await
        .expect("update schema");

    let listed = list_keyspaces(store, gen1(), "shop")
        .await
        .expect("list shop");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].max_group_bytes, Some(8192));

    // Crash after writing v-000000000002.json BEFORE updating routing/current (still v1).
    let v2 = split_routing_v2(created.schema.keyspace_id, updated.updated_at_ms + 100);
    let v2_path = routing_version_path(gen1(), "shop", "orders", v2.version).unwrap();
    let v2_bytes = Bytes::from(serde_json::to_vec(&v2).unwrap());
    store
        .put(&v2_path, v2_bytes, PutMode::Create)
        .await
        .expect("write v2 without updating current");

    let (latest, ptr_tok) = load_latest_routing(store, gen1(), "shop", "orders")
        .await
        .expect("forward probe v2");
    assert_eq!(latest.version.get(), 2);
    assert_eq!(
        latest
            .route_key(&enc(&["alpha", "1"]))
            .unwrap()
            .unwrap()
            .partition_id,
        "p1"
    );
    assert_eq!(
        latest
            .route_key(&enc(&["zebra", "1"]))
            .unwrap()
            .unwrap()
            .partition_id,
        "p2"
    );

    let hist_v1 = load_routing_version(store, gen1(), "shop", "orders", gen1())
        .await
        .expect("historical v1");
    assert_eq!(hist_v1.partitions.len(), 1);

    let mut v3 = v2;
    v3.version = NonZeroU64::new(3).unwrap();
    v3.updated_at_ms += 100;
    let _ = publish_routing_version(store, &v3, ptr_tok.as_ref())
        .await
        .expect("publish v3");
    let (latest3, _) = load_latest_routing(store, gen1(), "shop", "orders")
        .await
        .expect("load v3");
    assert_eq!(latest3.version.get(), 3);
}

fn put_req(key: &Bytes, json: &'static [u8], expiry: Option<WriteExpiry>) -> PutRequest {
    PutRequest {
        key: key.clone(),
        json: Bytes::from_static(json),
        expiry,
        ..PutRequest::default()
    }
}

#[tokio::test]
async fn max_group_bytes_enforces_cap_across_memtable_sst_and_ttl_expiry() {
    let cfg = DocStoreConfig {
        group_depth: Some(1),
        max_group_bytes: Some(120),
        ..DocStoreConfig::default()
    };
    let (backend, env, mut store) = open_store(99, cfg.clone()).await;

    let (k1, k2, other_group) = (
        enc(&["t1", "doc1"]),
        enc(&["t1", "doc2"]),
        enc(&["t2", "doc1"]),
    );
    let payload_small = br#"{"payload":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#;
    let payload_large =
        br#"{"payload":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}"#;

    store
        .put(
            &env,
            put_req(&k1, payload_small, Some(WriteExpiry::TtlSeconds(10))),
        )
        .await
        .expect("first put fits");

    // Fold k1 into an immutable SST base so cap enforcement spans SST + memtable.
    let _ = store
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let mut store =
        PartitionDocumentStore::open_recovered_with_overlay(store.into_owner(), &env, cfg)
            .await
            .unwrap();
    assert_eq!(store.doc_count(), 0);

    // Put 2 inside t1 exceeds 120 bytes combined with SST-resident k1.
    let over = store.put(&env, put_req(&k2, payload_large, None)).await;
    assert!(matches!(
        over,
        Err(DocError::GroupSizeLimitExceeded { limit: 120, .. })
    ));

    // A different group ("t2") has its own independent 120-byte cap.
    store
        .put(&env, put_req(&other_group, payload_large, None))
        .await
        .expect("other group succeeds");

    // Expanding Patch and oversized Batch are rejected.
    let patch_err = store
        .patch(
            &env,
            PatchRequest {
                key: k1,
                ops: vec![PatchOp::Set {
                    path: "/extra".to_owned(),
                    value: Bytes::from_static(
                        br#""cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc""#,
                    ),
                }],
                ..PatchRequest::default()
            },
        )
        .await;
    assert!(matches!(
        patch_err,
        Err(DocError::GroupSizeLimitExceeded { limit: 120, .. })
    ));

    let batch_err = store
        .batch(
            &env,
            BatchRequest {
                ops: vec![
                    BatchMutation::Put(put_req(&k2, payload_small, None)),
                    BatchMutation::Put(put_req(&enc(&["t1", "doc3"]), payload_small, None)),
                ],
                idempotency_key: None,
            },
        )
        .await;
    assert!(matches!(
        batch_err,
        Err(DocError::GroupSizeLimitExceeded { limit: 120, .. })
    ));

    // Once virtual clock advances past k1's 10s TTL, k1 drops out of live bytes so k2 fits.
    backend.world_clock().advance(Duration::from_secs(15));
    store
        .put(&env, put_req(&k2, payload_large, None))
        .await
        .expect("put succeeds after expired doc drops out of live group size");

    let del = store
        .delete(
            &env,
            DeleteRequest {
                key: k2,
                if_version: None,
                idempotency_key: None,
            },
        )
        .await
        .expect("delete succeeds");
    assert!(del.deleted);
}
