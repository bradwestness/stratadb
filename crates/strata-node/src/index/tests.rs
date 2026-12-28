//! Unit tests for local and global secondary indexes (`I11`, `X1`, `specs/client-behavior.md` §4).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Env, Redundancy};

use crate::TierProfile;
use crate::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, IndexDef, IndexKeyLevelDef, IndexScope, IndexState,
    KeyLevelDef, KeyLevelKind, KeyspaceSchema, create_keyspace_catalog, index_keyspace_name,
};
use crate::coord::{PartitionHead, RetentionClass, create_head};
use crate::doc::{
    DeleteRequest, DocStoreConfig, DocumentVersion, PartitionDocumentStore, PutRequest,
    ScanComponent,
};
use crate::index::{
    IndexError, LocalIndexScanOptions, QueryableIndexState, check_index_queryable,
    check_raw_index_state, delete_with_local_indexes, extract_index_key, put_with_local_indexes,
    scan_local_index,
};
use crate::repl::{PartitionOwner, ReplicaState};

pub(super) struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    pub(super) fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(99)),
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }
    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        Some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut g = self.rng.lock().unwrap();
        f(&mut g)
    }
}

pub(super) async fn open_store(
    env: &TestEnv,
    pid: &str,
    group_depth: Option<usize>,
) -> (PartitionDocumentStore, Arc<ReplicaState>) {
    let head = PartitionHead::initial(pid, "n1", BTreeSet::from(["n1".into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(pid, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new("n1", head, token, Arc::clone(&replica)).unwrap();
    let store = PartitionDocumentStore::open_and_activate(
        owner,
        env,
        DocStoreConfig {
            group_depth,
            ..DocStoreConfig::default()
        },
    )
    .await
    .unwrap();
    (store, replica)
}

pub(super) fn enc(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts.iter().map(|s| KeyElement::str(*s)).collect();
    encode_tuple(&elems).unwrap()
}

pub(super) async fn orders_schema(env: &TestEnv, indexes: Vec<IndexDef>) -> KeyspaceSchema {
    let created = create_keyspace_catalog(
        env,
        CreateKeyspaceParams {
            generation: NonZeroU64::MIN,
            namespace: "shop".into(),
            keyspace: "orders".into(),
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::default(),
            key_levels: vec![
                KeyLevelDef {
                    name: "tenant".into(),
                    level_type: KeyLevelKind::String,
                },
                KeyLevelDef {
                    name: "order_id".into(),
                    level_type: KeyLevelKind::String,
                },
            ],
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            default_ttl_s: None,
            indexes,
            initial_partition_id: "p0".into(),
            owner_node_id: "n1".into(),
            replica_node_ids: vec!["n1".into()],
            if_not_exists: false,
        },
    )
    .await
    .unwrap();
    created.schema
}

#[tokio::test]
async fn queryability_fails_closed_on_missing_dropping_unknown_and_building() {
    let env = TestEnv::new();
    let schema = orders_schema(
        &env,
        vec![
            IndexDef {
                name: "by_status".into(),
                scope: IndexScope::Global,
                key_levels: vec![IndexKeyLevelDef {
                    name: "status".into(),
                    level_type: KeyLevelKind::String,
                    source_expr: "$.status".into(),
                }],
                state: IndexState::Building,
            },
            IndexDef {
                name: "old_idx".into(),
                scope: IndexScope::Global,
                key_levels: vec![IndexKeyLevelDef {
                    name: "status".into(),
                    level_type: KeyLevelKind::String,
                    source_expr: "$.status".into(),
                }],
                state: IndexState::Dropping,
            },
        ],
    )
    .await;

    assert!(matches!(
        check_index_queryable(&schema, "nope", true),
        Err(IndexError::IndexNotQueryable {
            state: QueryableIndexState::Missing,
            ..
        })
    ));
    assert!(matches!(
        check_index_queryable(&schema, "by_status", false),
        Err(IndexError::IndexNotQueryable {
            state: QueryableIndexState::Building,
            ..
        })
    ));
    assert!(check_index_queryable(&schema, "by_status", true).is_ok());
    assert!(matches!(
        check_index_queryable(&schema, "old_idx", true),
        Err(IndexError::IndexNotQueryable {
            state: QueryableIndexState::Dropping,
            ..
        })
    ));
    assert!(matches!(
        check_raw_index_state("by_status", 0, true),
        Err(IndexError::IndexNotQueryable {
            state: QueryableIndexState::Unknown,
            ..
        })
    ));
    assert!(matches!(
        check_raw_index_state("by_status", 99, true),
        Err(IndexError::IndexNotQueryable {
            state: QueryableIndexState::Unknown,
            ..
        })
    ));
    assert_eq!(
        index_keyspace_name("orders", "by_status"),
        "orders.index.by_status"
    );
}

async fn seed_local_index_orders(
    store: &mut PartitionDocumentStore,
    env: &TestEnv,
    schema: &KeyspaceSchema,
    local_idx: &IndexDef,
) -> (Bytes, Bytes, DocumentVersion) {
    let k1 = enc(&["t1", "o1"]);
    let k2 = enc(&["t1", "o2"]);
    let k3 = enc(&["t1", "o3"]);
    let put1 = put_with_local_indexes(
        store,
        env,
        schema,
        PutRequest {
            key: k1.clone(),
            json: Bytes::from_static(br#"{"status":"open","amount":200}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    put_with_local_indexes(
        store,
        env,
        schema,
        PutRequest {
            key: k2.clone(),
            json: Bytes::from_static(br#"{"status":"open","amount":100}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    // Missing `amount` -> sparse omission from index.
    put_with_local_indexes(
        store,
        env,
        schema,
        PutRequest {
            key: k3.clone(),
            json: Bytes::from_static(br#"{"status":"open"}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    assert!(
        extract_index_key(schema, local_idx, &k3, br#"{"status":"open"}"#)
            .unwrap()
            .is_none()
    );
    (k1, k2, put1.version)
}

fn by_status_local_index() -> IndexDef {
    IndexDef {
        name: "by_status".into(),
        scope: IndexScope::Local,
        key_levels: vec![
            IndexKeyLevelDef {
                name: "tenant".into(),
                level_type: KeyLevelKind::String,
                source_expr: "$key.tenant".into(),
            },
            IndexKeyLevelDef {
                name: "status".into(),
                level_type: KeyLevelKind::String,
                source_expr: "$.status".into(),
            },
            IndexKeyLevelDef {
                name: "amount".into(),
                level_type: KeyLevelKind::Int64,
                source_expr: "$.amount".into(),
            },
        ],
        state: IndexState::Active,
    }
}

async fn scan_open_t1(
    store: &mut PartitionDocumentStore,
    env: &TestEnv,
    schema: &KeyspaceSchema,
) -> Vec<crate::doc::StoredDocument> {
    scan_local_index(
        store,
        env,
        schema,
        "by_status",
        &LocalIndexScanOptions {
            group_prefix: vec![KeyElement::str("t1")],
            suffix: vec![ScanComponent::Exact(KeyElement::str("open"))],
            ..LocalIndexScanOptions::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn local_index_maintains_atomic_consistency_on_put_update_delete_and_if_version_fail() {
    let env = TestEnv::new();
    let local_idx = by_status_local_index();
    let schema = orders_schema(&env, vec![local_idx.clone()]).await;
    let (mut store, _) = open_store(&env, "p0", Some(1)).await;
    let (k1, k2, ver1) = seed_local_index_orders(&mut store, &env, &schema, &local_idx).await;

    // Scan in index order: amount 100 (o2) before amount 200 (o1).
    let open_docs = scan_open_t1(&mut store, &env, &schema).await;
    assert_eq!(
        open_docs.iter().map(|d| d.key.clone()).collect::<Vec<_>>(),
        vec![k2.clone(), k1.clone()]
    );

    // Failed conditional put must NOT mutate the local index atomically.
    let bad_ver = DocumentVersion {
        epoch: ver1.epoch,
        position: strata_substrate::LogPosition(999),
    };
    let conflict = put_with_local_indexes(
        &mut store,
        &env,
        &schema,
        PutRequest {
            key: k1.clone(),
            json: Bytes::from_static(br#"{"status":"closed","amount":200}"#),
            if_version: Some(bad_ver),
            ..PutRequest::default()
        },
    )
    .await;
    assert!(conflict.is_err());

    // Update o1 status -> "closed": old "open" index entry removed, new "closed" entry added.
    put_with_local_indexes(
        &mut store,
        &env,
        &schema,
        PutRequest {
            key: k1,
            json: Bytes::from_static(br#"{"status":"closed","amount":200}"#),
            if_version: Some(ver1),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();

    let open_after = scan_open_t1(&mut store, &env, &schema).await;
    assert_eq!(open_after.len(), 1);
    assert_eq!(open_after[0].key, k2);

    // Delete o2 -> removed from index atomically.
    let del = delete_with_local_indexes(
        &mut store,
        &env,
        &schema,
        DeleteRequest {
            key: k2,
            if_version: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    assert!(del.deleted);
    assert_eq!(scan_open_t1(&mut store, &env, &schema).await.len(), 0);
}
