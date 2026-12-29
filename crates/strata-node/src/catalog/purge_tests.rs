//! Unit & regression tests for physical keyspace purging (`purge.rs`).

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};

use crate::TierProfile;
use crate::catalog::{
    CatalogError, CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind, KeyspaceState,
    create_keyspace_catalog, list_all_keyspace_schemas, load_keyspace_schema,
    purge_expired_dropped_keyspaces, soft_drop_keyspace, undrop_keyspace, update_keyspace_schema,
};
use crate::coord::RetentionClass;

struct PurgeTestEnv<S = MemoryObjectStore> {
    store: S,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl PurgeTestEnv<MemoryObjectStore> {
    fn new() -> Self {
        Self::with_store(MemoryObjectStore::new(Redundancy::MultiZone))
    }
}

impl<S> PurgeTestEnv<S> {
    fn with_store(store: S) -> Self {
        use rand::SeedableRng;
        Self {
            store,
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(42)),
        }
    }
}

impl<S: ObjectStore + 'static> Env for PurgeTestEnv<S> {
    type PrimaryStore = S;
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

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self
            .rng
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard)
    }
}

/// Fault-injecting wrapper that can fail `get` on routing objects and simulate raw string prefix
/// matching (without an implicit `/` boundary) on `list`.
struct FaultStore {
    inner: MemoryObjectStore,
    fail_routing_get: AtomicBool,
    raw_string_prefix_list: AtomicBool,
    non_monotonic_list: AtomicBool,
}

impl FaultStore {
    fn new() -> Self {
        Self {
            inner: MemoryObjectStore::new(Redundancy::MultiZone),
            fail_routing_get: AtomicBool::new(false),
            raw_string_prefix_list: AtomicBool::new(false),
            non_monotonic_list: AtomicBool::new(false),
        }
    }
}

impl ObjectStore for FaultStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if self.fail_routing_get.load(Ordering::Acquire) && path.as_str().contains("/routing/") {
            return Err(StoreError::Unavailable(
                "injected routing outage".to_owned(),
            ));
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.inner.put(path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if self.non_monotonic_list.load(Ordering::Acquire) && start_after.is_some() {
            // Re-emit page 1 unconditionally to simulate a stuck/cyclic cursor.
            return self.inner.list(prefix, None).await;
        }
        if self.raw_string_prefix_list.load(Ordering::Acquire)
            && let Some(pfx) = prefix
        {
            let all = self.inner.list(None, start_after).await?;
            return Ok(all
                .into_iter()
                .filter(|m| m.path.as_str().starts_with(pfx.as_str()))
                .collect());
        }
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

async fn create_test_ks<S: ObjectStore + 'static>(env: &PurgeTestEnv<S>, ks: &str, pid: &str) {
    let generation = NonZeroU64::MIN;
    create_keyspace_catalog(
        env,
        CreateKeyspaceParams {
            generation,
            namespace: "app".to_owned(),
            keyspace: ks.to_owned(),
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::Standard,
            key_levels: vec![KeyLevelDef {
                name: "id".to_owned(),
                level_type: KeyLevelKind::String,
            }],
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            default_ttl_s: None,
            indexes: Vec::new(),
            initial_partition_id: pid.to_owned(),
            owner_node_id: "n1".to_owned(),
            replica_node_ids: vec!["n1".to_owned()],
            if_not_exists: false,
        },
    )
    .await
    .expect("create keyspace");
    for p in [
        format!("gen-1/partitions/{pid}/sst/0001.sst"),
        format!("partitions/{pid}/head"),
        format!("gen-1/consumers/app/{ks}/c1/checkpoints.json"),
    ] {
        let path = ObjectPath::parse(p).expect("path");
        env.primary_store()
            .put(&path, Bytes::from_static(b"{}"), PutMode::Create)
            .await
            .expect("seed object");
    }
}

#[tokio::test]
async fn purges_only_expired_dropped_keyspaces_and_is_idempotent() {
    let env = PurgeTestEnv::new();
    let generation = NonZeroU64::MIN;
    let store = env.primary_store();

    for (ks, pid) in [
        ("active_ks", "p_active"),
        ("grace_ks", "p_grace"),
        ("expired_ks", "p_exp"),
    ] {
        create_test_ks(&env, ks, pid).await;
    }

    soft_drop_keyspace(&env, generation, "app", "grace_ks", 4_000)
        .await
        .expect("drop grace");
    soft_drop_keyspace(&env, generation, "app", "expired_ks", 0)
        .await
        .expect("drop expired");

    let report = purge_expired_dropped_keyspaces(&env, generation, 2_000)
        .await
        .expect("purge pass 1");
    assert_eq!(
        report.purged_keyspaces,
        vec![("app".to_owned(), "expired_ks".to_owned())]
    );
    assert!(report.deleted_objects >= 5);

    assert!(
        load_keyspace_schema(store, generation, "app", "expired_ks")
            .await
            .is_err()
    );
    for gone in [
        "gen-1/partitions/p_exp/sst/0001.sst",
        "partitions/p_exp/head",
        "gen-1/consumers/app/expired_ks/c1/checkpoints.json",
    ] {
        assert!(
            store
                .get(&ObjectPath::parse(gone).unwrap(), None)
                .await
                .is_err(),
            "{gone} should be physically deleted"
        );
    }

    let remaining = list_all_keyspace_schemas(store, generation)
        .await
        .expect("list");
    let names: Vec<_> = remaining.into_iter().map(|s| s.keyspace).collect();
    assert_eq!(names, vec!["active_ks".to_owned(), "grace_ks".to_owned()]);
    assert!(
        store
            .get(
                &ObjectPath::parse("gen-1/partitions/p_grace/sst/0001.sst").unwrap(),
                None
            )
            .await
            .is_ok()
    );

    let second = purge_expired_dropped_keyspaces(&env, generation, 2_000)
        .await
        .expect("purge pass 2");
    assert_eq!(second.purged_keyspaces, Vec::<(String, String)>::new());
    assert_eq!(second.deleted_objects, 0);
}

#[tokio::test]
async fn purge_fences_with_purging_state_preventing_undrop_race_and_resumes_crash() {
    let env = PurgeTestEnv::new();
    let generation = NonZeroU64::MIN;
    let store = env.primary_store();
    create_test_ks(&env, "orders", "p_orders").await;

    soft_drop_keyspace(&env, generation, "app", "orders", 10_000)
        .await
        .expect("drop orders");

    // Simulate a purger that transitioned `schema.json` to `Purging` before crashing.
    let (dropped, tok) = load_keyspace_schema(store, generation, "app", "orders")
        .await
        .expect("load dropped");
    let mut purging = dropped.clone();
    purging.state = KeyspaceState::Purging;
    purging.state_version = dropped.state_version.checked_add(1).unwrap();
    purging.updated_at_ms = dropped.updated_at_ms + 1;
    update_keyspace_schema(store, &tok, &dropped, &purging)
        .await
        .expect("cas purging");

    // UndropKeyspace must be rejected with KeyspacePurging even while clock < purge_after_ms.
    let err = undrop_keyspace(&env, generation, "app", "orders")
        .await
        .expect_err("undrop must fail once fenced as Purging");
    assert!(matches!(err, CatalogError::KeyspacePurging { .. }));

    // A subsequent purge pass resumes and finishes purging the fenced keyspace.
    let report = purge_expired_dropped_keyspaces(&env, generation, 1)
        .await
        .expect("resume purging");
    assert_eq!(
        report.purged_keyspaces,
        vec![("app".to_owned(), "orders".to_owned())]
    );
    assert!(
        load_keyspace_schema(store, generation, "app", "orders")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn purge_propagates_routing_load_errors_and_isolates_sibling_prefixes() {
    let env = PurgeTestEnv::with_store(FaultStore::new());
    let generation = NonZeroU64::MIN;
    let store = env.primary_store();
    store.raw_string_prefix_list.store(true, Ordering::Release);

    // Sibling keyspaces & partitions that share raw string prefixes ("orders" vs "orders_v2",
    // "p1" vs "p10").
    create_test_ks(&env, "orders", "p1").await;
    create_test_ks(&env, "orders_v2", "p10").await;
    soft_drop_keyspace(&env, generation, "app", "orders", 0)
        .await
        .expect("drop orders");

    // 1. Transient routing load error must fail the purge BEFORE deleting schema.json.
    store.fail_routing_get.store(true, Ordering::Release);
    let err = purge_expired_dropped_keyspaces(&env, generation, 2_000)
        .await
        .expect_err("routing load error must propagate");
    assert!(matches!(
        err,
        CatalogError::Store(StoreError::Unavailable(_))
    ));
    let (still_there, _) = load_keyspace_schema(store, generation, "app", "orders")
        .await
        .expect("schema.json must remain when routing load fails");
    assert_eq!(still_there.state, KeyspaceState::Purging);

    // 2. Once routing recovers, purge deletes ONLY `orders`/`p1` and leaves `orders_v2`/`p10` intact.
    store.fail_routing_get.store(false, Ordering::Release);
    let report = purge_expired_dropped_keyspaces(&env, generation, 2_000)
        .await
        .expect("retry purge succeeds");
    assert_eq!(
        report.purged_keyspaces,
        vec![("app".to_owned(), "orders".to_owned())]
    );

    assert!(
        load_keyspace_schema(store, generation, "app", "orders_v2")
            .await
            .is_ok(),
        "sibling keyspace orders_v2 must remain untouched"
    );
    for alive in [
        "gen-1/partitions/p10/sst/0001.sst",
        "partitions/p10/head",
        "gen-1/consumers/app/orders_v2/c1/checkpoints.json",
    ] {
        assert!(
            store
                .get(&ObjectPath::parse(alive).unwrap(), None)
                .await
                .is_ok(),
            "sibling object {alive} must remain untouched"
        );
    }
}

#[tokio::test]
async fn purge_fails_closed_on_non_monotonic_listing_without_deleting_schema() {
    let env = PurgeTestEnv::with_store(FaultStore::new());
    let generation = NonZeroU64::MIN;
    let store = env.primary_store();
    create_test_ks(&env, "stuck_ks", "p_stuck").await;
    soft_drop_keyspace(&env, generation, "app", "stuck_ks", 0)
        .await
        .expect("drop stuck_ks");

    store.non_monotonic_list.store(true, Ordering::Release);
    let err = purge_expired_dropped_keyspaces(&env, generation, 2_000)
        .await
        .expect_err("non-monotonic listing must fail closed");
    assert!(matches!(
        err,
        CatalogError::Store(StoreError::Unavailable(_))
    ));
    store.non_monotonic_list.store(false, Ordering::Release);
    assert!(
        load_keyspace_schema(store, generation, "app", "stuck_ks")
            .await
            .is_ok(),
        "schema.json must not be deleted when listing fails"
    );
}
