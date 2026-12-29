//! Unit tests for consumer-group registry, internal keyspaces, drop guards, and idle cleanup.

use std::num::NonZeroU64;
use std::time::Duration;

use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Clock, Env, Redundancy};

use crate::catalog::{
    CONSUMER_ACTIVE_GUARD_MS, CONSUMER_ACTIVITY_THROTTLE_MS, CatalogError,
    DEFAULT_CONSUMER_GROUP_TTL_MS, EnsureConsumerParams, MAX_RECENT_PRINCIPALS,
    deadletter_keyspace_name, drop_consumer, ensure_consumer, lease_keyspace_name, list_consumers,
    load_keyspace_schema, record_consumer_activity, sweep_idle_consumers,
};

struct TestEnv {
    store: MemoryObjectStore,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(7)),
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
        None
    }
    fn transport(&self) -> &Self::PeerTransport {
        &NoopTransport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut g = self.rng.lock().unwrap();
        f(&mut g)
    }
}

#[tokio::test]
async fn ensure_list_drop_and_recreate_consumer_lifecycle() {
    let env = TestEnv::new();
    let generation = NonZeroU64::MIN;
    let params = EnsureConsumerParams {
        generation,
        namespace: "shop".into(),
        keyspace: "orders".into(),
        consumer: "indexer".into(),
        principal: "svc-indexer".into(),
        owner_node_id: "node-1".into(),
        replica_node_ids: vec!["node-1".into()],
    };

    // First ensure creates registry + lease & dead-letter internal keyspaces.
    let first = ensure_consumer(&env, params.clone()).await.unwrap();
    assert!(first.created);
    assert!(!first.recreated);
    assert_eq!(
        first.lease_keyspace,
        lease_keyspace_name("orders", "indexer")
    );
    assert_eq!(
        first.deadletter_keyspace,
        deadletter_keyspace_name("orders", "indexer")
    );
    assert!(
        load_keyspace_schema(
            env.primary_store(),
            generation,
            "shop",
            &first.lease_keyspace
        )
        .await
        .is_ok()
    );
    assert!(
        load_keyspace_schema(
            env.primary_store(),
            generation,
            "shop",
            &first.deadletter_keyspace
        )
        .await
        .is_ok()
    );

    // Second ensure is idempotent.
    let second = ensure_consumer(&env, params.clone()).await.unwrap();
    assert!(!second.created);
    assert!(!second.recreated);

    // Drop without force fails within 10 min active window with ConsumerInUse.
    let err = drop_consumer(&env, generation, "shop", "orders", "indexer", false)
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::ConsumerInUse { .. }));

    // Force drop succeeds and leaves a 30-day drop marker; re-ensuring sets recreated = true!
    let dropped = drop_consumer(&env, generation, "shop", "orders", "indexer", true)
        .await
        .unwrap();
    assert!(dropped.dropped);
    assert_eq!(
        list_consumers(
            env.primary_store(),
            generation,
            "shop",
            "orders",
            env.clock.wall().0 / 1_000,
            DEFAULT_CONSUMER_GROUP_TTL_MS,
        )
        .await
        .unwrap()
        .len(),
        0
    );

    let recreated = ensure_consumer(&env, params).await.unwrap();
    assert!(recreated.created);
    assert!(recreated.recreated);
}

#[tokio::test]
async fn activity_throttling_drop_pending_and_idle_cleanup_sweep() {
    let env = TestEnv::new();
    let generation = NonZeroU64::MIN;
    let _ = ensure_consumer(
        &env,
        EnsureConsumerParams {
            generation,
            namespace: "shop".into(),
            keyspace: "orders".into(),
            consumer: "billing".into(),
            principal: "p0".into(),
            owner_node_id: "node-1".into(),
            replica_node_ids: vec!["node-1".into()],
        },
    )
    .await
    .unwrap();

    // Update within 60 s is throttled.
    let t0 = env.clock.wall().0 / 1_000;
    assert!(
        !record_consumer_activity(
            env.primary_store(),
            generation,
            "shop",
            "orders",
            "billing",
            "p1",
            10,
            0,
            t0 + 1_000,
        )
        .await
        .unwrap()
    );

    // Advance 60 s per principal for 12 distinct principals -> cap at newest 10!
    for i in 1_u64..=12 {
        env.clock
            .advance(Duration::from_millis(CONSUMER_ACTIVITY_THROTTLE_MS));
        let now = env.clock.wall().0 / 1_000;
        assert!(
            record_consumer_activity(
                env.primary_store(),
                generation,
                "shop",
                "orders",
                "billing",
                &format!("p{i}"),
                i,
                2,
                now,
            )
            .await
            .unwrap()
        );
    }

    // Even after 11 minutes idle, dead_letter_count > 0 blocks non-force DropConsumer.
    env.clock
        .advance(Duration::from_millis(CONSUMER_ACTIVE_GUARD_MS + 60_000));
    let err = drop_consumer(&env, generation, "shop", "orders", "billing", false)
        .await
        .unwrap_err();
    assert!(matches!(err, CatalogError::ConsumerInUse { .. }));

    // Advance to 85% of 1000s custom TTL -> list_consumers marks drop_pending = true.
    let ttl_ms = 1_000_000;
    let listed = list_consumers(
        env.primary_store(),
        generation,
        "shop",
        "orders",
        (env.clock.wall().0 / 1_000) + 200_000,
        ttl_ms,
    )
    .await
    .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        listed[0].record.recent_principals.len(),
        MAX_RECENT_PRINCIPALS
    );
    assert_eq!(listed[0].record.recent_principals[0], "p12");
    assert!(listed[0].drop_pending);

    // Advance past TTL and sweep -> billing is automatically dropped!
    env.clock.advance(Duration::from_millis(ttl_ms));
    let swept = sweep_idle_consumers(&env, generation, "shop", "orders", ttl_ms)
        .await
        .unwrap();
    assert_eq!(swept, vec!["billing"]);
}

#[tokio::test]
async fn list_and_sweep_ignore_nested_checkpoints_and_sibling_keyspaces() {
    use crate::feed::{FeedCursor, save_consumer_checkpoints};
    use strata_substrate::{Epoch, LogPosition};

    let env = TestEnv::new();
    let generation = NonZeroU64::MIN;
    let make_params = |ks: &str, consumer: &str, principal: &str| EnsureConsumerParams {
        generation,
        namespace: "shop".into(),
        keyspace: ks.into(),
        consumer: consumer.into(),
        principal: principal.into(),
        owner_node_id: "node-1".into(),
        replica_node_ids: vec!["node-1".into()],
    };
    ensure_consumer(&env, make_params("orders", "billing", "svc-a"))
        .await
        .unwrap();
    ensure_consumer(&env, make_params("orders_archive", "audit", "svc-b"))
        .await
        .unwrap();

    // Persist a checkpoint under gen-1/consumers/shop/orders/checkpoints/billing.json.
    save_consumer_checkpoints(
        env.primary_store(),
        generation,
        "shop",
        "orders",
        "billing",
        &[FeedCursor {
            partition_id: "p0".to_owned(),
            epoch: Epoch(1),
            position: LogPosition(42),
        }],
    )
    .await
    .unwrap();

    let listed = list_consumers(
        env.primary_store(),
        generation,
        "shop",
        "orders",
        env.clock.wall().0 / 1_000,
        DEFAULT_CONSUMER_GROUP_TTL_MS,
    )
    .await
    .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].record.consumer, "billing");

    let swept = sweep_idle_consumers(
        &env,
        generation,
        "shop",
        "orders",
        DEFAULT_CONSUMER_GROUP_TTL_MS,
    )
    .await
    .unwrap();
    assert_eq!(swept, Vec::<String>::new());
}
