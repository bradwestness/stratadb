//! Unit tests for declarative `ApplySchema` and soft `DropKeyspace`/`UndropKeyspace`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Env, Redundancy};

use crate::TierProfile;
use crate::catalog::{
    ApplySchemaParams, CatalogError, DesiredKeyspaceSpec, FeedImagePolicy, IndexDef,
    IndexKeyLevelDef, IndexScope, IndexState, KeyLevelDef, KeyLevelKind, KeyspaceState,
    SchemaAction, apply_schema, ensure_keyspace_active, load_keyspace_schema, soft_drop_keyspace,
    undrop_keyspace,
};

struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(77)),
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

fn orders_spec(group_depth: u32, default_ttl_s: Option<u32>) -> DesiredKeyspaceSpec {
    DesiredKeyspaceSpec {
        keyspace: "orders".into(),
        tier_profile: TierProfile::Full,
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
        group_depth,
        max_group_bytes: None,
        feed_images: FeedImagePolicy::NewAndOld,
        default_ttl_s,
        indexes: Vec::new(),
    }
}

fn base_params(keyspaces: Vec<DesiredKeyspaceSpec>, dry_run: bool) -> ApplySchemaParams {
    ApplySchemaParams {
        generation: NonZeroU64::MIN,
        namespace: "shop".into(),
        keyspaces,
        drop_keyspaces: Vec::new(),
        expected_schema_versions: BTreeMap::new(),
        drop_grace_ms: Some(60_000),
        dry_run,
        owner_node_id: "n1".into(),
        replica_node_ids: vec!["n1".into()],
        keyspace_placements: BTreeMap::new(),
    }
}

#[tokio::test]
async fn apply_schema_dry_run_idempotency_alter_and_atomic_immutable_rejection() {
    let env = TestEnv::new();

    // 1. Dry-run plans CREATE without writing to the catalog.
    let plan = apply_schema(&env, base_params(vec![orders_spec(1, None)], true))
        .await
        .unwrap();
    assert!(!plan.applied);
    assert!(!plan.rejected);
    assert_eq!(plan.changes[0].action, SchemaAction::Create);
    assert!(
        load_keyspace_schema(env.primary_store(), NonZeroU64::MIN, "shop", "orders")
            .await
            .is_err()
    );

    // 2. Apply creates keyspace; re-running is UNCHANGED (idempotent).
    let applied = apply_schema(&env, base_params(vec![orders_spec(1, None)], false))
        .await
        .unwrap();
    assert!(applied.applied);
    assert_eq!(applied.changes[0].action, SchemaAction::Create);

    let rerun = apply_schema(&env, base_params(vec![orders_spec(1, None)], false))
        .await
        .unwrap();
    assert!(rerun.applied);
    assert_eq!(rerun.changes[0].action, SchemaAction::Unchanged);

    // 3. Mutable alter (TTL + new index) increments schema_version.
    let mut altered_spec = orders_spec(1, Some(3600));
    altered_spec.indexes.push(IndexDef {
        name: "by_status".into(),
        scope: IndexScope::Global,
        key_levels: vec![IndexKeyLevelDef {
            name: "status".into(),
            level_type: KeyLevelKind::String,
            source_expr: "$.status".into(),
        }],
        state: IndexState::Active,
    });
    let alter_rep = apply_schema(&env, base_params(vec![altered_spec], false))
        .await
        .unwrap();
    assert!(alter_rep.applied);
    assert_eq!(alter_rep.changes[0].action, SchemaAction::Alter);
    let (loaded, _) = load_keyspace_schema(env.primary_store(), NonZeroU64::MIN, "shop", "orders")
        .await
        .unwrap();
    assert_eq!(loaded.schema_version.get(), 2);
    assert_eq!(loaded.default_ttl_s, Some(3600));
    // Newly added index always starts in Building state.
    assert_eq!(loaded.indexes[0].state, IndexState::Building);

    // 4. Stale expected_schema_versions raises SchemaVersionConflict.
    let mut conflict_params = base_params(vec![orders_spec(1, Some(7200))], false);
    conflict_params
        .expected_schema_versions
        .insert("orders".into(), 1);
    assert!(matches!(
        apply_schema(&env, conflict_params).await,
        Err(CatalogError::SchemaVersionConflict {
            expected: 1,
            actual: 2,
            ..
        })
    ));

    // 5. Illegal immutable change (group_depth 1 -> 2) rejects entire apply atomically,
    // preventing sibling CREATE ("invoices") from being written!
    let mut invoices = orders_spec(1, None);
    invoices.keyspace = "invoices".into();
    let reject_rep = apply_schema(
        &env,
        base_params(vec![invoices, orders_spec(2, None)], false),
    )
    .await
    .unwrap();
    assert!(!reject_rep.applied);
    assert!(reject_rep.rejected);
    assert_eq!(reject_rep.changes[1].action, SchemaAction::Reject);
    assert!(
        load_keyspace_schema(env.primary_store(), NonZeroU64::MIN, "shop", "invoices")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn soft_drop_blocks_active_guard_and_undrop_respects_grace_period() {
    let env = TestEnv::new();
    let _ = apply_schema(&env, base_params(vec![orders_spec(1, None)], false))
        .await
        .unwrap();

    // Soft-drop with 60s grace period.
    let (dropped, changed) = soft_drop_keyspace(&env, NonZeroU64::MIN, "shop", "orders", 60_000)
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(dropped.state, KeyspaceState::Dropped);
    let purge_after = dropped.purge_after_ms.expect("purge_after_ms");
    assert!(matches!(
        ensure_keyspace_active(env.primary_store(), NonZeroU64::MIN, "shop", "orders").await,
        Err(CatalogError::KeyspaceDropped {
            purge_after_ms,
            ..
        }) if purge_after_ms == purge_after
    ));

    // Undrop before grace period succeeds and restores active access.
    let (restored, did_restore) = undrop_keyspace(&env, NonZeroU64::MIN, "shop", "orders")
        .await
        .unwrap();
    assert!(did_restore);
    assert_eq!(restored.state, KeyspaceState::Active);
    assert!(
        ensure_keyspace_active(env.primary_store(), NonZeroU64::MIN, "shop", "orders")
            .await
            .is_ok()
    );

    // Drop again and advance wall clock past grace period -> KeyspacePurging!
    let _ = soft_drop_keyspace(&env, NonZeroU64::MIN, "shop", "orders", 10_000)
        .await
        .unwrap();
    env.clock.advance(std::time::Duration::from_secs(20));
    assert!(matches!(
        undrop_keyspace(&env, NonZeroU64::MIN, "shop", "orders").await,
        Err(CatalogError::KeyspacePurging { .. })
    ));
}
