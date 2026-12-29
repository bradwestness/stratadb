//! Unit tests for secondary index state-transition guards and multi-partition progress markers.

use std::num::NonZeroU64;

use strata_keys::KeyspaceId;
use strata_substrate::memory::MemoryObjectStore;

use crate::TierProfile;
use crate::catalog::{
    CatalogError, FeedImagePolicy, IndexDef, IndexKeyLevelDef, IndexProgressPhase, IndexScope,
    IndexState, KeyLevelDef, KeyLevelKind, KeyspaceSchema, KeyspaceState,
    all_partitions_completed_index_phase, create_keyspace_schema, load_keyspace_schema,
    record_index_partition_progress, remove_dropping_index, transition_index_state,
    transition_index_state_from,
};
use crate::coord::RetentionClass;

fn sample_schema(state: IndexState) -> KeyspaceSchema {
    KeyspaceSchema {
        generation: NonZeroU64::MIN,
        keyspace_id: KeyspaceId::new(1).unwrap(),
        namespace: "shop".to_owned(),
        keyspace: "orders".to_owned(),
        schema_version: NonZeroU64::MIN,
        state_version: NonZeroU64::MIN,
        state: KeyspaceState::Active,
        purge_after_ms: None,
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
        indexes: vec![IndexDef {
            name: "by_status".to_owned(),
            scope: IndexScope::Local,
            key_levels: vec![
                IndexKeyLevelDef {
                    name: "tenant".to_owned(),
                    level_type: KeyLevelKind::String,
                    source_expr: "$key.tenant".to_owned(),
                },
                IndexKeyLevelDef {
                    name: "status".to_owned(),
                    level_type: KeyLevelKind::String,
                    source_expr: "$.status".to_owned(),
                },
            ],
            state,
        }],
        updated_at_ms: 100,
    }
}

#[tokio::test]
async fn multi_partition_index_progress_requires_all_partitions_and_cleans_up_on_remove() {
    let store = MemoryObjectStore::default();
    let schema = sample_schema(IndexState::Building);
    let _ = create_keyspace_schema(&store, &schema).await.unwrap();

    let required = vec!["p0".to_owned(), "p1".to_owned()];
    record_index_partition_progress(
        &store,
        &schema,
        "by_status",
        IndexProgressPhase::Backfill,
        "p0",
    )
    .await
    .unwrap();
    assert!(
        !all_partitions_completed_index_phase(
            &store,
            &schema,
            "by_status",
            IndexProgressPhase::Backfill,
            &required,
        )
        .await
        .unwrap()
    );
    record_index_partition_progress(
        &store,
        &schema,
        "by_status",
        IndexProgressPhase::Backfill,
        "p1",
    )
    .await
    .unwrap();
    assert!(
        all_partitions_completed_index_phase(
            &store,
            &schema,
            "by_status",
            IndexProgressPhase::Backfill,
            &required,
        )
        .await
        .unwrap()
    );

    let _ = transition_index_state(
        &store,
        NonZeroU64::MIN,
        "shop",
        "orders",
        "by_status",
        IndexState::Dropping,
        200,
    )
    .await
    .unwrap();
    let (cleaned, _) =
        remove_dropping_index(&store, NonZeroU64::MIN, "shop", "orders", "by_status", 400)
            .await
            .unwrap();
    assert_eq!(cleaned.indexes, Vec::<IndexDef>::new());
    assert!(
        !all_partitions_completed_index_phase(
            &store,
            &schema,
            "by_status",
            IndexProgressPhase::Backfill,
            &required,
        )
        .await
        .unwrap()
    );
}

#[tokio::test]
async fn dropping_index_cannot_be_resurrected_to_active() {
    let store = MemoryObjectStore::default();
    let schema = sample_schema(IndexState::Building);
    let _ = create_keyspace_schema(&store, &schema).await.unwrap();

    let _ = transition_index_state(
        &store,
        NonZeroU64::MIN,
        "shop",
        "orders",
        "by_status",
        IndexState::Dropping,
        200,
    )
    .await
    .unwrap();

    let promoted = transition_index_state_from(
        &store,
        NonZeroU64::MIN,
        "shop",
        "orders",
        "by_status",
        IndexState::Building,
        IndexState::Active,
        300,
    )
    .await
    .unwrap();
    assert!(promoted.is_none());

    assert!(matches!(
        transition_index_state(
            &store,
            NonZeroU64::MIN,
            "shop",
            "orders",
            "by_status",
            IndexState::Active,
            300,
        )
        .await,
        Err(CatalogError::InvalidSchema(_))
    ));

    let (loaded, _) = load_keyspace_schema(&store, NonZeroU64::MIN, "shop", "orders")
        .await
        .unwrap();
    assert_eq!(loaded.indexes[0].state, IndexState::Dropping);
}
