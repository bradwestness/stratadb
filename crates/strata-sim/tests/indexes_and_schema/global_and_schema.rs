//! Deterministic `strata-sim` verification of `X1` online global indexes, cluster advice,
//! and declarative `ApplySchema` / soft drop lifecycle.

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_node::TierProfile;
use strata_node::advice::{
    NodeAdviceSummary, QueryMetricsSummary, QueryShapeSample, RecommendationKind, SuggestedField,
    analyze_query, format_advice_bucket_utc, load_cluster_advice_summaries, merge_cluster_advice,
    normalize_filter_shape, write_node_advice_summary,
};
use strata_node::catalog::{
    ApplySchemaParams, CatalogError, DesiredKeyspaceSpec, FeedImagePolicy, IndexDef, IndexScope,
    IndexState, KeyLevelDef, KeyLevelKind, KeyspaceSchema, SchemaAction, apply_schema,
    ensure_keyspace_active, soft_drop_keyspace, transition_index_state, undrop_keyspace,
};
use strata_node::cel::CelProgram;
use strata_node::doc::{DeleteRequest, PartitionDocumentStore, PutRequest, ScanComponent};
use strata_node::feed::{FeedItem, FeedReadRequest, read_feed_batch};
use strata_node::index::{
    GlobalIndexScanOptions, IndexError, QueryableIndexState, apply_feed_change_to_global_index,
    backfill_global_index_from_snapshot, scan_global_index,
};
use strata_sim::InvariantId;
use strata_substrate::{Clock, Env};

use super::harness::{
    GEN, INDEX_NODE, OWNER, create_orders_schema, enc, global_email_index, make_cluster,
    open_partition_store,
};

async fn seed_global_users(
    src: &mut PartitionDocumentStore,
    env: &strata_sim::SimEnv,
) -> BTreeMap<Bytes, String> {
    let mut oracle = BTreeMap::new();
    for i in 0_u64..12 {
        let key = enc(&["t1", &format!("u-{i:02}")]);
        let email = format!("user-{i:02}@example.com");
        src.put(
            env,
            PutRequest {
                key: key.clone(),
                json: Bytes::from(format!(r#"{{"email":"{email}","active":true}}"#)),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
        oracle.insert(key, email);
    }
    oracle
}

async fn apply_concurrent_mutations(
    src: &mut PartitionDocumentStore,
    env: &strata_sim::SimEnv,
    oracle: &mut BTreeMap<Bytes, String>,
) {
    let k0 = enc(&["t1", "u-00"]);
    let k1 = enc(&["t1", "u-01"]);
    let k_new = enc(&["t1", "u-99"]);
    src.put(
        env,
        PutRequest {
            key: k0.clone(),
            json: Bytes::from_static(br#"{"email":"moved-00@example.com","active":true}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    oracle.insert(k0, "moved-00@example.com".into());
    src.delete(
        env,
        DeleteRequest {
            key: k1.clone(),
            if_version: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    oracle.remove(&k1);
    src.put(
        env,
        PutRequest {
            key: k_new.clone(),
            json: Bytes::from_static(br#"{"email":"new-99@example.com","active":true}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    oracle.insert(k_new, "new-99@example.com".into());
}

#[allow(clippy::too_many_arguments)]
async fn replay_feed_to_index(
    src_env: &strata_sim::SimEnv,
    idx_env: &strata_sim::SimEnv,
    src: &PartitionDocumentStore,
    src_replica: &strata_node::repl::ReplicaState,
    idx_store: &mut PartitionDocumentStore,
    schema: &KeyspaceSchema,
    idx_def: &IndexDef,
    after: strata_substrate::LogPosition,
) {
    let batch = read_feed_batch(
        src_env,
        Some(src.owner().head()),
        Some(src_replica),
        &FeedReadRequest {
            partition_id: "p0",
            after_position: after,
            max_entries: 64,
            feed_images: FeedImagePolicy::NewAndOld,
        },
    )
    .await
    .unwrap();
    for item in &batch.items {
        if let FeedItem::Change(change) = item {
            apply_feed_change_to_global_index(idx_store, idx_env, schema, idx_def, change)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn x1_global_index_online_build_concurrent_writes_verification_and_convergence() {
    assert_eq!(InvariantId::X1.to_string(), "X1");
    let fx = make_cluster(521);
    let idx_def = global_email_index(IndexState::Building);
    let schema = create_orders_schema(&fx, vec![idx_def.clone()]).await;
    let (mut src, src_replica) = open_partition_store(&fx, OWNER, "p0", Some(1)).await;
    let (mut idx_store, _) = open_partition_store(&fx, INDEX_NODE, "p-idx-0", None).await;
    let mut oracle = seed_global_users(&mut src, &fx.owner_env).await;

    let report = backfill_global_index_from_snapshot(
        &mut src,
        &fx.owner_env,
        &mut idx_store,
        &fx.index_env,
        &schema,
        &idx_def,
        0,
    )
    .await
    .unwrap();
    assert_eq!(report.entries_written, 12);
    assert!(matches!(
        scan_global_index(
            &mut src,
            &fx.owner_env,
            &mut idx_store,
            &fx.index_env,
            &schema,
            "by_email",
            &GlobalIndexScanOptions::default(),
        )
        .await,
        Err(IndexError::IndexNotQueryable {
            state: QueryableIndexState::Building,
            ..
        })
    ));

    apply_concurrent_mutations(&mut src, &fx.owner_env, &mut oracle).await;
    let (active_schema, _) = transition_index_state(
        fx.owner_env.primary_store(),
        GEN,
        "shop",
        "orders",
        "by_email",
        IndexState::Active,
        10_000,
    )
    .await
    .unwrap();
    assert_eq!(active_schema.schema_version, schema.schema_version);

    for stale_email in ["user-00@example.com", "user-01@example.com"] {
        let verified = scan_global_index(
            &mut src,
            &fx.owner_env,
            &mut idx_store,
            &fx.index_env,
            &active_schema,
            "by_email",
            &GlobalIndexScanOptions {
                levels: vec![ScanComponent::Exact(KeyElement::str(stale_email))],
                verify: true,
                mark_dead_on_stale: true,
                ..GlobalIndexScanOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(verified.documents.len(), 0);
        assert_eq!(verified.stale_entries_filtered, 1);
    }

    replay_feed_to_index(
        &fx.owner_env,
        &fx.index_env,
        &src,
        src_replica.as_ref(),
        &mut idx_store,
        &active_schema,
        &idx_def,
        report.snapshot_position.position,
    )
    .await;

    let converged = scan_global_index(
        &mut src,
        &fx.owner_env,
        &mut idx_store,
        &fx.index_env,
        &active_schema,
        "by_email",
        &GlobalIndexScanOptions {
            limit: 50,
            verify: true,
            ..GlobalIndexScanOptions::default()
        },
    )
    .await
    .unwrap();
    let mut expected: Vec<(String, Bytes)> =
        oracle.into_iter().map(|(k, email)| (email, k)).collect();
    expected.sort();
    let expected_keys: Vec<Bytes> = expected.into_iter().map(|(_, k)| k).collect();
    let actual_keys: Vec<Bytes> = converged.documents.into_iter().map(|d| d.key).collect();
    assert_eq!(actual_keys, expected_keys);
}

async fn verify_advice_merge_for_orders(env: &strata_sim::SimEnv, schema: &KeyspaceSchema) {
    let prog = CelProgram::compile(r#"doc.status == "secret-status" && key[1] == "k9""#).unwrap();
    let normalized = normalize_filter_shape(prog.ast());
    assert!(!normalized.contains("secret-status"));
    let recs = analyze_query(
        schema,
        1,
        Some(&prog),
        &QueryMetricsSummary {
            keys_examined: 1000,
            docs_returned: 10,
            used_index: false,
            index_name: None,
            linearizable: true,
        },
    );
    assert!(
        recs.iter()
            .any(|r| matches!(r.kind, RecommendationKind::PotentialIndex { .. }))
    );

    let now_ms = env.clock().wall().0 / 1_000;
    let summary = NodeAdviceSummary {
        generation: GEN,
        node_id: OWNER.into(),
        bucket_utc: format_advice_bucket_utc(now_ms),
        captured_at_ms: now_ms,
        shapes: vec![QueryShapeSample {
            namespace: "shop".into(),
            keyspace: "orders".into(),
            normalized_filter: normalized,
            pattern_prefix_depth: 1,
            predicate_fields: vec![SuggestedField {
                field_path: "status".into(),
                is_equality: true,
                inferred_type: KeyLevelKind::String,
            }],
            observed_scans: 25,
            total_keys_examined: 25_000,
            total_docs_returned: 250,
        }],
    };
    assert!(
        write_node_advice_summary(env.primary_store(), &summary)
            .await
            .unwrap()
    );
    let loaded = load_cluster_advice_summaries(env.primary_store(), GEN, now_ms)
        .await
        .unwrap();
    let merged = merge_cluster_advice(schema, &loaded, 5);
    assert_eq!(merged[0].suggested_name, "by_status");
    assert_eq!(merged[0].scope, IndexScope::Local);
}

#[tokio::test]
async fn advice_merge_and_declarative_apply_schema_soft_drop_lifecycle_in_sim() {
    let fx = make_cluster(531);
    let env = &fx.owner_env;
    let spec = DesiredKeyspaceSpec {
        keyspace: "orders".into(),
        tier_profile: TierProfile::Full,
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
    };
    let make_req = |keyspaces, dry_run| ApplySchemaParams {
        generation: GEN,
        namespace: "shop".into(),
        keyspaces,
        drop_keyspaces: Vec::new(),
        expected_schema_versions: BTreeMap::new(),
        drop_grace_ms: Some(30_000),
        dry_run,
        owner_node_id: OWNER.into(),
        replica_node_ids: vec![OWNER.into()],
        keyspace_placements: BTreeMap::new(),
    };
    let applied = apply_schema(env, make_req(vec![spec.clone()], false))
        .await
        .unwrap();
    assert!(applied.applied);
    assert_eq!(applied.changes[0].action, SchemaAction::Create);

    let mut bad = spec;
    bad.group_depth = 2;
    let rej = apply_schema(env, make_req(vec![bad], false)).await.unwrap();
    assert!(!rej.applied);
    assert!(rej.rejected);

    let schema = ensure_keyspace_active(env.primary_store(), GEN, "shop", "orders")
        .await
        .unwrap()
        .expect("active schema");
    verify_advice_merge_for_orders(env, &schema).await;

    let (_, dropped) = soft_drop_keyspace(env, GEN, "shop", "orders", 30_000)
        .await
        .unwrap();
    assert!(dropped);
    assert!(matches!(
        ensure_keyspace_active(env.primary_store(), GEN, "shop", "orders").await,
        Err(CatalogError::KeyspaceDropped { .. })
    ));
    assert!(undrop_keyspace(env, GEN, "shop", "orders").await.unwrap().1);
    let _ = soft_drop_keyspace(env, GEN, "shop", "orders", 10_000)
        .await
        .unwrap();
    fx.advance(Duration::from_secs(20));
    assert!(matches!(
        undrop_keyspace(env, GEN, "shop", "orders").await,
        Err(CatalogError::KeyspacePurging { .. })
    ));
}
