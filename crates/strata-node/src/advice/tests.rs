//! Unit tests for query metrics recommendations, literal stripping, and cluster advice merging.

use std::num::NonZeroU64;

use strata_keys::KeyspaceId;
use strata_substrate::Redundancy;
use strata_substrate::memory::MemoryObjectStore;

use crate::TierProfile;
use crate::advice::{
    ADVICE_RETENTION_MS, NodeAdviceSummary, QueryMetricsSummary, QueryShapeSample,
    RecommendationKind, SuggestedField, advice_object_path, analyze_query,
    format_advice_bucket_utc, load_cluster_advice_summaries, merge_cluster_advice,
    normalize_filter_shape, write_node_advice_summary,
};
use crate::catalog::{
    FeedImagePolicy, IndexScope, KeyLevelDef, KeyLevelKind, KeyspaceSchema, KeyspaceState,
};
use crate::cel::CelProgram;
use crate::coord::RetentionClass;

fn sample_schema() -> KeyspaceSchema {
    KeyspaceSchema {
        generation: NonZeroU64::MIN,
        keyspace_id: KeyspaceId::new(1).unwrap(),
        namespace: "shop".into(),
        keyspace: "orders".into(),
        schema_version: NonZeroU64::MIN,
        state_version: NonZeroU64::MIN,
        state: KeyspaceState::Active,
        purge_after_ms: None,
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
        indexes: Vec::new(),
        updated_at_ms: 1,
    }
}

#[test]
fn normalize_filter_shape_strips_all_literal_values() {
    let prog = CelProgram::compile(
        r#"doc.email == "alice@secret.example" && doc.total > 4200 && key[0] == "tenant-secret""#,
    )
    .unwrap();
    let normalized = normalize_filter_shape(prog.ast());
    assert!(!normalized.contains("alice@secret.example"));
    assert!(!normalized.contains("4200"));
    assert!(!normalized.contains("tenant-secret"));
    assert!(normalized.contains("doc.email == ?"));
    assert!(normalized.contains("doc.total > ?"));
    assert!(normalized.contains("key[0] == ?"));
}

#[test]
fn analyze_query_emits_potential_local_index_key_rewrite_and_consistency_hints() {
    let schema = sample_schema();
    let prog =
        CelProgram::compile(r#"doc.total > 500 && doc.status == "open" && key[1] == "ord-9""#)
            .unwrap();
    let metrics = QueryMetricsSummary {
        keys_examined: 500,
        docs_returned: 10,
        used_index: false,
        index_name: None,
        linearizable: true,
    };
    let recs = analyze_query(&schema, 1, Some(&prog), &metrics);

    assert!(recs.iter().any(|r| matches!(
        r.kind,
        RecommendationKind::KeyPatternRewrite { key_index: 1 }
    )));
    assert!(
        recs.iter()
            .any(|r| matches!(r.kind, RecommendationKind::Consistency))
    );
    let pot = recs
        .iter()
        .find_map(|r| match &r.kind {
            RecommendationKind::PotentialIndex {
                suggested_name,
                scope,
                key_levels,
                schema_snippet,
                ..
            } => Some((suggested_name, scope, key_levels, schema_snippet)),
            _ => None,
        })
        .expect("potential index recommendation");
    // Exact group_depth prefix -> Local index starting with $key.tenant, then equality (status), then range (total).
    assert_eq!(*pot.1, IndexScope::Local);
    assert_eq!(pot.0, "by_status_total");
    assert_eq!(pot.2[0].source_expr, "$key.tenant");
    assert_eq!(pot.2[1].source_expr, "$.status");
    assert_eq!(pot.2[2].source_expr, "$.total");
    assert!(pot.3.contains("by_status_total"));
}

#[test]
fn analyze_query_skips_index_suggestion_below_waste_threshold() {
    let schema = sample_schema();
    let prog = CelProgram::compile(r#"doc.status == "open""#).unwrap();
    let low_waste = QueryMetricsSummary {
        keys_examined: 20,
        docs_returned: 1,
        used_index: false,
        index_name: None,
        linearizable: false,
    };
    let recs = analyze_query(&schema, 0, Some(&prog), &low_waste);
    assert!(
        !recs
            .iter()
            .any(|r| matches!(r.kind, RecommendationKind::PotentialIndex { .. }))
    );
}

#[tokio::test]
async fn cluster_advice_storage_enforces_7d_retention_and_ranks_deterministically() {
    let store = MemoryObjectStore::new(Redundancy::MultiZone);
    let schema = sample_schema();
    let now_ms = 1_750_000_000_000_u64;
    let bucket = format_advice_bucket_utc(now_ms);
    let path = advice_object_path(NonZeroU64::MIN, "node-a", &bucket).unwrap();
    assert!(path.as_str().starts_with("gen-1/advice/node-a/"));

    let recent_a = NodeAdviceSummary {
        generation: NonZeroU64::MIN,
        node_id: "node-a".into(),
        bucket_utc: bucket.clone(),
        captured_at_ms: now_ms,
        shapes: vec![
            QueryShapeSample {
                namespace: "shop".into(),
                keyspace: "orders".into(),
                normalized_filter: "(doc.status == ?)".into(),
                pattern_prefix_depth: 0,
                predicate_fields: vec![SuggestedField {
                    field_path: "status".into(),
                    is_equality: true,
                    inferred_type: KeyLevelKind::String,
                }],
                observed_scans: 5,
                total_keys_examined: 2_000,
                total_docs_returned: 20,
            },
            QueryShapeSample {
                namespace: "shop".into(),
                keyspace: "orders".into(),
                normalized_filter: "(doc.region == ?)".into(),
                pattern_prefix_depth: 1,
                predicate_fields: vec![SuggestedField {
                    field_path: "region".into(),
                    is_equality: true,
                    inferred_type: KeyLevelKind::String,
                }],
                observed_scans: 10,
                total_keys_examined: 10_000,
                total_docs_returned: 50,
            },
        ],
    };
    let expired = NodeAdviceSummary {
        generation: NonZeroU64::MIN,
        node_id: "node-old".into(),
        bucket_utc: "20200101T0000".into(),
        captured_at_ms: now_ms.saturating_sub(ADVICE_RETENTION_MS + 1),
        shapes: vec![QueryShapeSample {
            namespace: "shop".into(),
            keyspace: "orders".into(),
            normalized_filter: "(doc.stale == ?)".into(),
            pattern_prefix_depth: 0,
            predicate_fields: vec![SuggestedField {
                field_path: "stale".into(),
                is_equality: true,
                inferred_type: KeyLevelKind::String,
            }],
            observed_scans: 100,
            total_keys_examined: 999_999,
            total_docs_returned: 1,
        }],
    };
    assert!(write_node_advice_summary(&store, &recent_a).await.unwrap());
    // Idempotent duplicate write returns false without error.
    assert!(!write_node_advice_summary(&store, &recent_a).await.unwrap());
    assert!(write_node_advice_summary(&store, &expired).await.unwrap());

    let loaded = load_cluster_advice_summaries(&store, NonZeroU64::MIN, now_ms)
        .await
        .unwrap();
    assert_eq!(loaded.len(), 1);
    let recs = merge_cluster_advice(&schema, &loaded, 5);
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].suggested_name, "by_region");
    assert_eq!(recs[0].scope, IndexScope::Local);
    assert_eq!(recs[1].suggested_name, "by_status");
    assert_eq!(recs[1].scope, IndexScope::Global);
}
