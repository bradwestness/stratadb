//! Live HTTP/2 gRPC tests for `StrataAdmin::GetIndexAdvice`.

use std::num::NonZeroU64;

use strata_node::advice::{
    NodeAdviceSummary, QueryShapeSample, SuggestedField, format_advice_bucket_utc,
    write_node_advice_summary,
};
use strata_node::catalog::KeyLevelKind;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::{Clock, Env};
use tempfile::TempDir;

fn make_summary(
    node_id: &str,
    bucket: &str,
    now_ms: u64,
    scans: u64,
    examined: u64,
    returned: u64,
) -> NodeAdviceSummary {
    NodeAdviceSummary {
        generation: NonZeroU64::MIN,
        node_id: node_id.into(),
        bucket_utc: bucket.into(),
        captured_at_ms: now_ms,
        shapes: vec![QueryShapeSample {
            namespace: "default".into(),
            keyspace: "orders".into(),
            normalized_filter: "(doc.status == ?)".into(),
            pattern_prefix_depth: 1,
            predicate_fields: vec![SuggestedField {
                field_path: "status".into(),
                is_equality: true,
                inferred_type: KeyLevelKind::String,
            }],
            observed_scans: scans,
            total_keys_examined: examined,
            total_docs_returned: returned,
        }],
    }
}

#[tokio::test]
async fn live_grpc_get_index_advice_merges_and_ranks_node_summaries() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("adv-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let _ = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(v1::KeyspaceRef {
                    namespace: "default".to_owned(),
                    keyspace: "orders".to_owned(),
                }),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "tenant".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "order_id".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                ],
                group_depth: 1,
                feed_images: v1::FeedImageMode::NewAndOld as i32,
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: true,
        })
        .await
        .expect("create keyspace");

    let now_ms = node.context().env.clock().wall().0 / 1_000;
    let bucket = format_advice_bucket_utc(now_ms);
    let summary_a = make_summary("node-a", &bucket, now_ms, 7, 4_000, 40);
    let summary_b = make_summary("node-b", &bucket, now_ms, 3, 2_000, 20);
    let store = node.context().env.primary_store();
    write_node_advice_summary(store, &summary_a)
        .await
        .expect("write summary_a");
    write_node_advice_summary(store, &summary_b)
        .await
        .expect("write summary_b");

    let resp = admin
        .get_index_advice(v1::GetIndexAdviceRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: "default".to_owned(),
                keyspace: "orders".to_owned(),
            }),
        })
        .await
        .expect("get_index_advice")
        .into_inner();
    assert_eq!(resp.recommendations.len(), 1);
    let rec = &resp.recommendations[0];
    assert_eq!(rec.suggested_name, "by_status");
    assert_eq!(rec.recommended_scope, v1::IndexScope::Local as i32);
    assert_eq!(rec.observed_scans, 10);
    assert_eq!(rec.key_levels.len(), 2);
    assert_eq!(rec.key_levels[0].source_expr, "$key.tenant");
    assert_eq!(rec.key_levels[1].source_expr, "$.status");

    node.shutdown().await.expect("shutdown");
}
