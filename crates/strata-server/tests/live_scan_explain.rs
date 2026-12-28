//! Live HTTP/2 gRPC tests for `StrataData::Scan` and `StrataData::Explain`.

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;

fn ks_ref(namespace: &str, keyspace: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
    }
}

fn str_val(s: &str) -> v1::KeyValue {
    v1::KeyValue {
        value: Some(v1::key_value::Value::StringValue(s.to_owned())),
    }
}

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts.iter().map(|p| str_val(p)).collect(),
    }
}

fn exact_matcher(s: &str) -> v1::KeyComponentMatcher {
    v1::KeyComponentMatcher {
        matcher: Some(v1::key_component_matcher::Matcher::Exact(str_val(s))),
    }
}

fn any_matcher() -> v1::KeyComponentMatcher {
    v1::KeyComponentMatcher {
        matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
    }
}

async fn seed_scan_dataset(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    data: &mut StrataDataClient<tonic::transport::Channel>,
) {
    let _ = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(ks_ref("default", "default")),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "region".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "customer".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "kind".to_owned(),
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
        .expect("create catalog");

    for (r, c, k) in [
        ("us", "c1", "header"),
        ("us", "c1", "line-1"),
        ("us", "c2", "header"),
        ("us", "c2", "line-1"),
        ("us", "c3", "header"),
        ("eu", "c1", "header"),
    ] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&[r, c, k])),
            json: Bytes::from(format!(r#"{{"c":"{c}","k":"{k}"}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put doc");
    }
}

#[tokio::test]
async fn live_grpc_scan_prefix_skip_scan_reverse_pagination_and_explain() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("scan-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    seed_scan_dataset(&mut admin, &mut data).await;

    // Explain wildcard skip-scan: ["us", *, "header"].
    let skip_pattern = v1::KeyPattern {
        components: vec![exact_matcher("us"), any_matcher(), exact_matcher("header")],
    };
    let explain = data
        .explain(v1::ExplainRequest {
            keyspace: Some(ks_ref("default", "default")),
            pattern: Some(skip_pattern.clone()),
            reverse: false,
            ..v1::ExplainRequest::default()
        })
        .await
        .expect("explain")
        .into_inner();
    assert_eq!(explain.mode, v1::ScanPlanMode::SkipScan as i32);
    assert_eq!(explain.skip_levels, vec![1]);
    assert_eq!(explain.skip_scan_fallback_threshold, 64);
    assert_eq!(explain.pruned_partition_ids.len(), 1);

    // Paginated skip-scan with page size 2 and include_metrics = true.
    let page1 = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("default", "default")),
            pattern: Some(skip_pattern.clone()),
            limit: 2,
            include_metrics: true,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan page 1")
        .into_inner();
    assert_eq!(page1.documents.len(), 2);
    assert!(!page1.next_page_token.is_empty());
    assert!(page1.metrics.is_some());

    let page2 = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("default", "default")),
            pattern: Some(skip_pattern),
            limit: 2,
            page_token: page1.next_page_token,
            include_metrics: true,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan page 2")
        .into_inner();
    assert_eq!(page2.documents.len(), 1);
    assert!(page2.next_page_token.is_empty());

    // Reverse prefix scan on ["us"] returns all 5 "us" docs in descending order.
    let rev = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("default", "default")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_matcher("us")],
            }),
            limit: 10,
            reverse: true,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("reverse scan")
        .into_inner();
    assert_eq!(rev.documents.len(), 5);
    assert!(rev.documents[0].encoded_key > rev.documents[4].encoded_key);

    node.shutdown().await.expect("shutdown");
}
