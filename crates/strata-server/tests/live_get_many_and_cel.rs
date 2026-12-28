//! Live HTTP/2 gRPC tests for `StrataData::Scan` with CEL filter pushdown (`S2`) and
//! `StrataData::GetMany`.

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tokio_stream::StreamExt;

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

async fn seed_catalog_dataset(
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
                        name: "category".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "sku".to_owned(),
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

    let docs = [
        (
            "electronics",
            "tv-1",
            r#"{"price": 24999, "status": "active", "tags": ["sale", "4k"]}"#,
        ),
        (
            "electronics",
            "tv-2",
            r#"{"price": 59999.5, "status": "active", "tags": ["oled"]}"#,
        ),
        (
            "electronics",
            "bad-price",
            r#"{"price": "not-a-number", "status": "active", "tags": ["sale"]}"#,
        ),
        (
            "books",
            "b-1",
            r#"{"price": 1999, "status": "active", "tags": ["rust"]}"#,
        ),
    ];
    for (cat, sku, json) in docs {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&[cat, sku])),
            json: Bytes::from(json),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put doc");
    }
}

#[tokio::test]
async fn live_grpc_scan_cel_pushdown_and_filter_errors_header() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cel-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    seed_catalog_dataset(&mut admin, &mut data).await;

    // Cross-numeric comparison + key component predicate; `bad-price` triggers a runtime type
    // error, must be excluded without aborting, and must report `strata-filter-errors: 1`.
    let resp = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("default", "default")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_matcher("electronics"), any_matcher()],
            }),
            filter_cel: Some(
                r#"doc.price < 30000.0 && key[0] == "electronics" && has(doc.tags)"#.to_owned(),
            ),
            include_metrics: true,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan with cel");

    let err_header = resp
        .metadata()
        .get("strata-filter-errors")
        .and_then(|v| v.to_str().ok());
    assert_eq!(err_header, Some("1"));
    let body = resp.into_inner();
    assert_eq!(body.documents.len(), 1);
    let key = body.documents[0].key.as_ref().expect("doc key");
    assert_eq!(key.components[1], str_val("tv-1"));
    let metrics = body.metrics.expect("metrics");
    assert_eq!(metrics.keys_examined, 3);
    assert_eq!(metrics.docs_returned, 1);

    // Invalid CEL syntax is rejected up front with INVALID_ARGUMENT.
    let err = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("default", "default")),
            filter_cel: Some("doc.price <".to_owned()),
            ..v1::ScanRequest::default()
        })
        .await
        .expect_err("invalid cel must fail");
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn live_grpc_get_many_preserves_order_duplicates_misses_and_cel() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("gm-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    seed_catalog_dataset(&mut admin, &mut data).await;

    let resp = data
        .get_many(v1::GetManyRequest {
            keyspace: Some(ks_ref("default", "default")),
            keys: vec![
                str_key(&["books", "b-1"]),
                str_key(&["electronics", "missing"]),
                str_key(&["electronics", "tv-1"]),
                str_key(&["books", "b-1"]),
                str_key(&["electronics", "tv-2"]),
            ],
            consistency: v1::ReadConsistency::Linearizable as i32,
            filter_cel: Some("doc.price < 30000".to_owned()),
        })
        .await
        .expect("get_many");

    let mut stream = resp.into_inner();
    let mut items = Vec::new();
    while let Some(item) = stream.next().await {
        items.push(item.expect("stream item"));
    }

    assert_eq!(items.len(), 5);
    assert_eq!(
        items.iter().map(|i| i.request_index).collect::<Vec<_>>(),
        vec![0, 1, 2, 3, 4]
    );
    assert!(items[0].document.is_some());
    assert!(items[1].document.is_none());
    assert!(items[2].document.is_some());
    assert!(items[3].document.is_some());
    // Filtered out by `doc.price < 30000`:
    assert!(items[4].document.is_none());
    let read_pos = items[0].read_position.expect("read_position");
    assert!(read_pos.position > 0);
    assert!(items.iter().all(|i| i.read_position == Some(read_pos)));

    node.shutdown().await.expect("shutdown");
}
