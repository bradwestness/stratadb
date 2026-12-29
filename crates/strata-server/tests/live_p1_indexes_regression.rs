//! Targeted regression tests for PR 4 secondary indexes:
//! - Wire rejection of reserved `\x01idx:` key components on `Put`/`Scan`
//! - Multi-partition split source keyspace with global secondary index build & scan
//! - Online local secondary index `Building` -> backfill -> `Active` -> `Dropping` -> purge

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tonic::Code;
use tonic::transport::Channel;

fn ks_ref(ns: &str, ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: ns.to_owned(),
        keyspace: ks.to_owned(),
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

fn orders_spec(ns: &str, ks: &str, indexes: Vec<v1::IndexSpec>) -> v1::KeyspaceSpec {
    let lvl = |name: &str| v1::KeyLevelSpec {
        name: name.to_owned(),
        level_type: v1::KeyLevelType::String as i32,
    };
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ns, ks)),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![lvl("tenant"), lvl("order_id")],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        indexes,
        ..v1::KeyspaceSpec::default()
    }
}

fn idx_lvl(name: &str, source_expr: &str) -> v1::IndexKeyLevelSpec {
    v1::IndexKeyLevelSpec {
        name: name.to_owned(),
        level_type: v1::KeyLevelType::String as i32,
        source_expr: source_expr.to_owned(),
    }
}

async fn start_node(id: &str, dir: &std::path::Path) -> RunningNode {
    let mut cfg = dev_config(id.to_owned(), "local".to_owned(), dir, true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    RunningNode::start(cfg).await.expect("start node")
}

async fn put_doc(data: &mut StrataDataClient<Channel>, ns: &str, ks: &str, k: &[&str], json: &str) {
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref(ns, ks)),
        key: Some(str_key(k)),
        json: Bytes::from(json.to_owned()),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put doc");
}

async fn assert_wire_rejects_reserved_prefix(data: &mut StrataDataClient<Channel>) {
    let bad_put = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("reg", "orders")),
            key: Some(str_key(&["t1", "\x01idx:by_status"])),
            json: Bytes::from_static(br#"{"status":"spoof"}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect_err("reserved prefix must fail");
    assert_eq!(bad_put.code(), Code::InvalidArgument);

    let bad_scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("reg", "orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_matcher("t1"), exact_matcher("\x01idx:by_status")],
            }),
            ..v1::ScanRequest::default()
        })
        .await
        .expect_err("reserved scan prefix must fail");
    assert_eq!(bad_scan.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn wire_rejects_reserved_local_index_prefix_and_local_index_backfills_and_purges() {
    let dir = TempDir::new().expect("tempdir");
    let node = start_node("idx-reg-local", dir.path()).await;
    let uri = node.endpoint_uri();
    let mut admin = StrataAdminClient::connect(uri.clone())
        .await
        .expect("admin");
    let mut data = StrataDataClient::connect(uri).await.expect("data");

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("reg", "orders", Vec::new())),
            if_not_exists: false,
        })
        .await
        .expect("create reg.orders");

    assert_wire_rejects_reserved_prefix(&mut data).await;

    // Seed docs before adding a Building local index, then backfill -> Active -> Drop -> purge.
    put_doc(
        &mut data,
        "reg",
        "orders",
        &["t1", "o1"],
        r#"{"status":"open"}"#,
    )
    .await;
    put_doc(
        &mut data,
        "reg",
        "orders",
        &["t1", "o2"],
        r#"{"status":"closed"}"#,
    )
    .await;

    let local_building = v1::IndexSpec {
        name: "by_status".to_owned(),
        scope: v1::IndexScope::Local as i32,
        key_levels: vec![
            idx_lvl("tenant", "$key.tenant"),
            idx_lvl("status", "$.status"),
        ],
        state: v1::IndexState::Building as i32,
    };
    admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "reg".to_owned(),
            keyspaces: vec![orders_spec("reg", "orders", vec![local_building])],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("add building local index");

    node.context()
        .run_index_maintenance_once()
        .await
        .expect("backfill local index");

    let hit = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("reg", "orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_matcher("t1"), exact_matcher("open")],
            }),
            index_hint: Some("by_status".to_owned()),
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan active local index")
        .into_inner();
    assert_eq!(hit.documents.len(), 1);

    // Dropping the index removes it after background purge.
    admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "reg".to_owned(),
            keyspaces: vec![orders_spec("reg", "orders", Vec::new())],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("drop local index");
    node.context()
        .run_index_maintenance_once()
        .await
        .expect("purge local index");

    let described = admin
        .describe_keyspace(v1::DescribeKeyspaceRequest {
            keyspace: Some(ks_ref("reg", "orders")),
        })
        .await
        .expect("describe")
        .into_inner();
    assert_eq!(described.spec.unwrap().indexes, Vec::<v1::IndexSpec>::new());

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn global_index_scans_all_split_source_partitions() {
    let dir = TempDir::new().expect("tempdir");
    let node = start_node("idx-reg-split", dir.path()).await;
    let uri = node.endpoint_uri();
    let mut admin = StrataAdminClient::connect(uri.clone())
        .await
        .expect("admin");
    let mut data = StrataDataClient::connect(uri).await.expect("data");

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("multi", "orders", Vec::new())),
            if_not_exists: false,
        })
        .await
        .expect("create multi.orders");

    put_doc(
        &mut data,
        "multi",
        "orders",
        &["alpha", "o1"],
        r#"{"region":"emea"}"#,
    )
    .await;
    put_doc(
        &mut data,
        "multi",
        "orders",
        &["zulu", "o2"],
        r#"{"region":"emea"}"#,
    )
    .await;

    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("multi", "orders")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("routing")
        .into_inner();
    let parent_id = routing.partitions[0].partition_id.clone();

    // Split between "alpha" and "zulu" using encoded key tuple ["m"].
    let split_key =
        strata_keys::encode_tuple(&[strata_keys::KeyElement::str("m")]).expect("encode split key");
    admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(ks_ref("multi", "orders")),
            partition_id: parent_id,
            split_key: Some(split_key),
            left_child_id: "multi-orders-left".to_owned(),
            right_child_id: "multi-orders-right".to_owned(),
        })
        .await
        .expect("split multi.orders");

    // Add a new doc on the right child after split, then build global index across both children.
    put_doc(
        &mut data,
        "multi",
        "orders",
        &["zulu", "o3"],
        r#"{"region":"emea"}"#,
    )
    .await;

    let global_idx = v1::IndexSpec {
        name: "by_region".to_owned(),
        scope: v1::IndexScope::Global as i32,
        key_levels: vec![idx_lvl("region", "$.region")],
        state: v1::IndexState::Building as i32,
    };
    admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "multi".to_owned(),
            keyspaces: vec![orders_spec("multi", "orders", vec![global_idx])],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("add global index");

    node.context()
        .run_index_maintenance_once()
        .await
        .expect("backfill global index across split partitions");

    let hit = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("multi", "orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_matcher("emea")],
            }),
            index_hint: Some("by_region".to_owned()),
            include_metrics: true,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("global scan across split children")
        .into_inner();
    assert_eq!(hit.documents.len(), 3);
    assert!(hit.metrics.as_ref().is_some_and(|m| m.used_index));

    node.shutdown().await.expect("shutdown");
}
