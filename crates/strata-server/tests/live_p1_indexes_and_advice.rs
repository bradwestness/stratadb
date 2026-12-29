//! Live end-to-end tests for PR 4: synchronous local secondary index maintenance (`Put`, `Patch`,
//! `Delete`, `Batch`), online global secondary index builder/maintainer (`Building` -> `Active` ->
//! `Dropping`), `Scan.index_hint` / `Explain.index_hint`, and live `GetIndexAdvice`.

use std::time::Duration;

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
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

fn any_matcher() -> v1::KeyComponentMatcher {
    v1::KeyComponentMatcher {
        matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
    }
}

async fn connect_all(
    uri: String,
) -> (
    StrataAdminClient<Channel>,
    StrataDataClient<Channel>,
    StrataFeedClient<Channel>,
) {
    let a = StrataAdminClient::connect(uri.clone())
        .await
        .expect("admin");
    let d = StrataDataClient::connect(uri.clone()).await.expect("data");
    let f = StrataFeedClient::connect(uri).await.expect("feed");
    (a, d, f)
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

fn local_status_index() -> v1::IndexSpec {
    v1::IndexSpec {
        name: "by_status".to_owned(),
        scope: v1::IndexScope::Local as i32,
        key_levels: vec![
            idx_lvl("tenant", "$key.tenant"),
            idx_lvl("status", "$.status"),
        ],
        state: v1::IndexState::Active as i32,
    }
}

fn global_region_index() -> v1::IndexSpec {
    v1::IndexSpec {
        name: "by_region".to_owned(),
        scope: v1::IndexScope::Global as i32,
        key_levels: vec![idx_lvl("region", "$.region")],
        state: v1::IndexState::Building as i32,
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

async fn scan_with_index(
    data: &mut StrataDataClient<Channel>,
    ns: &str,
    ks: &str,
    index_name: &str,
    matchers: Vec<v1::KeyComponentMatcher>,
) -> v1::ScanResponse {
    data.scan(v1::ScanRequest {
        keyspace: Some(ks_ref(ns, ks)),
        pattern: Some(v1::KeyPattern {
            components: matchers,
        }),
        index_hint: Some(index_name.to_owned()),
        include_metrics: true,
        ..v1::ScanRequest::default()
    })
    .await
    .expect("index scan")
    .into_inner()
}

async fn apply_orders_indexes(admin: &mut StrataAdminClient<Channel>, indexes: Vec<v1::IndexSpec>) {
    admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "acct".to_owned(),
            keyspaces: vec![orders_spec("acct", "orders", indexes)],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("apply acct.orders schema");
}

async fn patch_status(
    data: &mut StrataDataClient<Channel>,
    key: &[&str],
    status_json: &'static [u8],
    precondition_cel: Option<&str>,
) -> Result<v1::PatchResponse, tonic::Status> {
    data.patch(v1::PatchRequest {
        keyspace: Some(ks_ref("shop", "orders")),
        key: Some(str_key(key)),
        ops: vec![v1::PatchOp {
            op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                path: "/status".to_owned(),
                json_value: Bytes::from_static(status_json),
            })),
        }],
        precondition_cel: precondition_cel.map(str::to_owned),
        ..v1::PatchRequest::default()
    })
    .await
    .map(tonic::Response::into_inner)
}

async fn count_local_status(data: &mut StrataDataClient<Channel>, status: &str) -> usize {
    scan_with_index(
        data,
        "shop",
        "orders",
        "by_status",
        vec![exact_matcher("t1"), exact_matcher(status)],
    )
    .await
    .documents
    .len()
}

#[tokio::test]
async fn local_index_maintained_atomically_on_put_patch_delete_batch_and_isolated_from_user_views()
{
    let dir = TempDir::new().expect("tempdir");
    let node = start_node("idx-local", dir.path()).await;
    let (mut admin, mut data, mut feed) = connect_all(node.endpoint_uri()).await;

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("shop", "orders", vec![local_status_index()])),
            if_not_exists: false,
        })
        .await
        .expect("create shop.orders with local index");

    put_doc(
        &mut data,
        "shop",
        "orders",
        &["t1", "o1"],
        r#"{"status":"open","amt":10}"#,
    )
    .await;
    put_doc(
        &mut data,
        "shop",
        "orders",
        &["t1", "o2"],
        r#"{"status":"paid","amt":20}"#,
    )
    .await;

    // Local index scan sees o1 under "open" and o2 under "paid".
    let open = scan_with_index(
        &mut data,
        "shop",
        "orders",
        "by_status",
        vec![exact_matcher("t1"), exact_matcher("open")],
    )
    .await;
    assert_eq!(open.documents.len(), 1);
    assert!(
        open.metrics
            .as_ref()
            .is_some_and(|m| m.used_index && m.index_name == "by_status")
    );

    // Patch transitions o1 from "open" -> "paid"; failed precondition must leave index unchanged.
    let fail = patch_status(
        &mut data,
        &["t1", "o1"],
        br#""cancelled""#,
        Some("doc.amt == 999"),
    )
    .await
    .expect_err("failed precondition");
    assert_eq!(fail.code(), Code::FailedPrecondition);

    patch_status(&mut data, &["t1", "o1"], br#""paid""#, None)
        .await
        .expect("patch o1 -> paid");

    assert_eq!(count_local_status(&mut data, "open").await, 0);
    assert_eq!(count_local_status(&mut data, "paid").await, 2);

    let batch_resp = data
        .batch(v1::BatchRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(ks_ref("shop", "orders")),
                        key: Some(str_key(&["t1", "o3"])),
                        json: Bytes::from_static(br#"{"status":"shipped","amt":30}"#),
                        ..v1::PutRequest::default()
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Delete(v1::DeleteRequest {
                        keyspace: Some(ks_ref("shop", "orders")),
                        key: Some(str_key(&["t1", "o2"])),
                        ..v1::DeleteRequest::default()
                    })),
                },
            ],
            ..v1::BatchRequest::default()
        })
        .await
        .expect("batch")
        .into_inner();
    assert_eq!(batch_resp.results.len(), 2);
    assert_eq!(count_local_status(&mut data, "shipped").await, 1);
    assert_eq!(count_local_status(&mut data, "paid").await, 1);
    verify_local_index_isolation(&mut admin, &mut data, &mut feed).await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_local_index_isolation(
    admin: &mut StrataAdminClient<Channel>,
    data: &mut StrataDataClient<Channel>,
    feed: &mut StrataFeedClient<Channel>,
) {
    let normal_scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_matcher("t1"), any_matcher()],
            }),
            ..v1::ScanRequest::default()
        })
        .await
        .expect("normal scan")
        .into_inner();
    assert_eq!(
        normal_scan.documents.len(),
        2,
        "only o1 and o3, no index keys"
    );

    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("routing")
        .into_inner();
    let pid = routing.partitions[0].partition_id.clone();

    let mut snap = data
        .snapshot(v1::SnapshotRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            partition_id: pid.clone(),
            ..v1::SnapshotRequest::default()
        })
        .await
        .expect("snapshot")
        .into_inner();
    let mut snap_count = 0;
    while let Some(chunk) = snap.message().await.expect("chunk") {
        snap_count += chunk.documents.len();
    }
    assert_eq!(snap_count, 2, "snapshot must exclude local index entries");

    let mut sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            partition_id: pid,
            consumer_group: "cg_local_iso".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 32,
        })
        .await
        .expect("subscribe")
        .into_inner();
    for _ in 0..5 {
        let item = tokio::time::timeout(Duration::from_secs(3), sub.message())
            .await
            .expect("feed timeout")
            .expect("feed ok")
            .expect("feed item");
        if let Some(v1::subscribe_item::Item::Change(ch)) = item.item {
            assert!(
                !strata_node::index::is_local_index_key(&ch.encoded_key),
                "change feed must never emit internal local index mutations"
            );
        }
    }
}

#[tokio::test]
async fn global_index_online_build_tail_explain_drop_and_live_index_advice() {
    let dir = TempDir::new().expect("tempdir");
    let node = start_node("idx-global", dir.path()).await;
    let (mut admin, mut data, _) = connect_all(node.endpoint_uri()).await;

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("acct", "orders", Vec::new())),
            if_not_exists: false,
        })
        .await
        .expect("create acct.orders");
    for i in 0..25 {
        let region = if i == 7 { "eu-central" } else { "us-east" };
        let body = format!(r#"{{"region":"{region}","priority":"high"}}"#);
        put_doc(
            &mut data,
            "acct",
            "orders",
            &["t1", &format!("ord-{i:02}")],
            &body,
        )
        .await;
    }

    let filtered = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("acct", "orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![any_matcher()],
            }),
            filter_cel: Some(r#"doc.region == "eu-central""#.to_owned()),
            include_metrics: true,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("filtered scan")
        .into_inner();
    assert_eq!(filtered.documents.len(), 1);
    assert!(
        node.context()
            .flush_advice_summary_once()
            .await
            .expect("flush advice")
    );

    let advice = admin
        .get_index_advice(v1::GetIndexAdviceRequest {
            keyspace: Some(ks_ref("acct", "orders")),
        })
        .await
        .expect("get_index_advice")
        .into_inner();
    assert!(
        !advice.recommendations.is_empty(),
        "expected live index advice"
    );
    assert!(advice.recommendations[0].observed_scans >= 1);
    assert!(!advice.recommendations[0].rationale.contains("eu-central"));

    apply_orders_indexes(&mut admin, vec![global_region_index()]).await;
    verify_global_index_lifecycle(&node, &mut admin, &mut data).await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_global_index_lifecycle(
    node: &RunningNode,
    admin: &mut StrataAdminClient<Channel>,
    data: &mut StrataDataClient<Channel>,
) {
    let ctx = node.context();
    ctx.run_index_maintenance_once().await.expect("backfill");
    let eu = || vec![exact_matcher("eu-central")];
    let backfilled = scan_with_index(data, "acct", "orders", "by_region", eu()).await;
    assert_eq!(backfilled.documents.len(), 1);
    assert!(backfilled.metrics.as_ref().is_some_and(|m| m.used_index));

    put_doc(
        data,
        "acct",
        "orders",
        &["t2", "ord-live"],
        r#"{"region":"eu-central"}"#,
    )
    .await;
    ctx.run_index_maintenance_once().await.expect("tail feed");
    assert_eq!(
        scan_with_index(data, "acct", "orders", "by_region", eu())
            .await
            .documents
            .len(),
        2
    );

    let plan = data
        .explain(v1::ExplainRequest {
            keyspace: Some(ks_ref("acct", "orders")),
            pattern: Some(v1::KeyPattern { components: eu() }),
            index_hint: Some("by_region".to_owned()),
            reverse: false,
            filter_cel: None,
        })
        .await
        .expect("explain with global index_hint")
        .into_inner();
    assert_eq!(plan.mode, v1::ScanPlanMode::Prefix as i32);

    apply_orders_indexes(admin, Vec::new()).await;
    ctx.run_index_maintenance_once()
        .await
        .expect("cleanup drop");
    let described = admin
        .describe_keyspace(v1::DescribeKeyspaceRequest {
            keyspace: Some(ks_ref("acct", "orders")),
        })
        .await
        .expect("describe after drop")
        .into_inner();
    assert_eq!(described.spec.unwrap().indexes, Vec::<v1::IndexSpec>::new());
}
