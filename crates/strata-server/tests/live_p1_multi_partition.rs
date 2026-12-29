//! Live end-to-end tests for PR 3: multi-keyspace runtime mounting, `EnsureConsumer`
//! internal keyspaces, live post-split child mounting + restart persistence, and physical purge.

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

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|p| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*p).to_owned())),
            })
            .collect(),
    }
}

fn any_pattern() -> v1::KeyPattern {
    v1::KeyPattern {
        components: vec![v1::KeyComponentMatcher {
            matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
        }],
    }
}

fn simple_spec(ns: &str, ks: &str) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ns, ks)),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![
            v1::KeyLevelSpec {
                name: "tenant".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
            },
            v1::KeyLevelSpec {
                name: "id".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
            },
        ],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        ..v1::KeyspaceSpec::default()
    }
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

async fn verify_billing_data_and_feed(
    admin: &mut StrataAdminClient<Channel>,
    data: &mut StrataDataClient<Channel>,
    feed: &mut StrataFeedClient<Channel>,
) {
    data.patch(v1::PatchRequest {
        keyspace: Some(ks_ref("billing", "invoices")),
        key: Some(str_key(&["t1", "k1"])),
        ops: vec![v1::PatchOp {
            op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                path: "/paid".to_owned(),
                json_value: Bytes::from_static(b"true"),
            })),
        }],
        ..v1::PatchRequest::default()
    })
    .await
    .expect("patch billing");

    let got = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("billing", "invoices")),
            key: Some(str_key(&["t1", "k1"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect("get billing")
        .into_inner();
    let doc = got.document.expect("billing doc found");
    assert!(
        std::str::from_utf8(&doc.json)
            .unwrap()
            .contains("\"paid\":true")
    );

    let scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("billing", "invoices")),
            pattern: Some(any_pattern()),
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan billing")
        .into_inner();
    assert_eq!(scan.documents.len(), 1);

    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("billing", "invoices")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("billing routing")
        .into_inner();
    let billing_pid = routing.partitions[0].partition_id.clone();

    let mut snap = data
        .snapshot(v1::SnapshotRequest {
            keyspace: Some(ks_ref("billing", "invoices")),
            partition_id: billing_pid.clone(),
            ..v1::SnapshotRequest::default()
        })
        .await
        .expect("snapshot billing")
        .into_inner();
    let mut snap_docs = 0;
    while let Some(chunk) = snap.message().await.expect("snap chunk") {
        snap_docs += chunk.documents.len();
    }
    assert_eq!(snap_docs, 1);

    let mut sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("billing", "invoices")),
            partition_id: billing_pid,
            consumer_group: "worker".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 10,
        })
        .await
        .expect("subscribe billing")
        .into_inner();
    let first = tokio::time::timeout(std::time::Duration::from_secs(3), sub.message())
        .await
        .expect("feed timeout")
        .expect("feed ok")
        .expect("feed item");
    assert!(matches!(
        first.item,
        Some(v1::subscribe_item::Item::Change(_))
    ));
}

async fn verify_consumer_internal_keyspaces(
    admin: &mut StrataAdminClient<Channel>,
    data: &mut StrataDataClient<Channel>,
) {
    let ensured = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref("billing", "invoices")),
            consumer_group: "worker".to_owned(),
            ..v1::EnsureConsumerRequest::default()
        })
        .await
        .expect("ensure_consumer")
        .into_inner();
    for internal_ks in [ensured.lease_keyspace, ensured.deadletter_keyspace] {
        put_doc(
            data,
            "billing",
            &internal_ks,
            &["p0", "item1"],
            r#"{"owner":"w1"}"#,
        )
        .await;
        let g = data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("billing", &internal_ks)),
                key: Some(str_key(&["p0", "item1"])),
                ..v1::GetRequest::default()
            })
            .await
            .expect("get internal consumer keyspace")
            .into_inner();
        assert!(g.document.is_some());
    }
}

#[tokio::test]
async fn live_multi_keyspace_consumer_internal_keyspaces_and_physical_purge() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("mp-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("feed");

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(simple_spec("billing", "invoices")),
            if_not_exists: true,
        })
        .await
        .expect("create billing.invoices");
    admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "analytics".to_owned(),
            keyspaces: vec![simple_spec("analytics", "events")],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("apply analytics.events");

    put_doc(
        &mut data,
        "default",
        "default",
        &["t1", "k1"],
        r#"{"src":"default"}"#,
    )
    .await;
    put_doc(
        &mut data,
        "billing",
        "invoices",
        &["t1", "k1"],
        r#"{"src":"billing","amount":42}"#,
    )
    .await;
    put_doc(
        &mut data,
        "analytics",
        "events",
        &["t1", "k1"],
        r#"{"src":"analytics"}"#,
    )
    .await;

    verify_billing_data_and_feed(&mut admin, &mut data, &mut feed).await;
    verify_consumer_internal_keyspaces(&mut admin, &mut data).await;
    verify_soft_drop_and_physical_purge(&node, &mut admin, &mut data).await;

    node.shutdown().await.expect("shutdown");
}

async fn verify_soft_drop_and_physical_purge(
    node: &RunningNode,
    admin: &mut StrataAdminClient<Channel>,
    data: &mut StrataDataClient<Channel>,
) {
    admin
        .drop_keyspace(v1::DropKeyspaceRequest {
            keyspace: Some(ks_ref("analytics", "events")),
            grace_period_seconds: Some(0),
        })
        .await
        .expect("drop analytics.events");

    let drop_err = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("analytics", "events")),
            key: Some(str_key(&["t1", "k1"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect_err("dropped keyspace rejects reads");
    assert_eq!(drop_err.code(), Code::NotFound);
    let drop_detail = strata_proto::decode_error_detail(drop_err.details()).expect("drop detail");
    assert_eq!(
        drop_detail.info.as_ref().map(|i| i.reason.as_str()),
        Some("KEYSPACE_DROPPED")
    );

    let report = node
        .context()
        .run_keyspace_purge_once()
        .await
        .expect("physical purge");
    assert_eq!(
        report.purged_keyspaces,
        vec![("analytics".to_owned(), "events".to_owned())]
    );
    assert!(report.deleted_objects >= 2);

    let purged_err = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("analytics", "events")),
            key: Some(str_key(&["t1", "k1"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect_err("purged keyspace is unmounted");
    assert_eq!(purged_err.code(), Code::NotFound);

    let still_ok = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("billing", "invoices")),
            key: Some(str_key(&["t1", "k1"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect("billing unaffected")
        .into_inner();
    assert!(still_ok.document.is_some());
}

#[tokio::test]
async fn live_split_children_and_dynamic_keyspaces_persist_across_node_restart() {
    let dir = TempDir::new().expect("tempdir");

    // Boot 1: create dynamic keyspace, write docs, split primary partition `p0`, write post-split docs.
    {
        let mut cfg = dev_config(
            "restart-1".to_owned(),
            "local".to_owned(),
            dir.path(),
            false,
        );
        "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
        let node = RunningNode::start(cfg).await.expect("start boot 1");
        let mut admin = StrataAdminClient::connect(node.endpoint_uri())
            .await
            .expect("admin");
        let mut data = StrataDataClient::connect(node.endpoint_uri())
            .await
            .expect("data");

        for (ns, ks) in [("default", "default"), ("app", "orders")] {
            admin
                .create_keyspace(v1::CreateKeyspaceRequest {
                    spec: Some(simple_spec(ns, ks)),
                    if_not_exists: true,
                })
                .await
                .expect("create keyspace");
        }
        put_doc(&mut data, "app", "orders", &["t1", "o1"], r#"{"order":1}"#).await;
        for t in ["t1", "t2", "t3", "t4"] {
            put_doc(
                &mut data,
                "default",
                "default",
                &[t, "doc1"],
                &format!(r#"{{"t":"{t}"}}"#),
            )
            .await;
        }
        admin
            .split_partition(v1::SplitPartitionRequest {
                keyspace: Some(ks_ref("default", "default")),
                partition_id: "p0".to_owned(),
                left_child_id: "p0_left".to_owned(),
                right_child_id: "p0_right".to_owned(),
                split_key: None,
            })
            .await
            .expect("split p0");
        put_doc(
            &mut data,
            "default",
            "default",
            &["t1", "post_split"],
            r#"{"after":true}"#,
        )
        .await;
        node.shutdown().await.expect("shutdown boot 1");
    }

    // Boot 2: restart on the same directory; catalog mounts both `app.orders` and split children!
    {
        let mut cfg = dev_config(
            "restart-1".to_owned(),
            "local".to_owned(),
            dir.path(),
            false,
        );
        "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
        let node = RunningNode::start(cfg).await.expect("start boot 2");
        let mut data = StrataDataClient::connect(node.endpoint_uri())
            .await
            .expect("data 2");

        let order = data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("app", "orders")),
                key: Some(str_key(&["t1", "o1"])),
                ..v1::GetRequest::default()
            })
            .await
            .expect("get persisted order")
            .into_inner();
        assert!(order.document.is_some());

        let scan = data
            .scan(v1::ScanRequest {
                keyspace: Some(ks_ref("default", "default")),
                pattern: Some(any_pattern()),
                ..v1::ScanRequest::default()
            })
            .await
            .expect("scan split children after restart")
            .into_inner();
        assert_eq!(scan.documents.len(), 5);

        node.shutdown().await.expect("shutdown boot 2");
    }
}
