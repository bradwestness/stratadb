//! Targeted live regression tests for Round 1 PR 3 fixes:
//! multi-partition `Scan` pagination, disk journal cleanup + recreate after split/purge,
//! long keyspace/consumer names, dropped-keyspace split rejection, `Subscribe` exit on
//! sealed-empty / purged keyspaces, `Snapshot` `MOVED`, and startup split roll-forward.

use std::num::NonZeroU64;
use std::time::Duration;

use bytes::Bytes;
use strata_node::catalog::{RoutingPointer, routing_current_path, routing_version_path};
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_proto::{decode_error_detail, v1};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::{Env, ObjectStore, PutMode};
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
    let str_lvl = |name: &str| v1::KeyLevelSpec {
        name: name.to_owned(),
        level_type: v1::KeyLevelType::String as i32,
    };
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ns, ks)),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![str_lvl("tenant"), str_lvl("id")],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        ..v1::KeyspaceSpec::default()
    }
}

async fn start_node(id: &str, dir: &std::path::Path, in_memory: bool) -> RunningNode {
    let mut cfg = dev_config(id.to_owned(), "local".to_owned(), dir, in_memory);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    RunningNode::start(cfg).await.expect("start node")
}

async fn connect_clients(
    uri: String,
) -> (
    StrataAdminClient<Channel>,
    StrataDataClient<Channel>,
    StrataFeedClient<Channel>,
) {
    let admin = StrataAdminClient::connect(uri.clone())
        .await
        .expect("admin");
    let data = StrataDataClient::connect(uri.clone()).await.expect("data");
    let feed = StrataFeedClient::connect(uri).await.expect("feed");
    (admin, data, feed)
}

async fn create_ks(admin: &mut StrataAdminClient<Channel>, ns: &str, ks: &str) -> String {
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(simple_spec(ns, ks)),
            if_not_exists: true,
        })
        .await
        .expect("create keyspace");
    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref(ns, ks)),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("routing")
        .into_inner();
    routing.partitions[0].partition_id.clone()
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

async fn split_ks(
    admin: &mut StrataAdminClient<Channel>,
    ns: &str,
    ks: &str,
    pid: &str,
    left: &str,
    right: &str,
) -> v1::SplitPartitionResponse {
    admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(ks_ref(ns, ks)),
            partition_id: pid.to_owned(),
            left_child_id: left.to_owned(),
            right_child_id: right.to_owned(),
            split_key: None,
        })
        .await
        .expect("split partition")
        .into_inner()
}

async fn collect_all_scan_keys(
    data: &mut StrataDataClient<Channel>,
    ns: &str,
    ks: &str,
    limit: u32,
    reverse: bool,
) -> Vec<String> {
    let mut token = Bytes::new();
    let mut out = Vec::new();
    for step in 0..32 {
        let resp = data
            .scan(v1::ScanRequest {
                keyspace: Some(ks_ref(ns, ks)),
                pattern: Some(any_pattern()),
                limit,
                page_token: token,
                reverse,
                ..v1::ScanRequest::default()
            })
            .await
            .expect("paginated scan")
            .into_inner();
        assert!(
            resp.documents.len() <= limit as usize,
            "page {step} returned {} > limit {limit}",
            resp.documents.len()
        );
        for doc in resp.documents {
            let Some(v1::key_value::Value::StringValue(s)) = doc
                .key
                .and_then(|k| k.components.into_iter().next())
                .and_then(|c| c.value)
            else {
                panic!("expected string tenant key");
            };
            out.push(s);
        }
        if resp.next_page_token.is_empty() {
            return out;
        }
        token = resp.next_page_token;
    }
    panic!("pagination did not terminate within 32 pages (possible infinite loop)");
}

#[tokio::test]
async fn dynamic_scan_pagination_across_split_children_has_no_duplicates_or_truncation() {
    let dir = TempDir::new().expect("tempdir");
    let node = start_node("scan-pag", dir.path(), true).await;
    let (mut admin, mut data, _) = connect_clients(node.endpoint_uri()).await;

    let p0 = create_ks(&mut admin, "shop", "items").await;
    let expected: Vec<String> = ["t1", "t2", "t3", "t4", "t5", "t6"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    for t in &expected {
        put_doc(&mut data, "shop", "items", &[t, "d1"], r#"{"ok":true}"#).await;
    }
    let _ = split_ks(&mut admin, "shop", "items", &p0, "items_l", "items_r").await;

    let mut expected_rev = expected.clone();
    expected_rev.reverse();
    for limit in [1, 2, 3, 4, 6] {
        assert_eq!(
            collect_all_scan_keys(&mut data, "shop", "items", limit, false).await,
            expected
        );
        assert_eq!(
            collect_all_scan_keys(&mut data, "shop", "items", limit, true).await,
            expected_rev
        );
    }

    // Snapshot targeting a non-hosted partition of a cataloged keyspace returns structured MOVED.
    let snap_err = data
        .snapshot(v1::SnapshotRequest {
            keyspace: Some(ks_ref("shop", "items")),
            partition_id: "remote_part".to_owned(),
            ..v1::SnapshotRequest::default()
        })
        .await
        .expect_err("remote catalog partition snapshot must return MOVED");
    assert_eq!(snap_err.code(), Code::FailedPrecondition);
    let detail = decode_error_detail(snap_err.details()).expect("decode detail");
    assert_eq!(
        detail.info.as_ref().map(|i| i.reason.as_str()),
        Some("MOVED")
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn split_drop_purge_cleans_parent_journals_and_recreate_starts_clean() {
    let dir = TempDir::new().expect("tempdir");
    let node = start_node("purge-rec", dir.path(), false).await;
    let (mut admin, mut data, _) = connect_clients(node.endpoint_uri()).await;

    let parent_pid = create_ks(&mut admin, "app", "orders").await;
    for t in ["t1", "t2", "t3", "t4"] {
        put_doc(&mut data, "app", "orders", &[t, "o1"], r#"{"v":1}"#).await;
    }
    let _ = split_ks(
        &mut admin,
        "app",
        "orders",
        &parent_pid,
        "orders_left",
        "orders_right",
    )
    .await;

    // Soft-drop and verify SplitPartition rejects dropped keyspaces.
    admin
        .drop_keyspace(v1::DropKeyspaceRequest {
            keyspace: Some(ks_ref("app", "orders")),
            grace_period_seconds: Some(0),
        })
        .await
        .expect("drop orders");
    let drop_split_err = admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(ks_ref("app", "orders")),
            partition_id: "orders_left".to_owned(),
            left_child_id: "orders_ll".to_owned(),
            right_child_id: "orders_lr".to_owned(),
            split_key: None,
        })
        .await
        .expect_err("split on dropped keyspace must fail");
    assert_eq!(drop_split_err.code(), Code::NotFound);

    // Physical purge must unmount both children AND the deactivated split parent and remove disk logs.
    let report = node
        .context()
        .run_keyspace_purge_once()
        .await
        .expect("purge orders");
    assert_eq!(
        report.purged_keyspaces,
        vec![("app".to_owned(), "orders".to_owned())]
    );
    for pid in [&parent_pid, "orders_left", "orders_right"] {
        assert!(!dir.path().join("journal/partitions").join(pid).exists());
    }

    // Recreating `app/orders` must start completely empty (zero resurrected data).
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(simple_spec("app", "orders")),
            if_not_exists: false,
        })
        .await
        .expect("recreate app.orders");
    let scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("app", "orders")),
            pattern: Some(any_pattern()),
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan recreated keyspace")
        .into_inner();
    assert!(
        scan.documents.is_empty(),
        "recreated keyspace must not resurrect purged documents"
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn long_names_and_subscribe_exit_on_sealed_empty_and_purged_keyspace() {
    let dir = TempDir::new().expect("tempdir");
    let node = start_node("feed-exit", dir.path(), true).await;
    let (mut admin, mut data, mut feed) = connect_clients(node.endpoint_uri()).await;

    // Long namespace + keyspace + consumer names (> 128 bytes combined) mount cleanly via compact IDs.
    let namespace = format!("ns_{}", "a".repeat(55));
    let keyspace = format!("ks_{}", "b".repeat(55));
    let consumer = format!("cg_{}", "c".repeat(55));
    let _ = create_ks(&mut admin, &namespace, &keyspace).await;
    let ensured = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref(&namespace, &keyspace)),
            consumer_group: consumer,
            ..v1::EnsureConsumerRequest::default()
        })
        .await
        .expect("ensure long-named consumer")
        .into_inner();
    put_doc(
        &mut data,
        &namespace,
        &ensured.deadletter_keyspace,
        &["p0", "k1"],
        r#"{"dlq":true}"#,
    )
    .await;

    // Subscribe to a dynamic keyspace and drop+purge it: stream must terminate promptly.
    let stream_pid = create_ks(&mut admin, "ephemeral", "stream").await;
    put_doc(
        &mut data,
        "ephemeral",
        "stream",
        &["t1", "k1"],
        r#"{"a":1}"#,
    )
    .await;

    let mut sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("ephemeral", "stream")),
            partition_id: stream_pid,
            consumer_group: "cg_ephemeral".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 10,
        })
        .await
        .expect("subscribe")
        .into_inner();
    let _first = tokio::time::timeout(Duration::from_secs(3), sub.message())
        .await
        .expect("initial event timeout")
        .expect("initial event ok")
        .expect("initial event present");

    admin
        .drop_keyspace(v1::DropKeyspaceRequest {
            keyspace: Some(ks_ref("ephemeral", "stream")),
            grace_period_seconds: Some(0),
        })
        .await
        .expect("drop ephemeral.stream");
    let _ = node
        .context()
        .run_keyspace_purge_once()
        .await
        .expect("purge ephemeral.stream");

    let terminated = tokio::time::timeout(Duration::from_secs(3), sub.message())
        .await
        .expect("subscriber must exit promptly after drop/purge");
    assert!(
        terminated.is_err() || terminated.unwrap().is_none(),
        "subscriber on purged keyspace must terminate"
    );

    verify_sealed_empty_subscribe_eof(&mut admin, &mut data, &mut feed).await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_sealed_empty_subscribe_eof(
    admin: &mut StrataAdminClient<Channel>,
    data: &mut StrataDataClient<Channel>,
    feed: &mut StrataFeedClient<Channel>,
) {
    let parent_pid = create_ks(admin, "sealed", "ks").await;
    for t in ["t1", "t2", "t3", "t4"] {
        put_doc(data, "sealed", "ks", &[t, "d1"], r#"{"s":1}"#).await;
    }
    let split = split_ks(admin, "sealed", "ks", &parent_pid, "sealed_l", "sealed_r").await;
    let mut sealed_sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("sealed", "ks")),
            partition_id: parent_pid.clone(),
            consumer_group: "cg_sealed".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::Cursor(v1::FeedCursor {
                partition_id: parent_pid,
                epoch: 1,
                position: split.seal_position,
            })),
            max_batch_size: 10,
        })
        .await
        .expect("subscribe sealed parent")
        .into_inner();
    let eof = tokio::time::timeout(Duration::from_secs(3), sealed_sub.message())
        .await
        .expect("sealed empty-batch subscriber must not hang")
        .expect("clean stream close");
    assert!(
        eof.is_none(),
        "sealed parent past seal_position must end stream"
    );
}

#[tokio::test]
async fn startup_rolls_forward_split_crashed_before_routing_publish() {
    let dir = TempDir::new().expect("tempdir");

    // Boot 1: split `app/roll`, then rewind routing pointer back to v1 to simulate a crash
    // right between `mark_parent_split_complete` and `publish_split_routing`.
    {
        let node = start_node("roll-1", dir.path(), false).await;
        let (mut admin, mut data, _) = connect_clients(node.endpoint_uri()).await;

        let pid = create_ks(&mut admin, "app", "roll").await;
        for t in ["t1", "t2", "t3", "t4"] {
            put_doc(&mut data, "app", "roll", &[t, "k1"], r#"{"r":1}"#).await;
        }
        let _ = split_ks(&mut admin, "app", "roll", &pid, "roll_left", "roll_right").await;

        let store = node.env().primary_store();
        let generation = NonZeroU64::MIN;
        let v2_path =
            routing_version_path(generation, "app", "roll", NonZeroU64::new(2).unwrap()).unwrap();
        let cur_path = routing_current_path(generation, "app", "roll").unwrap();
        store.delete(&v2_path).await.expect("delete v2");
        let cur_obj = store.get(&cur_path, None).await.expect("get current");
        let ptr_v1 = RoutingPointer {
            generation,
            namespace: "app".to_owned(),
            keyspace: "roll".to_owned(),
            version: NonZeroU64::MIN,
            updated_at_ms: 1,
        };
        store
            .put(
                &cur_path,
                Bytes::from(serde_json::to_vec(&ptr_v1).unwrap()),
                PutMode::Update(cur_obj.token),
            )
            .await
            .expect("rewind current to v1");

        node.shutdown().await.expect("shutdown boot 1");
    }

    // Boot 2: startup must roll forward the split, republish routing v2, mount both children, and
    // serve all 4 documents.
    {
        let node = start_node("roll-1", dir.path(), false).await;
        let (mut admin, mut data, _) = connect_clients(node.endpoint_uri()).await;

        let routing = admin
            .get_routing(v1::GetRoutingRequest {
                keyspace: Some(ks_ref("app", "roll")),
                ..v1::GetRoutingRequest::default()
            })
            .await
            .expect("routing after recovery")
            .into_inner();
        assert_eq!(routing.routing_version, 2);
        assert_eq!(routing.partitions.iter().filter(|p| !p.sealed).count(), 2);

        let keys = collect_all_scan_keys(&mut data, "app", "roll", 2, false).await;
        assert_eq!(
            keys,
            vec!["t1", "t2", "t3", "t4"]
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        );

        node.shutdown().await.expect("shutdown boot 2");
    }
}
