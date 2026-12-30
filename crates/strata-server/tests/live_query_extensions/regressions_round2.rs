//! Round 2 verification regression tests covering fail-closed head reads, backpressured
//! `Watch` terminal error delivery, unary `NOT_OWNER` / HTTP `412` on follower `Watch`,
//! and pattern-pruned + partition-scoped `Aggregate` execution.

use std::num::NonZeroU64;
use std::time::Duration;

use bytes::Bytes;
use serde_json::json;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::catalog::{PartitionRoutingEntry, load_latest_routing, publish_routing_version};
use strata_node::coord::head_path;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::{Env, Epoch, ObjectStore, PutMode};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_stream::StreamExt;

use super::{agg_spec, default_ks, prefix_pattern, put_doc, str_key};

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

async fn create_dynamic_orders_ks(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    namespace: &str,
    keyspace: &str,
) -> v1::KeyspaceRef {
    let ks = v1::KeyspaceRef {
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
    };
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(ks.clone()),
                tier_profile: v1::TierProfile::Full as i32,
                key_levels: vec![
                    v1::KeyLevelSpec {
                        name: "entity".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                    v1::KeyLevelSpec {
                        name: "id".to_owned(),
                        level_type: v1::KeyLevelType::String as i32,
                    },
                ],
                ..v1::KeyspaceSpec::default()
            }),
            if_not_exists: false,
        })
        .await
        .expect("create dynamic keyspace");
    ks
}

#[tokio::test]
async fn history_and_get_as_of_fail_closed_when_head_object_is_corrupt() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(
        "hist-corrupt".to_owned(),
        "local".to_owned(),
        dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let key = str_key(&["orders", "o1"]);
    put_doc(&mut data, &["orders", "o1"], r#"{"v":1}"#).await;

    // Corrupt partitions/p0/head.json so load_head returns CoordError::Codec instead of HeadNotFound.
    let store = node.context().env.primary_store();
    let path = head_path("p0").expect("head path");
    let existing = store.get(&path, None).await.expect("get head");
    store
        .put(
            &path,
            Bytes::from_static(b"{corrupt-head-json"),
            PutMode::Update(existing.token),
        )
        .await
        .expect("corrupt head");

    // Eventual Get(as_of) skips confirm_gets and directly exercises load_head_or_shutdown.
    let eventual_err = data
        .get(v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(key.clone()),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: Some(i64::MAX),
        })
        .await
        .expect_err("corrupt head must fail closed instead of swallowing error");
    assert_eq!(eventual_err.code(), tonic::Code::Internal);

    let hist_err = data
        .history(v1::HistoryRequest {
            keyspace: Some(default_ks()),
            key: Some(key),
            as_of_micros: None,
            since_micros: None,
            limit: 10,
            reverse: false,
        })
        .await
        .expect_err("History with corrupt head must fail closed");
    assert_eq!(hist_err.code(), tonic::Code::Internal);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn watch_delivers_keyspace_dropped_error_under_backpressure() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("watch-bp".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");

    let ks = create_dynamic_orders_ks(&mut admin, "app", "bp").await;
    let (routing, _) = load_latest_routing(
        node.context().env.primary_store(),
        NonZeroU64::MIN,
        "app",
        "bp",
    )
    .await
    .expect("load routing");
    let local_pid = routing.partitions[0].partition_id.clone();

    let mut stream = feed
        .watch(v1::WatchRequest {
            keyspace: Some(ks.clone()),
            pattern: Some(prefix_pattern("items")),
            filter_cel: None,
            partition_id: local_pid,
            include_initial: false,
            max_batch_size: 16,
        })
        .await
        .expect("open watch")
        .into_inner();

    // Confirm the watch loop is active before applying backpressure.
    data.put(v1::PutRequest {
        keyspace: Some(ks.clone()),
        key: Some(str_key(&["items", "seed"])),
        json: Bytes::from_static(br#"{"n":0}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("seed put");
    let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("seed watch timeout")
        .expect("stream open")
        .expect("seed item ok");
    assert!(matches!(first.item, Some(v1::watch_item::Item::Event(_))));

    // Write > 2 * WATCH_CHANNEL_CAPACITY mutations without draining the client stream.
    for idx in 1..=150_u32 {
        data.put(v1::PutRequest {
            keyspace: Some(ks.clone()),
            key: Some(str_key(&["items", &format!("k{idx:03}")])),
            json: Bytes::from(format!(r#"{{"n":{idx}}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("backpressure put");
    }

    // Trigger KeyspaceDropped while stream buffers are saturated.
    admin
        .drop_keyspace(v1::DropKeyspaceRequest {
            keyspace: Some(ks),
            grace_period_seconds: Some(60),
        })
        .await
        .expect("drop keyspace");

    // Drain until termination and verify the terminal error is delivered instead of silent EOF.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut terminal_err = None;
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(rem, stream.next())
            .await
            .expect("drain timeout")
        {
            Some(Ok(_)) => {}
            Some(Err(status)) => {
                terminal_err = Some(status);
                break;
            }
            None => break,
        }
    }
    let err = terminal_err.expect("watch must deliver terminal error instead of silent EOF");
    assert_eq!(err.code(), tonic::Code::NotFound);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn watch_include_initial_on_follower_rejects_unary_grpc_and_sse_before_200() {
    let dir = TempDir::new().expect("tempdir follower");
    let mut cfg = dev_config(
        "watch-follower".to_owned(),
        "local".to_owned(),
        dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    cfg.network.initial_owner = Some("remote-owner".to_owned());
    cfg.network.replicas =
        std::collections::BTreeSet::from(["remote-owner".to_owned(), "watch-follower".to_owned()]);
    let follower = RunningNode::start(cfg).await.expect("start follower");

    let mut feed = StrataFeedClient::connect(follower.endpoint_uri())
        .await
        .expect("connect feed");

    // Unary Watch(include_initial=true) call must reject with NOT_OWNER before returning a stream.
    let err = feed
        .watch(v1::WatchRequest {
            keyspace: Some(default_ks()),
            pattern: Some(prefix_pattern("orders")),
            filter_cel: None,
            partition_id: "p0".to_owned(),
            include_initial: true,
            max_batch_size: 32,
        })
        .await
        .expect_err("follower Watch(include_initial=true) must fail unary RPC");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);

    // HTTP SSE gateway must return HTTP 412 Precondition Failed instead of 200 OK + SSE error.
    let http_addr = follower.http_addr().expect("http addr");
    let mut tcp = TcpStream::connect(http_addr).await.expect("connect sse");
    let body = serde_json::to_vec(&json!({
        "keyspace": { "namespace": "default", "keyspace": "default" },
        "pattern": ["orders", "*"],
        "include_initial": true,
    }))
    .expect("encode json");
    let req = format!(
        "POST /strata.v1.StrataFeed/Watch HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    tcp.write_all(req.as_bytes()).await.expect("write req");
    tcp.write_all(&body).await.expect("write body");
    tcp.flush().await.expect("flush");

    let mut reader = BufReader::new(tcp);
    let mut status_line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut status_line))
        .await
        .expect("status line timeout")
        .expect("read status line");
    assert!(
        status_line.starts_with("HTTP/1.1 412 "),
        "expected HTTP 412 Precondition Failed, got {status_line:?}"
    );

    follower.shutdown().await.expect("shutdown follower");
}

async fn publish_two_part_agg_routing(node: &RunningNode, ks: &str) -> String {
    let split_key = encode_tuple(&[KeyElement::str("middle")]).expect("encode split");
    let split_hex = encode_hex(&split_key);
    let store = node.context().env.primary_store();
    let (mut routing, ptr_tok) = load_latest_routing(store, NonZeroU64::MIN, "app", ks)
        .await
        .expect("load routing");
    let local_pid = routing.partitions[0].partition_id.clone();
    routing.version = NonZeroU64::new(routing.version.get() + 1).expect("ver");
    routing.partitions = vec![
        PartitionRoutingEntry {
            partition_id: local_pid.clone(),
            min_key_hex: String::new(),
            max_key_hex: split_hex.clone(),
            epoch: Epoch(1),
            owner: "agg-prune".to_owned(),
            replicas: vec!["agg-prune".to_owned()],
            sealed: false,
            child_partition_ids: Vec::new(),
        },
        PartitionRoutingEntry {
            partition_id: "agg-remote-p1".to_owned(),
            min_key_hex: split_hex,
            max_key_hex: String::new(),
            epoch: Epoch(1),
            owner: "remote-node-2".to_owned(),
            replicas: vec!["remote-node-2".to_owned()],
            sealed: false,
            child_partition_ids: Vec::new(),
        },
    ];
    publish_routing_version(store, &routing, ptr_tok.as_ref())
        .await
        .expect("publish 2-part routing");
    local_pid
}

#[tokio::test]
async fn aggregate_prunes_by_pattern_and_supports_partition_scoped_requests() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("agg-prune".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let ks = create_dynamic_orders_ks(&mut admin, "app", "agg").await;

    for (id, price) in [("1", 100), ("2", 200)] {
        data.put(v1::PutRequest {
            keyspace: Some(ks.clone()),
            key: Some(str_key(&["alpha", id])),
            json: Bytes::from(format!(r#"{{"price":{price}}}"#)),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put alpha doc");
    }

    let local_pid = publish_two_part_agg_routing(&node, "agg").await;

    let metrics = vec![
        agg_spec("n", v1::AggregateOp::Count, ""),
        agg_spec("avg_price", v1::AggregateOp::Avg, "/price"),
    ];

    // 1. Pattern strictly inside local partition succeeds unscoped even though p1 is remote.
    let local_only = data
        .aggregate(v1::AggregateRequest {
            keyspace: Some(ks.clone()),
            pattern: Some(prefix_pattern("alpha")),
            filter_cel: None,
            group_by: vec![],
            metrics: metrics.clone(),
            consistency: v1::ReadConsistency::Linearizable as i32,
            include_metrics: false,
            partition_id: None,
        })
        .await
        .expect("pattern scoped to local partition must succeed")
        .into_inner();
    assert_eq!(local_only.total_matched_docs, 2);
    assert_eq!(local_only.buckets[0].values["avg_price"].sample_count, 2);
    assert_eq!(
        local_only.buckets[0].values["avg_price"].value,
        Some(v1::aggregate_value::Value::FloatValue(150.0))
    );

    // 2. Full-keyspace unscoped pattern returns MOVED because remote partition overlaps.
    let full_pat = v1::KeyPattern { components: vec![] };
    let moved_err = data
        .aggregate(v1::AggregateRequest {
            keyspace: Some(ks.clone()),
            pattern: Some(full_pat.clone()),
            filter_cel: None,
            group_by: vec![],
            metrics: metrics.clone(),
            consistency: v1::ReadConsistency::Linearizable as i32,
            include_metrics: false,
            partition_id: None,
        })
        .await
        .expect_err("cross-node unscoped aggregate must return MOVED");
    assert_eq!(moved_err.code(), tonic::Code::FailedPrecondition);

    // 3. Partition-scoped request targeting local_pid succeeds directly for scatter-merge.
    let scoped = data
        .aggregate(v1::AggregateRequest {
            keyspace: Some(ks.clone()),
            pattern: Some(full_pat.clone()),
            filter_cel: None,
            group_by: vec![],
            metrics: metrics.clone(),
            consistency: v1::ReadConsistency::Linearizable as i32,
            include_metrics: false,
            partition_id: Some(local_pid),
        })
        .await
        .expect("partition-scoped aggregate must succeed")
        .into_inner();
    assert_eq!(scoped.total_matched_docs, 2);

    // 4. Partition-scoped request targeting remote partition returns MOVED.
    let remote_err = data
        .aggregate(v1::AggregateRequest {
            keyspace: Some(ks),
            pattern: Some(full_pat),
            filter_cel: None,
            group_by: vec![],
            metrics,
            consistency: v1::ReadConsistency::Linearizable as i32,
            include_metrics: false,
            partition_id: Some("agg-remote-p1".to_owned()),
        })
        .await
        .expect_err("remote partition_id must return MOVED");
    assert_eq!(remote_err.code(), tonic::Code::FailedPrecondition);

    node.shutdown().await.expect("shutdown");
}
