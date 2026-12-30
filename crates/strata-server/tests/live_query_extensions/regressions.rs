//! Regression tests for Watch partition isolation, oblog teardown/fencing, linearizable
//! `History`/`as_of` fencing, and TTL expiry enforcement.

use std::num::NonZeroU64;
use std::time::Duration;

use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::catalog::{PartitionRoutingEntry, load_latest_routing, publish_routing_version};
use strata_node::coord::{LivenessRecord, liveness_path};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::{Env, Epoch, ObjectStore, PutMode};
use tempfile::TempDir;
use tokio_stream::StreamExt;

use super::{default_ks, get_req, prefix_pattern, put_doc, str_key};

async fn start_oblog_node(id: &str) -> (TempDir, RunningNode) {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(id.to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.node.default_profile = TierProfile::MemoryObject;
    cfg.substrate.log = None;
    let node = RunningNode::start(cfg).await.expect("start oblog node");
    assert!(
        node.context().stateless.read().await.is_some(),
        "expected stateless oblog runtime"
    );
    (dir, node)
}

#[tokio::test]
async fn watch_rejects_non_hosted_partition_without_leaking_bootstrap_snapshot() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("watch-iso".to_owned(), "local".to_owned(), dir.path(), true);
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

    // Seed a secret doc in primary default/default/p0.
    put_doc(&mut data, &["orders", "secret"], r#"{"secret":true}"#).await;

    // Create a dynamic keyspace app/orders hosted locally on orders-p0, then add a remote
    // partition orders-p1 to its catalog routing table (not mounted locally).
    let app_ks = v1::KeyspaceRef {
        namespace: "app".to_owned(),
        keyspace: "orders".to_owned(),
    };
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(app_ks.clone()),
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
        .expect("create app/orders");

    let store = node.context().env.primary_store();
    let (mut routing, ptr_tok) = load_latest_routing(store, NonZeroU64::MIN, "app", "orders")
        .await
        .expect("load routing");
    let local_pid = routing.partitions[0].partition_id.clone();
    routing.version = NonZeroU64::new(routing.version.get() + 1).expect("ver");
    routing.partitions = vec![
        PartitionRoutingEntry {
            partition_id: local_pid,
            min_key_hex: String::new(),
            max_key_hex: "80".to_owned(),
            epoch: Epoch(1),
            owner: "watch-iso".to_owned(),
            replicas: vec!["watch-iso".to_owned()],
            sealed: false,
            child_partition_ids: Vec::new(),
        },
        PartitionRoutingEntry {
            partition_id: "orders-remote-p1".to_owned(),
            min_key_hex: "80".to_owned(),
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
        .expect("publish split routing");

    // Requesting Watch(include_initial=true) for remote partition orders-remote-p1 must reject
    // with FailedPrecondition (MOVED/NOT_OWNER) and NEVER leak default/default/p0 docs.
    let err = feed
        .watch(v1::WatchRequest {
            keyspace: Some(app_ks),
            pattern: Some(prefix_pattern("orders")),
            filter_cel: None,
            partition_id: "orders-remote-p1".to_owned(),
            include_initial: true,
            max_batch_size: 32,
        })
        .await
        .expect_err("non-hosted partition watch must fail");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn watch_client_drop_in_oblog_mode_releases_tracked_rpc_context() {
    let (_dir, node) = start_oblog_node("watch-drop-oblog").await;
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");

    let mut stream = feed
        .watch(v1::WatchRequest {
            keyspace: Some(default_ks()),
            pattern: Some(prefix_pattern("orders")),
            filter_cel: None,
            partition_id: "p0".to_owned(),
            include_initial: true,
            max_batch_size: 32,
        })
        .await
        .expect("open oblog watch")
        .into_inner();

    let sync = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("sync timeout")
        .expect("sync some")
        .expect("sync ok");
    assert_eq!(
        sync.item,
        Some(v1::watch_item::Item::InitialSyncComplete(true))
    );
    assert!(
        node.context().in_flight_rpcs() >= 1,
        "active oblog watch must track RPC context"
    );

    // Drop the stream while the partition is completely idle (zero writes).
    drop(stream);

    // Poll until in_flight_rpcs returns to 0 (proving run_watch_loop observed tx.closed()).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while node.context().in_flight_rpcs() > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "oblog watch leaked TrackedRpcContext after client drop (in_flight={})",
            node.context().in_flight_rpcs()
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn history_and_get_as_of_enforce_follower_and_oblog_epoch_fencing() {
    // 1. Full-tier non-owner follower replica must reject linearizable History and Get(as_of).
    let dir_f = TempDir::new().expect("tempdir follower");
    let mut follower_cfg = dev_config(
        "hist-follower".to_owned(),
        "local".to_owned(),
        dir_f.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut follower_cfg.network.listen_addr);
    follower_cfg.network.initial_owner = Some("remote-owner".to_owned());
    follower_cfg.network.replicas =
        std::collections::BTreeSet::from(["remote-owner".to_owned(), "hist-follower".to_owned()]);
    let follower = RunningNode::start(follower_cfg)
        .await
        .expect("start follower");
    let mut f_data = StrataDataClient::connect(follower.endpoint_uri())
        .await
        .expect("connect follower");
    let key = str_key(&["orders", "o1"]);

    let hist_err = f_data
        .history(v1::HistoryRequest {
            keyspace: Some(default_ks()),
            key: Some(key.clone()),
            as_of_micros: None,
            since_micros: None,
            limit: 10,
            reverse: false,
        })
        .await
        .expect_err("follower must reject linearizable History");
    assert_eq!(hist_err.code(), tonic::Code::FailedPrecondition);

    let as_of_err = f_data
        .get(get_req(&key, Some(i64::MAX)))
        .await
        .expect_err("follower must reject linearizable Get(as_of)");
    assert_eq!(as_of_err.code(), tonic::Code::FailedPrecondition);
    follower.shutdown().await.expect("shutdown follower");

    // 2. Stateless oblog owner whose epoch is superseded in object storage must reject
    //    linearizable History, Get(as_of), and Watch(include_initial=true).
    let (_dir_o, oblog) = start_oblog_node("hist-oblog-fence").await;
    let mut o_data = StrataDataClient::connect(oblog.endpoint_uri())
        .await
        .expect("connect oblog data");
    let mut o_feed = StrataFeedClient::connect(oblog.endpoint_uri())
        .await
        .expect("connect oblog feed");
    put_doc(&mut o_data, &["orders", "o1"], r#"{"v":1}"#).await;

    // Simulate a newer boot superseding this node's epoch in cluster/nodes/{node_id}.
    let store = oblog.context().env.primary_store();
    let path = liveness_path("hist-oblog-fence").expect("liveness path");
    let raw = store.get(&path, None).await.expect("get liveness");
    let mut rec = LivenessRecord::from_json_bytes(&raw.bytes).expect("decode liveness");
    rec.incarnation += 1;
    rec.heartbeat_seq += 1;
    store
        .put(
            &path,
            rec.to_json_bytes().expect("encode liveness"),
            PutMode::Update(raw.token),
        )
        .await
        .expect("supersede boot epoch");

    let fenced_hist = o_data
        .history(v1::HistoryRequest {
            keyspace: Some(default_ks()),
            key: Some(key.clone()),
            as_of_micros: None,
            since_micros: None,
            limit: 10,
            reverse: false,
        })
        .await
        .expect_err("fenced oblog must reject History");
    assert_eq!(fenced_hist.code(), tonic::Code::Unavailable);

    let fenced_as_of = o_data
        .get(get_req(&key, Some(i64::MAX)))
        .await
        .expect_err("fenced oblog must reject Get(as_of)");
    assert_eq!(fenced_as_of.code(), tonic::Code::Unavailable);

    let mut watch_stream = o_feed
        .watch(v1::WatchRequest {
            keyspace: Some(default_ks()),
            pattern: Some(prefix_pattern("orders")),
            filter_cel: None,
            partition_id: "p0".to_owned(),
            include_initial: true,
            max_batch_size: 32,
        })
        .await
        .expect("open watch stream")
        .into_inner();
    let watch_first = tokio::time::timeout(Duration::from_secs(3), watch_stream.next())
        .await
        .expect("watch fenced timeout")
        .expect("watch item");
    assert_eq!(
        watch_first
            .expect_err("fenced oblog watch must fail")
            .code(),
        tonic::Code::Unavailable
    );

    oblog.shutdown().await.expect("shutdown oblog");
}

#[tokio::test]
async fn history_and_get_as_of_respect_ttl_expiry_and_populate_expires_at() {
    let (_dir, node) = start_oblog_node("hist-ttl-oblog").await;
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let key = str_key(&["sessions", "s1"]);

    data.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(key.clone()),
        json: Bytes::from_static(br#"{"user":"alice"}"#),
        ttl_seconds: Some(1),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put with ttl");

    let hist = data
        .history(v1::HistoryRequest {
            keyspace: Some(default_ks()),
            key: Some(key.clone()),
            as_of_micros: None,
            since_micros: None,
            limit: 10,
            reverse: false,
        })
        .await
        .expect("history")
        .into_inner();
    assert_eq!(hist.entries.len(), 1);
    let committed_at = hist.entries[0].committed_at_micros;
    let expires_at = hist.entries[0]
        .expires_at_micros
        .expect("history entry must populate expires_at_micros");
    assert!(expires_at > committed_at);

    // Before expiry: Get(as_of) returns the document with expires_at_micros populated.
    let live = data
        .get(get_req(&key, Some(committed_at)))
        .await
        .expect("get as_of live")
        .into_inner()
        .document
        .expect("live doc before expiry");
    assert_eq!(live.expires_at_micros, Some(expires_at));

    // At and after expiry: Get(as_of) hides expired document even without a sweeper tombstone.
    let expired = data
        .get(get_req(&key, Some(expires_at)))
        .await
        .expect("get as_of expired")
        .into_inner()
        .document;
    assert!(expired.is_none());

    node.shutdown().await.expect("shutdown");
}
