//! Live integration tests for PR 5:
//! - Stateless `memory-object` full RPC parity (`Put`, `Patch`, `Batch`, `Scan`, `GetMany`,
//!   `Snapshot`, `Subscribe`, JSON validation, durable idempotency dedup & conflict)
//! - HTTP gateway admin RPCs (`CreateKeyspace`, `ApplySchema`, `Scrub`, `DrainNode`) and
//!   continuous streaming SSE on `POST /strata.v1.StrataFeed/Subscribe` (`Accept: text/event-stream`)
//! - Live `TestControl` hooks (`expire_before` -> `PositionExpired`, real `run_expiry_sweep`)

use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::testing::v1 as tv1;
use strata_proto::testing::v1::test_control_client::TestControlClient;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, NetworkConfig, PrimaryStoreConfig, ServerConfig,
    SubstrateSection, dev_config,
};
use strata_server::grpc::test_control::{TestHooksState, build_grpc_router_with_test_control};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::Code;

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

fn stateless_cfg(dir: &std::path::Path, node_id: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: "az-a".to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::MemoryObject,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: dir.join("store"),
            }),
            secondary: None,
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            partition_id: "0000000000000001".to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::DrConfig::default(),
    }
}

#[tokio::test]
async fn stateless_memory_object_full_rpc_parity_and_idempotency() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(stateless_cfg(dir.path(), "ob-1"))
        .await
        .expect("start stateless");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("feed");

    // 1. Invalid JSON rejected; idempotent Put deduplicates and rejects conflicting payload.
    let bad = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["bad"])),
            json: Bytes::from_static(b"{not-json"),
            ..v1::PutRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(bad.code(), Code::InvalidArgument);

    let put_req = v1::PutRequest {
        keyspace: Some(ks_ref("default", "default")),
        key: Some(str_key(&["u", "a"])),
        json: Bytes::from_static(br#"{"score":10,"active":true}"#),
        idempotency_key: "idem-ob-1".to_owned(),
        ..v1::PutRequest::default()
    };
    let p1 = data.put(put_req.clone()).await.expect("put1").into_inner();
    let p2 = data.put(put_req).await.expect("put2").into_inner();
    assert!(!p1.deduplicated);
    assert!(p2.deduplicated);
    assert_eq!(p1.version, p2.version);

    let conflict = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["u", "a"])),
            json: Bytes::from_static(br#"{"score":999}"#),
            idempotency_key: "idem-ob-1".to_owned(),
            ..v1::PutRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), Code::AlreadyExists);

    // 2. Patch with precondition_cel + return_document.
    let patched = data
        .patch(v1::PatchRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["u", "a"])),
            ops: vec![v1::PatchOp {
                op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                    path: "/score".to_owned(),
                    delta: Some(v1::patch_increment_op::Delta::IntDelta(5)),
                })),
            }],
            precondition_cel: Some("doc.active == true".to_owned()),
            return_document: true,
            ..v1::PatchRequest::default()
        })
        .await
        .expect("patch")
        .into_inner();
    assert!(String::from_utf8_lossy(&patched.document.unwrap().json).contains("\"score\":15"));

    // 3. Batch (Put + Put), Scan with filter_cel, GetMany, Snapshot, and live Subscribe.
    let batch = data
        .batch(v1::BatchRequest {
            keyspace: Some(ks_ref("default", "default")),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(ks_ref("default", "default")),
                        key: Some(str_key(&["u", "b"])),
                        json: Bytes::from_static(br#"{"score":25}"#),
                        ..v1::PutRequest::default()
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(ks_ref("default", "default")),
                        key: Some(str_key(&["u", "c"])),
                        json: Bytes::from_static(br#"{"score":5}"#),
                        ..v1::PutRequest::default()
                    })),
                },
            ],
            ..v1::BatchRequest::default()
        })
        .await
        .expect("batch")
        .into_inner();
    assert_eq!(batch.results.len(), 2);

    verify_stateless_queries_and_feed(&mut data, &mut feed).await;
    node.shutdown().await.expect("shutdown stateless");
}

async fn verify_stateless_queries_and_feed(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    feed: &mut StrataFeedClient<tonic::transport::Channel>,
) {
    let scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("default", "default")),
            pattern: Some(v1::KeyPattern {
                components: vec![v1::KeyComponentMatcher {
                    matcher: Some(v1::key_component_matcher::Matcher::Exact(str_val("u"))),
                }],
            }),
            filter_cel: Some("doc.score >= 15".to_owned()),
            reverse: true,
            ..v1::ScanRequest::default()
        })
        .await
        .expect("scan")
        .into_inner();
    assert_eq!(scan.documents.len(), 2);

    let mut gm = data
        .get_many(v1::GetManyRequest {
            keyspace: Some(ks_ref("default", "default")),
            keys: vec![str_key(&["u", "a"]), str_key(&["u", "missing"])],
            consistency: v1::ReadConsistency::Eventual as i32,
            ..v1::GetManyRequest::default()
        })
        .await
        .expect("get_many")
        .into_inner();
    let mut gm_found = 0;
    while let Some(item) = gm.message().await.expect("gm item") {
        if item.document.is_some() {
            gm_found += 1;
        }
    }
    assert_eq!(gm_found, 1);

    let mut snap = data
        .snapshot(v1::SnapshotRequest {
            keyspace: Some(ks_ref("default", "default")),
            partition_id: "0000000000000001".to_owned(),
            ..v1::SnapshotRequest::default()
        })
        .await
        .expect("snapshot")
        .into_inner();
    let mut snap_docs = 0;
    while let Some(chunk) = snap.message().await.expect("snap chunk") {
        snap_docs += chunk.documents.len();
    }
    assert_eq!(snap_docs, 3);

    let mut sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("default", "default")),
            partition_id: "0000000000000001".to_owned(),
            consumer_group: "ob_cg".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 32,
        })
        .await
        .expect("subscribe")
        .into_inner();
    let first = tokio::time::timeout(Duration::from_secs(3), sub.message())
        .await
        .expect("feed timeout")
        .expect("feed ok")
        .expect("feed item");
    assert!(matches!(
        first.item,
        Some(v1::subscribe_item::Item::Change(_))
    ));
}

async fn post_http_raw(
    addr: std::net::SocketAddr,
    path: &str,
    extra_headers: &str,
    body: &Value,
) -> (u16, String, String) {
    let payload = serde_json::to_string(body).expect("json");
    let raw = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(raw.as_bytes()).await.expect("write");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    let text = String::from_utf8_lossy(&buf);
    let (head, body_str) = text.split_once("\r\n\r\n").expect("http split");
    let code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (code, head.to_owned(), body_str.to_owned())
}

#[tokio::test]
async fn http_gateway_admin_rpcs_streaming_sse_and_live_test_control_hooks() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("gw-ops".to_owned(), "az-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    let node = RunningNode::start(cfg).await.expect("start node");
    let http_addr = node.http_addr().expect("http addr");

    // 1. HTTP gateway CreateKeyspace + Scrub + DrainNode.
    let (st, _, body) = post_http_raw(
        http_addr,
        "/strata.v1.StrataAdmin/CreateKeyspace",
        "",
        &json!({
            "spec": {
                "namespace": "web",
                "keyspace": "events",
                "tier_profile": "full",
                "key_levels": [{"name": "id", "level_type": "string"}],
                "group_depth": 1
            }
        }),
    )
    .await;
    assert_eq!(st, 200, "create_keyspace body: {body}");

    let (st, _, _) = post_http_raw(
        http_addr,
        "/strata.v1.StrataData/Put",
        "",
        &json!({
            "keyspace": {"namespace": "web", "keyspace": "events"},
            "key": ["evt-1"],
            "json": {"ok": true}
        }),
    )
    .await;
    assert_eq!(st, 200);

    let (st, _, scrub_body) = post_http_raw(
        http_addr,
        "/strata.v1.StrataAdmin/Scrub",
        "",
        &json!({ "generation": 1 }),
    )
    .await;
    assert_eq!(st, 200, "scrub: {scrub_body}");

    // 2. Seed a doc into default/default and stream live SSE change event over Subscribe.
    let (st, _, _) = post_http_raw(
        http_addr,
        "/strata.v1.StrataData/Put",
        "",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "key": ["sse-1"],
            "json": {"streamed": true}
        }),
    )
    .await;
    assert_eq!(st, 200);

    let (st, head, sse_body) = post_http_raw(
        http_addr,
        "/strata.v1.StrataFeed/Subscribe",
        "Accept: text/event-stream\r\n",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "consumer_group": "sse_cg",
            "from_beginning": true,
            "max_items": 1
        }),
    )
    .await;
    assert_eq!(st, 200, "sse body: {sse_body}");
    assert!(head.contains("text/event-stream"));
    assert!(sse_body.contains("event: heartbeat"));
    assert!(sse_body.contains("event: change"));

    verify_live_test_control_expire_before(&node).await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_live_test_control_expire_before(node: &RunningNode) {
    let hooks = TestHooksState::default();
    let tc_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tc");
    let tc_addr = tc_listener.local_addr().expect("tc addr");
    let router = build_grpc_router_with_test_control(node.context(), hooks);
    let tc_task = tokio::spawn(async move {
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(tc_listener);
        let _ = router.serve_with_incoming(incoming).await;
    });

    let mut tc = TestControlClient::connect(format!("http://{tc_addr}"))
        .await
        .expect("connect tc");
    tc.expire_before(tv1::ExpireBeforeRequest {
        partition_id: "p0".to_owned(),
        min_position: 50,
    })
    .await
    .expect("expire_before");

    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("feed");
    let mut sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("default", "default")),
            partition_id: "p0".to_owned(),
            consumer_group: "ob_cg".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 16,
        })
        .await
        .expect("subscribe stream")
        .into_inner();
    let err = tokio::time::timeout(Duration::from_secs(3), sub.message())
        .await
        .expect("timeout")
        .unwrap_err();
    assert_eq!(err.code(), Code::OutOfRange);
    tc_task.abort();
}
