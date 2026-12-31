//! Live HTTP-JSON competing-consumer, KEDA scale-from-zero `/metrics`, and stateless
//! `TierProfile::Object` `DrainNode` + restart resume tests (PR 2.2).

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, NetworkConfig, PrimaryStoreConfig, ServerConfig,
    SubstrateSection, dev_config,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

const STATELESS_PID: &str = "0000000000000001";

async fn http_call(addr: SocketAddr, raw_req: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    stream.write_all(raw_req.as_bytes()).await.expect("write");
    stream.flush().await.expect("flush");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    let text = String::from_utf8(buf).expect("utf8");
    let (head, body) = text.split_once("\r\n\r\n").expect("http framing");
    let status: u16 = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    (status, body.to_owned())
}

async fn post_json(addr: SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let bytes = serde_json::to_string(body).expect("json");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{bytes}",
        bytes.len()
    );
    let (status, resp_body) = http_call(addr, &req).await;
    (
        status,
        serde_json::from_str(&resp_body).expect("parse json"),
    )
}

async fn get_text(addr: SocketAddr, path: &str) -> (u16, String) {
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    http_call(addr, &req).await
}

async fn put_http(addr: SocketAddr, key: &str) {
    let (st, _) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "key": [key],
            "json": { "k": key }
        }),
    )
    .await;
    assert_eq!(st, 200);
}

fn consume_req(pid: &str, group: &str, worker: &str) -> Value {
    json!({
        "keyspace": { "namespace": "default", "keyspace": "default" },
        "consumer_group": group,
        "partition_id": pid,
        "worker_id": worker
    })
}

async fn exercise_http_pull_extend_release_and_ack(http_addr: SocketAddr, pid: &str) {
    let mut pull1_req = consume_req(pid, "webhooks", "http-pod-1");
    pull1_req["mode"] = json!("KEY_STICKY");
    pull1_req["max_records"] = json!(1);
    let (st, pulled1) = post_json(http_addr, "/strata.v1.StrataFeed/ConsumePull", &pull1_req).await;
    assert_eq!(st, 200, "pull failed: {pulled1}");
    let did1 = pulled1["records"][0]["delivery_id"].as_u64().expect("id");
    assert_eq!(pulled1["in_flight"].as_u64(), Some(1));

    // Scrape /metrics while record is in-flight -> KEDA sees lag=2, in_flight=1.
    let (st, prom) = get_text(http_addr, "/metrics").await;
    assert_eq!(st, 200);
    assert!(prom.contains(&format!(
        "strata_consumer_lag_entries{{namespace=\"default\",keyspace=\"default\",consumer_group=\"webhooks\",partition_id=\"{pid}\"}} 2"
    )));
    assert!(prom.contains(&format!(
        "strata_consumer_in_flight{{namespace=\"default\",keyspace=\"default\",consumer_group=\"webhooks\",partition_id=\"{pid}\"}} 1"
    )));

    let mut ext_req = consume_req(pid, "webhooks", "http-pod-1");
    ext_req["delivery_ids"] = json!([did1]);
    let (st, ext) = post_json(
        http_addr,
        "/strata.v1.StrataFeed/ConsumeExtendLease",
        &ext_req,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(ext["extended_count"].as_u64(), Some(1));

    let mut rel_req = consume_req(pid, "webhooks", "http-pod-1");
    rel_req["graceful"] = json!(true);
    let (st, rel) = post_json(http_addr, "/strata.v1.StrataFeed/ConsumeRelease", &rel_req).await;
    assert_eq!(st, 200);
    assert_eq!(rel["released_count"].as_u64(), Some(1));

    let mut pull2_req = consume_req(pid, "webhooks", "http-pod-2");
    pull2_req["max_records"] = json!(8);
    let (st, pulled_all) =
        post_json(http_addr, "/strata.v1.StrataFeed/ConsumePull", &pull2_req).await;
    assert_eq!(st, 200);
    let ids: Vec<u64> = pulled_all["records"]
        .as_array()
        .expect("records")
        .iter()
        .map(|r| r["delivery_id"].as_u64().expect("id"))
        .collect();
    assert_eq!(ids.len(), 2);

    let mut ack_req = consume_req(pid, "webhooks", "http-pod-2");
    ack_req["delivery_ids"] = json!(ids);
    let (st, acked) = post_json(http_addr, "/strata.v1.StrataFeed/ConsumeAck", &ack_req).await;
    assert_eq!(st, 200);
    assert_eq!(acked["acked_count"].as_u64(), Some(2));
    assert_eq!(acked["lag_entries"].as_u64(), Some(0));
}

#[tokio::test]
async fn http_consume_endpoints_and_keda_scale_from_zero_metrics() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cc-http".to_owned(), "az-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    let node = RunningNode::start(cfg).await.expect("start node");
    let http_addr = node.http_addr().expect("http addr");
    let pid = node.context().partition_id.clone();

    put_http(http_addr, "k1").await;
    put_http(http_addr, "k2").await;
    exercise_http_pull_extend_release_and_ack(http_addr, &pid).await;

    // KEDA scale-from-zero regression (M2): with 0 workers polling, a new write immediately
    // increments strata_consumer_lag_entries on /metrics from 0 -> 1!
    put_http(http_addr, "k3").await;
    let (st, prom_after) = get_text(http_addr, "/metrics").await;
    assert_eq!(st, 200);
    assert!(
        prom_after.contains(&format!(
            "strata_consumer_lag_entries{{namespace=\"default\",keyspace=\"default\",consumer_group=\"webhooks\",partition_id=\"{pid}\"}} 1"
        )),
        "expected dynamic lag=1 for scale-from-zero, got:\n{prom_after}"
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn http_consume_validation_and_draining_rejections() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cc-val".to_owned(), "az-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    let node = RunningNode::start(cfg).await.expect("start node");
    let http_addr = node.http_addr().expect("http addr");
    let pid = node.context().partition_id.clone();

    let (st, _) = post_json(
        http_addr,
        "/strata.v1.StrataFeed/ConsumePull",
        &json!({ "consumer_group": "g1", "partition_id": pid, "worker_id": "w1", "max_records": 0 }),
    )
    .await;
    assert_eq!(st, 400);

    let (st, _) = post_json(
        http_addr,
        "/strata.v1.StrataFeed/ConsumePull",
        &json!({ "consumer_group": "g1", "partition_id": pid, "worker_id": "w1", "mode": "UNORDERD" }),
    )
    .await;
    assert_eq!(st, 400);

    let (st, _) = post_json(
        http_addr,
        "/strata.v1.StrataAdmin/DrainNode",
        &json!({ "node_id": "cc-val", "drain": true, "reason": "scale-in" }),
    )
    .await;
    assert_eq!(st, 200);

    let (st, _) = post_json(
        http_addr,
        "/strata.v1.StrataFeed/ConsumePull",
        &json!({ "consumer_group": "g1", "partition_id": pid, "worker_id": "w1" }),
    )
    .await;
    assert_eq!(st, 503);

    node.shutdown().await.expect("shutdown");
}

fn stateless_object_cfg(dir: &std::path::Path, node_id: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: "az-a".to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::Object,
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
            partition_id: STATELESS_PID.to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::DrConfig::default(),
    }
}

async fn open_stateless_stream(
    uri: String,
    worker: &str,
    credits: u32,
) -> (
    mpsc::Sender<v1::ConsumeClientMsg>,
    tonic::Streaming<v1::ConsumeServerMsg>,
) {
    let mut feed = StrataFeedClient::connect(uri).await.expect("connect feed");
    let (tx, rx) = mpsc::channel(8);
    tx.send(v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Init(v1::ConsumeInit {
            keyspace: Some(v1::KeyspaceRef {
                namespace: "default".to_owned(),
                keyspace: "default".to_owned(),
            }),
            consumer_group: "etl".to_owned(),
            partition_id: STATELESS_PID.to_owned(),
            worker_id: worker.to_owned(),
            mode: v1::ConsumeMode::KeySticky as i32,
            initial_credits: credits,
            visibility_timeout_ms: 30_000,
            max_delivery_attempts: 3,
        })),
    })
    .await
    .expect("init");
    let stream = feed
        .consume(ReceiverStream::new(rx))
        .await
        .expect("consume")
        .into_inner();
    (tx, stream)
}

async fn next_stateless_batch(
    stream: &mut tonic::Streaming<v1::ConsumeServerMsg>,
) -> Vec<v1::LeasedChangeEvent> {
    match tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("batch")
        .expect("item")
        .expect("ok")
        .msg
    {
        Some(v1::consume_server_msg::Msg::Batch(b)) => b.records,
        other => panic!("expected batch, got {other:?}"),
    }
}

fn first_string_key(ev: &v1::LeasedChangeEvent) -> String {
    match ev
        .change
        .as_ref()
        .and_then(|c| c.key.as_ref())
        .and_then(|k| k.components.first())
        .and_then(|v| v.value.as_ref())
    {
        Some(v1::key_value::Value::StringValue(s)) => s.clone(),
        _ => String::new(),
    }
}

#[tokio::test]
async fn stateless_object_profile_consume_drain_node_and_restart_resume() {
    let dir = TempDir::new().expect("tempdir");
    let ks = v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
    };
    let node1 = RunningNode::start(stateless_object_cfg(dir.path(), "stateless-1"))
        .await
        .expect("start node1");
    let mut data1 = StrataDataClient::connect(node1.endpoint_uri())
        .await
        .expect("connect data1");
    for k in ["s1", "s2"] {
        data1
            .put(v1::PutRequest {
                keyspace: Some(ks.clone()),
                key: Some(v1::TupleKey {
                    components: vec![v1::KeyValue {
                        value: Some(v1::key_value::Value::StringValue(k.to_owned())),
                    }],
                }),
                json: Bytes::from(format!(r#"{{"k":"{k}"}}"#)),
                ..v1::PutRequest::default()
            })
            .await
            .expect("put");
    }

    let (tx1, mut s1) = open_stateless_stream(node1.endpoint_uri(), "pod-1", 1).await;
    let b1 = next_stateless_batch(&mut s1).await;
    assert_eq!(first_string_key(&b1[0]), "s1");
    tx1.send(v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Ack(v1::ConsumeAck {
            delivery_ids: vec![b1[0].delivery_id],
        })),
    })
    .await
    .expect("ack s1");
    tx1.send(v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Drain(v1::ConsumeDrain {})),
    })
    .await
    .expect("drain consumer");
    assert!(
        tokio::time::timeout(Duration::from_secs(3), s1.next())
            .await
            .expect("drain closes")
            .is_none()
    );

    let mut admin1 = StrataAdminClient::connect(node1.endpoint_uri())
        .await
        .expect("connect admin1");
    let drain_resp = admin1
        .drain_node(v1::DrainNodeRequest {
            node_id: "stateless-1".to_owned(),
            drain: true,
            reason: "keda scale-in".to_owned(),
        })
        .await
        .expect("drain node")
        .into_inner();
    assert!(drain_resp.draining);
    node1.shutdown().await.expect("shutdown node1");

    // Node 2 resumes strictly at s2 (zero s1 redelivery!).
    let node2 = RunningNode::start(stateless_object_cfg(dir.path(), "stateless-2"))
        .await
        .expect("start node2");
    let (tx2, mut s2) = open_stateless_stream(node2.endpoint_uri(), "pod-2", 4).await;
    let b2 = next_stateless_batch(&mut s2).await;
    assert_eq!(b2.len(), 1);
    assert_eq!(first_string_key(&b2[0]), "s2");
    tx2.send(v1::ConsumeClientMsg {
        msg: Some(v1::consume_client_msg::Msg::Ack(v1::ConsumeAck {
            delivery_ids: vec![b2[0].delivery_id],
        })),
    })
    .await
    .expect("ack s2");

    drop(tx2);
    drop(s2);
    node2.shutdown().await.expect("shutdown node2");
}
