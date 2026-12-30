//! Live end-to-end gRPC, HTTP/JSON, and SSE tests for `Watch`, `History` / `as_of`,
//! and `Aggregate` pushdown across full-tier and stateless `memory-object` modes.

mod regressions;
mod regressions_round2;

use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use strata_node::TierProfile;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_stream::StreamExt;

pub(crate) fn default_ks() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
    }
}

pub(crate) fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|p| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*p).to_owned())),
            })
            .collect(),
    }
}

pub(crate) fn agg_spec(alias: &str, op: v1::AggregateOp, field_path: &str) -> v1::AggregateSpec {
    v1::AggregateSpec {
        alias: alias.to_owned(),
        op: op as i32,
        field_path: field_path.to_owned(),
    }
}

pub(crate) fn prefix_pattern(prefix: &str) -> v1::KeyPattern {
    v1::KeyPattern {
        components: vec![
            v1::KeyComponentMatcher {
                matcher: Some(v1::key_component_matcher::Matcher::Exact(v1::KeyValue {
                    value: Some(v1::key_value::Value::StringValue(prefix.to_owned())),
                })),
            },
            v1::KeyComponentMatcher {
                matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
            },
        ],
    }
}

async fn start_dev_with_http(id: &str) -> (TempDir, RunningNode) {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(id.to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    let node = RunningNode::start(cfg).await.expect("start dev node");
    (dir, node)
}

async fn http_post_json(addr: std::net::SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let payload = serde_json::to_vec(body).expect("encode json");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    stream.write_all(req.as_bytes()).await.expect("write req");
    stream.write_all(&payload).await.expect("write body");
    stream.flush().await.expect("flush");

    let mut raw = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut raw)
        .await
        .expect("read http");
    let text = String::from_utf8_lossy(&raw);
    let (head, body_str) = text.split_once("\r\n\r\n").expect("http split");
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .expect("http status");
    let parsed: Value = serde_json::from_str(body_str.trim()).expect("parse json response");
    (status, parsed)
}

pub(crate) fn get_req(key: &v1::TupleKey, as_of_micros: Option<i64>) -> v1::GetRequest {
    v1::GetRequest {
        keyspace: Some(default_ks()),
        key: Some(key.clone()),
        consistency: v1::ReadConsistency::Linearizable as i32,
        as_of_micros,
    }
}

pub(crate) async fn put_doc(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    parts: &[&str],
    payload: &str,
) {
    data.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(parts)),
        json: Bytes::from(payload.as_bytes().to_vec()),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put doc");
}

#[tokio::test]
async fn live_history_and_get_as_of_tracks_versions_and_deletes_in_dev_and_emulator() {
    for is_emulator in [false, true] {
        run_history_case(is_emulator).await;
    }
}

async fn run_history_case(is_emulator: bool) {
    let (_dir, node) = if is_emulator {
        let dir = TempDir::new().expect("tempdir");
        let mut cfg = dev_config("emu-hist".to_owned(), "local".to_owned(), dir.path(), true);
        "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
        cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
        cfg.node.default_profile = TierProfile::MemoryObject;
        cfg.substrate.log = None;
        let node = RunningNode::start(cfg).await.expect("start emulator");
        assert!(node.context().stateless.read().await.is_some());
        (dir, node)
    } else {
        start_dev_with_http("dev-hist").await
    };
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect");
    let key = str_key(&["orders", "o1"]);
    put_doc(
        &mut data,
        &["orders", "o1"],
        r#"{"status":"created","amount":10}"#,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    put_doc(
        &mut data,
        &["orders", "o1"],
        r#"{"status":"paid","amount":25}"#,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    data.delete(v1::DeleteRequest {
        keyspace: Some(default_ks()),
        key: Some(key.clone()),
        ..v1::DeleteRequest::default()
    })
    .await
    .expect("delete v3");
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
        .expect("history rpc")
        .into_inner();
    assert_eq!(hist.entries.len(), 3, "emulator={is_emulator}");
    assert!(!hist.entries[0].deleted && !hist.entries[1].deleted && hist.entries[2].deleted);
    assert_eq!(hist.entries[2].delete_reason, 1);

    verify_as_of_and_http_history(&mut data, &node, &key, &hist.entries).await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_as_of_and_http_history(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    node: &RunningNode,
    key: &v1::TupleKey,
    entries: &[v1::HistoryEntry],
) {
    let (t0, t1, t2, t3) = (
        entries[0].committed_at_micros - 1,
        entries[0].committed_at_micros,
        entries[1].committed_at_micros,
        entries[2].committed_at_micros,
    );
    assert!(
        data.get(get_req(key, Some(t0)))
            .await
            .expect("t0")
            .into_inner()
            .document
            .is_none()
    );
    let g1 = data
        .get(get_req(key, Some(t1)))
        .await
        .expect("t1")
        .into_inner();
    let d1: Value = serde_json::from_slice(&g1.document.expect("doc at t1").json).expect("json");
    assert_eq!(d1["status"], "created");
    assert!(
        data.get(get_req(key, Some(t3)))
            .await
            .expect("t3")
            .into_inner()
            .document
            .is_none()
    );

    let http_addr = node.http_addr().expect("http addr");
    let (st, http_get) = http_post_json(
        http_addr,
        "/strata.v1.StrataData/Get",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "key": ["orders", "o1"],
            "as_of_micros": t2,
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(http_get["document"]["json"]["status"], "paid");
    let (st, http_hist) = http_post_json(
        http_addr,
        "/strata.v1.StrataData/History",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "key": ["orders", "o1"],
            "limit": 2,
            "reverse": true,
        }),
    )
    .await;
    assert_eq!(st, 200);
    let arr = http_hist["entries"].as_array().expect("entries array");
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["deleted"], true);
    assert_eq!(arr[1]["json"]["status"], "paid");
}

#[tokio::test]
async fn live_aggregate_pushdown_over_grpc_and_http() {
    let (_dir, node) = start_dev_with_http("dev-agg").await;
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect");

    let seed = [
        (
            "electronics",
            "s1",
            r#"{"brand":"acoustix","price":100,"stock":4}"#,
        ),
        (
            "electronics",
            "s2",
            r#"{"brand":"acoustix","price":200,"stock":6}"#,
        ),
        (
            "electronics",
            "s3",
            r#"{"brand":"sonora","price":300,"stock":0}"#,
        ),
        ("home", "s4", r#"{"brand":"brewco","price":50,"stock":3}"#),
    ];
    for (cat, sku, payload) in seed {
        data.put(v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&[cat, sku])),
            json: Bytes::from(payload.as_bytes().to_vec()),
            ..v1::PutRequest::default()
        })
        .await
        .expect("seed put");
    }

    let resp = data
        .aggregate(v1::AggregateRequest {
            keyspace: Some(default_ks()),
            pattern: Some(prefix_pattern("electronics")),
            filter_cel: Some("doc.stock > 0".to_owned()),
            group_by: vec!["key[0]".to_owned(), "doc.brand".to_owned()],
            metrics: vec![
                agg_spec("count", v1::AggregateOp::Count, ""),
                agg_spec("total_stock", v1::AggregateOp::Sum, "/stock"),
                agg_spec("min_price", v1::AggregateOp::Min, "/price"),
                agg_spec("max_price", v1::AggregateOp::Max, "/price"),
                agg_spec("avg_price", v1::AggregateOp::Avg, "doc.price"),
            ],
            consistency: v1::ReadConsistency::Linearizable as i32,
            include_metrics: true,
            partition_id: None,
        })
        .await
        .expect("aggregate rpc")
        .into_inner();

    assert_aggregate_bucket(&resp);
    let http_addr = node.http_addr().expect("http addr");
    let (st, http_agg) = http_post_json(
        http_addr,
        "/strata.v1.StrataData/Aggregate",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": ["electronics", "*"],
            "group_by": ["doc.brand"],
            "metrics": [
                { "alias": "n", "op": "COUNT" },
                { "alias": "sum_price", "op": "SUM", "field_path": "/price" }
            ],
            "include_metrics": true
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(http_agg["total_matched_docs"], 3);
    assert_eq!(http_agg["buckets"].as_array().expect("buckets").len(), 2);

    node.shutdown().await.expect("shutdown");
}

fn assert_aggregate_bucket(resp: &v1::AggregateResponse) {
    assert_eq!(resp.total_matched_docs, 2);
    assert_eq!(resp.buckets.len(), 1);
    let b = &resp.buckets[0];
    assert_eq!(b.group_values, vec!["electronics", "acoustix"]);
    assert_eq!(
        b.values["count"].value,
        Some(v1::aggregate_value::Value::IntValue(2))
    );
    assert_eq!(
        b.values["total_stock"].value,
        Some(v1::aggregate_value::Value::IntValue(10))
    );
    assert_eq!(
        b.values["min_price"].value,
        Some(v1::aggregate_value::Value::IntValue(100))
    );
    assert_eq!(
        b.values["max_price"].value,
        Some(v1::aggregate_value::Value::IntValue(200))
    );
    assert_eq!(
        b.values["avg_price"].value,
        Some(v1::aggregate_value::Value::FloatValue(150.0))
    );
    assert!(resp.metrics.is_some());
}

#[tokio::test]
async fn live_watch_emits_initial_sync_and_entered_updated_left_over_grpc_and_sse() {
    let (_dir, node) = start_dev_with_http("dev-watch").await;
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");

    // Seed one matching doc and one non-matching doc before opening Watch.
    put_doc(&mut data, &["inv", "sku1"], r#"{"stock":3}"#).await;
    put_doc(&mut data, &["inv", "sku2"], r#"{"stock":20}"#).await;

    let mut stream = feed
        .watch(v1::WatchRequest {
            keyspace: Some(default_ks()),
            pattern: Some(prefix_pattern("inv")),
            filter_cel: Some("doc.stock <= 5".to_owned()),
            partition_id: "p0".to_owned(),
            include_initial: true,
            max_batch_size: 64,
        })
        .await
        .expect("open watch")
        .into_inner();

    // 1. Initial ENTERED for sku1 followed by initial_sync_complete = true.
    let first = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("first timeout")
        .expect("first some")
        .expect("first ok");
    match first.item {
        Some(v1::watch_item::Item::Event(ev)) => {
            assert_eq!(ev.transition, v1::WatchTransition::Entered as i32);
        }
        other => panic!("expected initial ENTERED event, got {other:?}"),
    }
    let sync = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .expect("sync timeout")
        .expect("sync some")
        .expect("sync ok");
    assert_eq!(
        sync.item,
        Some(v1::watch_item::Item::InitialSyncComplete(true))
    );

    // 2. Mutate sku2 20 -> 4 (ENTERED), sku1 3 -> 1 (UPDATED), sku1 1 -> 12 (LEFT), sku2 delete (LEFT).
    put_doc(&mut data, &["inv", "sku2"], r#"{"stock":4}"#).await;
    put_doc(&mut data, &["inv", "sku1"], r#"{"stock":1}"#).await;
    put_doc(&mut data, &["inv", "sku1"], r#"{"stock":12}"#).await;
    data.delete(v1::DeleteRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(&["inv", "sku2"])),
        ..v1::DeleteRequest::default()
    })
    .await
    .expect("sku2 delete");

    let mut transitions = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while transitions.len() < 4 {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let item = tokio::time::timeout(rem, stream.next())
            .await
            .expect("watch event timeout")
            .expect("stream open")
            .expect("ok item");
        if let Some(v1::watch_item::Item::Event(ev)) = item.item {
            transitions.push(ev.transition);
        }
    }
    assert_eq!(
        transitions,
        vec![
            v1::WatchTransition::Entered as i32,
            v1::WatchTransition::Updated as i32,
            v1::WatchTransition::Left as i32,
            v1::WatchTransition::Left as i32,
        ]
    );

    // 3. HTTP SSE Watch check (`Accept: text/event-stream` + `include_initial: true`).
    put_doc(&mut data, &["inv", "sku3"], r#"{"stock":2}"#).await;
    verify_watch_sse(node.http_addr().expect("http addr")).await;

    node.shutdown().await.expect("shutdown");
}

async fn verify_watch_sse(http_addr: std::net::SocketAddr) {
    let mut tcp = TcpStream::connect(http_addr).await.expect("connect sse");
    let body = serde_json::to_vec(&json!({
        "keyspace": { "namespace": "default", "keyspace": "default" },
        "pattern": ["inv", "*"],
        "filter_cel": "doc.stock <= 5",
        "include_initial": true,
        "max_items": 2,
    }))
    .expect("json");
    let req = format!(
        "POST /strata.v1.StrataFeed/Watch HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    tcp.write_all(req.as_bytes()).await.expect("write sse req");
    tcp.write_all(&body).await.expect("write sse body");
    tcp.flush().await.expect("flush sse");

    let mut reader = BufReader::new(tcp);
    let mut collected = String::new();
    let sse_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rem = sse_deadline.saturating_duration_since(tokio::time::Instant::now());
        let mut line = String::new();
        let n = tokio::time::timeout(rem, reader.read_line(&mut line))
            .await
            .expect("sse read timeout")
            .expect("sse read ok");
        if n == 0 {
            break;
        }
        collected.push_str(&line);
        if collected.contains("event: initial_sync_complete") {
            break;
        }
    }
    assert!(collected.contains("text/event-stream"));
    assert!(collected.contains("event: watch"));
    assert!(collected.contains("\"transition\":\"ENTERED\""));
    assert!(collected.contains("event: initial_sync_complete"));
}
