//! Live HTTP gateway integration regressions for:
//! - Multi-partition `Snapshot`, `Subscribe`, and SSE `/v1/events` after partition splits (`HTTP-PART-01`)
//! - Structured `412 MOVED` redirects for unmounted catalog keyspaces (`HTTP-PART-01`)
//! - Atomic `LogPosition`-aligned HTTP `Subscribe` batch collection & `safe_cursors` (`FEED-BATCH-01`)

use std::collections::BTreeSet;
use std::net::SocketAddr;

use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn http_call(addr: SocketAddr, raw_req: &str) -> (u16, String, String) {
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
    (status, head.to_owned(), body.to_owned())
}

async fn post_json(addr: SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let bytes = serde_json::to_string(body).expect("json");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{bytes}",
        bytes.len()
    );
    let (status, _, resp_body) = http_call(addr, &req).await;
    let parsed: Value = serde_json::from_str(&resp_body).expect("parse json response");
    (status, parsed)
}

async fn create_orders_keyspace(addr: SocketAddr) -> String {
    let (st, _) = post_json(
        addr,
        "/strata.v1.StrataAdmin/CreateKeyspace",
        &json!({
            "spec": {
                "keyspace": { "namespace": "retail", "keyspace": "orders" },
                "tier_profile": "FULL",
                "key_levels": [
                    { "name": "region", "level_type": "STRING" },
                    { "name": "id", "level_type": "STRING" }
                ],
                "group_depth": 1,
                "feed_images": "NEW_AND_OLD"
            },
            "if_not_exists": true
        }),
    )
    .await;
    assert_eq!(st, 200);
    let (st, routing) = post_json(
        addr,
        "/strata.v1.StrataAdmin/GetRouting",
        &json!({ "keyspace": { "namespace": "retail", "keyspace": "orders" } }),
    )
    .await;
    assert_eq!(st, 200);
    routing["partitions"][0]["partition_id"]
        .as_str()
        .expect("initial partition id")
        .to_owned()
}

async fn put_order(addr: SocketAddr, region: &str, id: &str) {
    let (st, _) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({
            "keyspace": { "namespace": "retail", "keyspace": "orders" },
            "key": [region, id],
            "json": { "region": region, "id": id }
        }),
    )
    .await;
    assert_eq!(st, 200);
}

async fn verify_paginated_split_snapshot(addr: SocketAddr) {
    let mut seen_keys = BTreeSet::new();
    let mut resume_after: Option<String> = None;
    loop {
        let mut req = json!({
            "keyspace": { "namespace": "retail", "keyspace": "orders" },
            "batch_size": 2,
            "max_batches": 1
        });
        if let Some(ref tok) = resume_after {
            req["resume_after"] = json!(tok);
        }
        let (st, snap) = post_json(addr, "/strata.v1.StrataData/Snapshot", &req).await;
        assert_eq!(st, 200, "snapshot failed: {snap}");
        for doc in snap["documents"].as_array().expect("docs array") {
            let k0 = doc["key"][0].as_str().unwrap();
            let k1 = doc["key"][1].as_str().unwrap();
            assert!(
                seen_keys.insert(format!("{k0}:{k1}")),
                "duplicate snapshot key {k0}:{k1}"
            );
        }
        if snap["done"] == json!(true) {
            break;
        }
        resume_after = snap["resume_after"].as_str().map(str::to_owned);
        assert!(
            resume_after.is_some(),
            "expected resume_after when done=false"
        );
    }
    assert_eq!(
        seen_keys,
        BTreeSet::from([
            "a:1".to_owned(),
            "a:post".to_owned(),
            "b:1".to_owned(),
            "y:1".to_owned(),
            "z:1".to_owned(),
            "z:post".to_owned(),
        ])
    );
}

async fn verify_split_subscribe_and_sse(addr: SocketAddr) {
    let (st, sub) = post_json(
        addr,
        "/strata.v1.StrataFeed/Subscribe",
        &json!({
            "keyspace": { "namespace": "retail", "keyspace": "orders" },
            "consumer_group": "cg_split",
            "from_beginning": true,
            "max_items": 32,
            "wait_ms": 200
        }),
    )
    .await;
    assert_eq!(st, 200, "subscribe failed: {sub}");
    let sub_pids: BTreeSet<String> = sub["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|it| it["cursor"]["partition_id"].as_str().map(str::to_owned))
        .collect();
    assert!(
        sub_pids.contains("orders_left"),
        "missing orders_left: {sub}"
    );
    assert!(
        sub_pids.contains("orders_right"),
        "missing orders_right: {sub}"
    );
    let safe_pids: BTreeSet<String> = sub["safe_cursors"]
        .as_array()
        .expect("safe_cursors")
        .iter()
        .filter_map(|c| c["partition_id"].as_str().map(str::to_owned))
        .collect();
    assert!(safe_pids.contains("orders_left"));
    assert!(safe_pids.contains("orders_right"));

    let (st, head, sse_body) = http_call(
        addr,
        "GET /v1/events?namespace=retail&keyspace=orders&from_beginning=true&max_events=2 HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(st, 200);
    assert!(head.contains("text/event-stream"));
    assert!(
        sse_body.contains("orders_left"),
        "SSE missing orders_left: {sse_body}"
    );
    assert!(
        sse_body.contains("orders_right"),
        "SSE missing orders_right: {sse_body}"
    );
}

#[tokio::test]
async fn live_http_snapshot_subscribe_and_sse_cover_all_split_partitions() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(
        "split-gw-1".to_owned(),
        "zone-a".to_owned(),
        dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let addr = gw.local_addr();

    let parent_pid = create_orders_keyspace(addr).await;
    for (r, id) in [("a", "1"), ("b", "1"), ("y", "1"), ("z", "1")] {
        put_order(addr, r, id).await;
    }
    let (st, split_resp) = post_json(
        addr,
        "/strata.v1.StrataAdmin/SplitPartition",
        &json!({
            "keyspace": { "namespace": "retail", "keyspace": "orders" },
            "partition_id": parent_pid,
            "left_child_id": "orders_left",
            "right_child_id": "orders_right"
        }),
    )
    .await;
    assert_eq!(st, 200, "split failed: {split_resp}");

    put_order(addr, "a", "post").await;
    put_order(addr, "z", "post").await;

    verify_paginated_split_snapshot(addr).await;
    verify_split_subscribe_and_sse(addr).await;

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}

async fn assert_unmounted_moved_redirects(addr: SocketAddr, orders_pid: &str) {
    let ks = json!({ "namespace": "retail", "keyspace": "orders" });
    let (st, sub_err) = post_json(
        addr,
        "/strata.v1.StrataFeed/Subscribe",
        &json!({ "keyspace": ks, "consumer_group": "cg", "from_beginning": true }),
    )
    .await;
    assert_eq!(
        st, 412,
        "expected 412 MOVED on unmounted Subscribe: {sub_err}"
    );
    assert_eq!(sub_err["reason"], "MOVED");
    assert_eq!(
        sub_err["moved"]["partitions"][0]["partition_id"],
        orders_pid
    );

    let (st, snap_err) = post_json(
        addr,
        "/strata.v1.StrataData/Snapshot",
        &json!({ "keyspace": ks }),
    )
    .await;
    assert_eq!(
        st, 412,
        "expected 412 MOVED on unmounted Snapshot: {snap_err}"
    );
    assert_eq!(snap_err["reason"], "MOVED");
    assert_eq!(
        snap_err["moved"]["partitions"][0]["partition_id"],
        orders_pid
    );

    let (st, _, sse_err_raw) = http_call(
        addr,
        "GET /v1/events?namespace=retail&keyspace=orders HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(
        st, 412,
        "expected 412 MOVED on unmounted SSE: {sse_err_raw}"
    );
    let sse_err: Value = serde_json::from_str(&sse_err_raw).expect("sse err json");
    assert_eq!(sse_err["reason"], "MOVED");

    let (st, missing_err) = post_json(
        addr,
        "/strata.v1.StrataFeed/Subscribe",
        &json!({
            "keyspace": { "namespace": "retail", "keyspace": "missing_ks" },
            "consumer_group": "cg",
            "from_beginning": true
        }),
    )
    .await;
    assert_eq!(st, 404, "missing keyspace must return 404: {missing_err}");
}

#[tokio::test]
async fn live_http_unmounted_keyspace_returns_moved_redirect_instead_of_not_found() {
    let shared_dir = TempDir::new().expect("tempdir");
    let mut cfg_a = dev_config(
        "node-a".to_owned(),
        "zone-a".to_owned(),
        shared_dir.path(),
        false,
    );
    "127.0.0.1:0".clone_into(&mut cfg_a.network.listen_addr);
    cfg_a.substrate.log.as_mut().expect("log").path = shared_dir.path().join("node-a-journal");
    let node_a = RunningNode::start(cfg_a).await.expect("start node A");
    let gw_a = node_a
        .start_http_gateway("127.0.0.1:0")
        .await
        .expect("gw A");

    let mut cfg_b = dev_config(
        "node-b".to_owned(),
        "zone-b".to_owned(),
        shared_dir.path(),
        false,
    );
    "127.0.0.1:0".clone_into(&mut cfg_b.network.listen_addr);
    cfg_b.substrate.log.as_mut().expect("log").path = shared_dir.path().join("node-b-journal");
    cfg_b.network.partition_id = "p0-b".to_owned();
    let node_b = RunningNode::start(cfg_b).await.expect("start node B");
    let gw_b = node_b
        .start_http_gateway("127.0.0.1:0")
        .await
        .expect("gw B");

    let orders_pid = create_orders_keyspace(gw_b.local_addr()).await;
    assert_unmounted_moved_redirects(gw_a.local_addr(), &orders_pid).await;

    let mut feed_a = StrataFeedClient::connect(node_a.endpoint_uri())
        .await
        .expect("connect feed A");
    let grpc_err = feed_a
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: "retail".to_owned(),
                keyspace: "orders".to_owned(),
            }),
            consumer_group: "cg".to_owned(),
            partition_id: orders_pid,
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 10,
        })
        .await
        .expect_err("gRPC subscribe on non-owner must return MOVED");
    assert_eq!(grpc_err.code(), tonic::Code::FailedPrecondition);

    gw_b.shutdown().await;
    node_b.shutdown().await.expect("shutdown B");
    gw_a.shutdown().await;
    node_a.shutdown().await.expect("shutdown A");
}

#[tokio::test]
async fn live_http_subscribe_never_splits_multi_op_batch_across_max_items() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(
        "batch-gw-1".to_owned(),
        "zone-a".to_owned(),
        dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let addr = gw.local_addr();
    let ks = json!({ "namespace": "default", "keyspace": "default" });

    let (st, _) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({ "keyspace": ks, "key": ["g", "k0"], "json": { "n": 0 } }),
    )
    .await;
    assert_eq!(st, 200);

    let ops: Vec<Value> = (1..=6)
        .map(|i| json!({ "op": "put", "key": ["g", format!("b{i}")], "json": { "n": i } }))
        .collect();
    let (st, _) = post_json(
        addr,
        "/strata.v1.StrataData/Batch",
        &json!({ "keyspace": ks, "idempotency_key": "multi-op-batch", "ops": ops }),
    )
    .await;
    assert_eq!(st, 200);

    let (st, _) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({ "keyspace": ks, "key": ["g", "k7"], "json": { "n": 7 } }),
    )
    .await;
    assert_eq!(st, 200);

    let mut observed_keys = Vec::new();
    let mut poll_sizes = Vec::new();
    for _ in 0..5 {
        let (st, sub) = post_json(
            addr,
            "/strata.v1.StrataFeed/Subscribe",
            &json!({
                "keyspace": ks,
                "consumer_group": "cg_atomic",
                "from_checkpoint": true,
                "max_items": 4,
                "wait_ms": 150
            }),
        )
        .await;
        assert_eq!(st, 200, "subscribe failed: {sub}");
        let items = sub["items"].as_array().expect("items");
        if items.is_empty() {
            break;
        }
        poll_sizes.push(items.len());
        for it in items {
            observed_keys.push(it["key"][1].as_str().unwrap().to_owned());
        }
        let safe = sub["safe_cursors"].as_array().expect("safe_cursors");
        assert!(!safe.is_empty(), "completed items must report safe_cursors");
        let (cp_st, _) = post_json(
            addr,
            "/strata.v1.StrataFeed/Checkpoint",
            &json!({
                "keyspace": ks,
                "consumer_group": "cg_atomic",
                "cursors": safe
            }),
        )
        .await;
        assert_eq!(cp_st, 200);
    }

    assert_eq!(poll_sizes, vec![1, 6, 1]);
    assert_eq!(
        observed_keys,
        vec!["k0", "b1", "b2", "b3", "b4", "b5", "b6", "k7"]
    );

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}
