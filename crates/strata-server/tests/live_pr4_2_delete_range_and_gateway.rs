//! Live integration tests for PR 4.2 `DeleteRange` (primary `Full`, stateless `oblog`,
//! and HTTP Gateway) and HTTP/Connect gateway parity (`KeyRange`, `Aggregate.sample_counts`,
//! full `Explain` + `index_hint`, `GetMany.read_position`/`Strata-Filter-Errors`,
//! `/healthz` & `/readyz` draining, Prometheus `strata_clock_skew_clamps_total`).

use std::net::SocketAddr;

use bytes::Bytes;
use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn tuple_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|s| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*s).to_owned())),
            })
            .collect(),
    }
}

fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

fn ks_ref(ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: ks.to_owned(),
    }
}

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

async fn get_http(addr: SocketAddr, path: &str) -> (u16, String, String) {
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    http_call(addr, &req).await
}

async fn post_json(addr: SocketAddr, path: &str, body: &Value) -> (u16, String, Value) {
    let bytes = serde_json::to_string(body).expect("json");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{bytes}",
        bytes.len()
    );
    let (status, head, text) = http_call(addr, &req).await;
    let parsed = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
    (status, head, parsed)
}

#[tokio::test]
async fn delete_range_works_on_primary_full_stateless_oblog_and_http_gateway() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("n1".into(), "z1".into(), dir.path(), false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let http_addr = gw.local_addr();
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data client");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("admin client");

    // 1. Primary Full: insert a0..a2, b0..b3, c0 and paginate DeleteRange [b0, c0) with max=2.
    for k in ["a0", "a1", "a2", "b0", "b1", "b2", "b3", "c0"] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("default")),
            key: Some(tuple_key(&[k])),
            json: Bytes::from(format!(r#"{{"k":"{k}"}}"#)),
            ..Default::default()
        })
        .await
        .expect("put full");
    }

    let page1 = data
        .delete_range(v1::DeleteRangeRequest {
            keyspace: Some(ks_ref("default")),
            start_key: Some(tuple_key(&["b0"])),
            end_key: Some(tuple_key(&["c0"])),
            max_deletes: 2,
            ..Default::default()
        })
        .await
        .expect("delete_range page 1")
        .into_inner();
    assert_eq!(page1.deleted_count, 2);
    assert!(page1.has_more);
    assert!(!page1.next_start_key.is_empty());

    // Continue via HTTP Gateway DeleteRange with hex-encoded next_start_key.
    let (st, _, gw_del) = post_json(
        http_addr,
        "/strata.v1.StrataData/DeleteRange",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "start_key": to_hex(&page1.next_start_key),
            "end_key": ["c0"],
            "max_deletes": 10
        }),
    )
    .await;
    assert_eq!(st, 200, "gateway delete_range failed: {gw_del}");
    assert_eq!(gw_del["deleted_count"], json!(2));
    assert_eq!(gw_del["has_more"], json!(false));

    for (k, want_found) in [("a0", true), ("b0", false), ("b3", false), ("c0", true)] {
        let got = data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("default")),
                key: Some(tuple_key(&[k])),
                ..Default::default()
            })
            .await
            .expect("get")
            .into_inner();
        assert_eq!(got.document.is_some(), want_found, "key {k}");
    }

    verify_oblog_delete_range(&mut admin, &mut data).await;

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_oblog_delete_range(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    data: &mut StrataDataClient<tonic::transport::Channel>,
) {
    // 2. Dynamic stateless Object keyspace with docs preceding start_key (verifies range scan).
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(v1::KeyspaceSpec {
                keyspace: Some(ks_ref("obj_range")),
                tier_profile: v1::TierProfile::Object as i32,
                key_levels: vec![v1::KeyLevelSpec {
                    name: "id".to_owned(),
                    level_type: v1::KeyLevelType::String as i32,
                }],
                group_depth: 1,
                ..Default::default()
            }),
            if_not_exists: true,
        })
        .await
        .expect("create obj_range");

    for k in ["a0", "a1", "a2", "a3", "b0", "b1", "b2", "c0"] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("obj_range")),
            key: Some(tuple_key(&[k])),
            json: Bytes::from(format!(r#"{{"k":"{k}"}}"#)),
            ..Default::default()
        })
        .await
        .expect("put obj_range");
    }

    let ob1 = data
        .delete_range(v1::DeleteRangeRequest {
            keyspace: Some(ks_ref("obj_range")),
            start_key: Some(tuple_key(&["b0"])),
            end_key: Some(tuple_key(&["c0"])),
            max_deletes: 2,
            ..Default::default()
        })
        .await
        .expect("oblog delete_range 1")
        .into_inner();
    assert_eq!(ob1.deleted_count, 2);
    assert!(ob1.has_more);

    let next_tk = strata_server::grpc::convert::encoded_bytes_to_tuple_key(&ob1.next_start_key)
        .expect("decode next_start_key");
    let ob2 = data
        .delete_range(v1::DeleteRangeRequest {
            keyspace: Some(ks_ref("obj_range")),
            start_key: Some(next_tk),
            end_key: Some(tuple_key(&["c0"])),
            max_deletes: 10,
            ..Default::default()
        })
        .await
        .expect("oblog delete_range 2")
        .into_inner();
    assert_eq!(ob2.deleted_count, 1);
    assert!(!ob2.has_more);

    for (k, want_found) in [
        ("a0", true),
        ("a3", true),
        ("b0", false),
        ("b2", false),
        ("c0", true),
    ] {
        let got = data
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("obj_range")),
                key: Some(tuple_key(&[k])),
                ..Default::default()
            })
            .await
            .expect("get obj")
            .into_inner();
        assert_eq!(got.document.is_some(), want_found, "obj key {k}");
    }
}

#[tokio::test]
async fn http_gateway_parity_key_range_aggregate_explain_get_many_healthz_and_metrics() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("n1".into(), "z1".into(), dir.path(), false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let http_addr = gw.local_addr();
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");

    for (k, v) in [("k1", 10), ("k2", 20), ("k3", 30), ("k4", 40)] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("default")),
            key: Some(tuple_key(&[k])),
            json: Bytes::from(format!(r#"{{"grp":"g1","score":{v}}}"#)),
            ..Default::default()
        })
        .await
        .expect("put");
    }

    // 1. KeyRange shorthand (`gte`/`lt`) + explicit (`range`) in HTTP Scan.
    let (st, _, scan_short) = post_json(
        http_addr,
        "/strata.v1.StrataData/Scan",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": [{ "gte": "k2", "lt": "k4" }],
            "limit": 10
        }),
    )
    .await;
    assert_eq!(st, 200, "scan shorthand: {scan_short}");
    assert_eq!(scan_short["documents"].as_array().map(Vec::len), Some(2));

    let (st, _, scan_exp) = post_json(
        http_addr,
        "/strata.v1.StrataData/Scan",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": [{ "range": { "start": "k1", "end": "k2", "start_inclusive": true, "end_inclusive": true } }],
            "limit": 10
        }),
    )
    .await;
    assert_eq!(st, 200, "scan explicit: {scan_exp}");
    assert_eq!(scan_exp["documents"].as_array().map(Vec::len), Some(2));

    // 2. Aggregate returns sample_counts for multi-partition AVG merge.
    let (st, _, agg) = post_json(
        http_addr,
        "/strata.v1.StrataData/Aggregate",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": ["*"],
            "group_by": ["grp"],
            "metrics": [{ "op": "avg", "field_path": "score", "alias": "avg_score" }]
        }),
    )
    .await;
    assert_eq!(st, 200, "aggregate: {agg}");
    assert_eq!(agg["buckets"][0]["values"]["avg_score"], json!(25.0));
    assert_eq!(agg["buckets"][0]["sample_counts"]["avg_score"], json!(4));

    // 3. Explain + GetMany parity.
    verify_gateway_explain_and_get_many(http_addr).await;
    verify_gateway_invalid_inputs_and_drain(http_addr, &node).await;

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_gateway_explain_and_get_many(http_addr: SocketAddr) {
    // 3. Explain returns full plan fields and forwards index_hint.
    let (st, _, exp) = post_json(
        http_addr,
        "/strata.v1.StrataData/Explain",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": ["*"],
            "reverse": true
        }),
    )
    .await;
    assert_eq!(st, 200, "explain: {exp}");
    assert_eq!(exp["reverse"], json!(true));
    assert!(exp.get("routing_version").is_some());
    assert!(exp.get("skip_scan_fallback_threshold").is_some());
    assert!(exp.get("pruned_partition_ids").is_some());

    let (hint_st, _, _) = post_json(
        http_addr,
        "/strata.v1.StrataData/Explain",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": ["*"],
            "index_hint": "by_score"
        }),
    )
    .await;
    assert_eq!(hint_st, 404, "index_hint must be forwarded to Explain");

    // 4. GetMany returns read_position per item + filter_errors & Strata-Filter-Errors header.
    let (st, head, gm) = post_json(
        http_addr,
        "/strata.v1.StrataData/GetMany",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "keys": [["k1"]],
            "filter_cel": "doc.score / 0 > 1"
        }),
    )
    .await;
    assert_eq!(st, 200, "get_many: {gm}");
    assert!(
        gm["items"][0]["read_position"]["position"]
            .as_u64()
            .unwrap_or(0)
            > 0
    );
    assert_eq!(gm["filter_errors"], json!(1));
    assert!(
        head.to_ascii_lowercase()
            .contains("strata-filter-errors: 1"),
        "expected Strata-Filter-Errors header in: {head}"
    );
}

async fn verify_gateway_invalid_inputs_and_drain(http_addr: SocketAddr, node: &RunningNode) {
    // 5. Prometheus /metrics includes strata_clock_skew_clamps_total.
    let (st, _, metrics_body) = get_http(http_addr, "/metrics").await;
    assert_eq!(st, 200);
    assert!(
        metrics_body.contains("strata_clock_skew_clamps_total"),
        "missing strata_clock_skew_clamps_total in /metrics"
    );

    // 6. Invalid HTTP inputs rejected with 400 (bad hex, bad max_deletes, conflicting bounds,
    //    bad durability, non-object body).
    let (bad_hex, _, _) = post_json(
        http_addr,
        "/strata.v1.StrataData/DeleteRange",
        &json!({ "keyspace": { "namespace": "default", "keyspace": "default" }, "start_key": "deadbeef" }),
    )
    .await;
    assert_eq!(bad_hex, 400, "invalid hex range key must return 400");
    let (bad_max, _, _) = post_json(
        http_addr,
        "/strata.v1.StrataData/DeleteRange",
        &json!({ "keyspace": { "namespace": "default", "keyspace": "default" }, "max_deletes": -1 }),
    )
    .await;
    assert_eq!(bad_max, 400, "negative max_deletes must return 400");
    let (bad_range, _, _) = post_json(
        http_addr,
        "/strata.v1.StrataData/Scan",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": [{ "gte": "k1", "gt": "k2" }]
        }),
    )
    .await;
    assert_eq!(bad_range, 400, "conflicting gte+gt must return 400");
    let (bad_dur, _, _) = post_json(
        http_addr,
        "/strata.v1.StrataData/DeleteRange",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "durability": "bogus"
        }),
    )
    .await;
    assert_eq!(bad_dur, 400, "invalid durability must return 400");
    let (bad_body, _, _) =
        post_json(http_addr, "/strata.v1.StrataData/DeleteRange", &json!([])).await;
    assert_eq!(bad_body, 400, "non-object JSON body must return 400");

    // 7. /healthz reports ready=false, draining=true (and /readyz returns 503) during drain.
    node.context().set_draining(true);
    let (st, _, hz_text) = get_http(http_addr, "/healthz").await;
    assert_eq!(st, 200);
    let hz: Value = serde_json::from_str(&hz_text).expect("healthz json");
    assert_eq!(hz["ready"], json!(false));
    assert_eq!(hz["draining"], json!(true));
    let (rz_st, _, _) = get_http(http_addr, "/readyz").await;
    assert_eq!(rz_st, 503);
}
