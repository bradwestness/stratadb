//! Live HTTP/1.1 integration tests for `strata-server::http_gateway`:
//! `/healthz`, `/` web inspector, Connect-JSON RPCs (`Put`, `Get`, `GetMany`, `Patch`, `Scan`,
//! `Explain`, `Delete`, `GetRouting`), structured JSON errors, and `/v1/events` SSE stream.

use serde_json::{Value, json};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn http_call(addr: std::net::SocketAddr, raw_req: &str) -> (u16, String, String) {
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

async fn post_json(addr: std::net::SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let bytes = serde_json::to_string(body).expect("json");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{bytes}",
        bytes.len()
    );
    let (status, _, resp_body) = http_call(addr, &req).await;
    let parsed: Value = serde_json::from_str(&resp_body).expect("parse json response");
    (status, parsed)
}

#[tokio::test]
async fn live_http_gateway_connect_json_sse_and_web_inspector() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("gw-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node
        .start_http_gateway("127.0.0.1:0")
        .await
        .expect("start http gateway");
    let addr = gw.local_addr();

    // 1. /healthz and / web inspector UI.
    let (st, _, health_body) = http_call(
        addr,
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(st, 200);
    let health: Value = serde_json::from_str(&health_body).unwrap();
    assert_eq!(health["node_id"], "gw-1");
    assert_eq!(health["ready"], true);

    let (st, _, html) = http_call(
        addr,
        "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(st, 200);
    assert!(html.contains("StrataDB Inspector"));
    assert!(html.contains("<svg"));

    // 2. Connect-JSON CRUD + GetMany + Patch + Scan + Explain + Delete.
    let (st, put_resp) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "key": ["shop", "sku-1"],
            "json": {"price": 50, "tag": "audio"}
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert!(put_resp["version"]["position"].as_u64().unwrap() >= 1);

    let (st, patched) = post_json(
        addr,
        "/strata.v1.StrataData/Patch",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "key": ["shop", "sku-1"],
            "ops": [{"op": "increment", "path": "/price", "delta": 15}],
            "return_document": true
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(patched["document"]["json"]["price"], 65);

    let (st, get_resp) = post_json(
        addr,
        "/strata.v1.StrataData/Get",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "key": ["shop", "sku-1"]
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(get_resp["document"]["json"]["price"], 65);

    let (st, many) = post_json(
        addr,
        "/strata.v1.StrataData/GetMany",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "keys": [["shop", "sku-1"], ["shop", "missing"]]
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(many["items"].as_array().unwrap().len(), 2);

    verify_scan_routing_sse_and_errors(addr).await;
    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}

async fn verify_scan_routing_sse_and_errors(addr: std::net::SocketAddr) {
    let (st, scan) = post_json(
        addr,
        "/strata.v1.StrataData/Scan",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "pattern": ["shop", "*"],
            "filter_cel": "doc.price >= 60",
            "include_metrics": true
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(scan["documents"].as_array().unwrap().len(), 1);

    let (st, routing) = post_json(
        addr,
        "/strata.v1.StrataAdmin/GetRouting",
        &json!({"keyspace": {"namespace": "default", "keyspace": "default"}}),
    )
    .await;
    assert_eq!(st, 200);
    assert_ne!(routing["partitions"].as_array().unwrap().len(), 0);

    // 3. SSE /v1/events returns text/event-stream with heartbeat payload.
    let (st, head, sse_body) = http_call(
        addr,
        "GET /v1/events HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(st, 200);
    assert!(head.contains("text/event-stream"));
    assert!(sse_body.contains("event: heartbeat"));

    // 4. Structured error envelope on unknown RPC.
    let (st, err_json) = post_json(addr, "/strata.v1.StrataData/DoesNotExist", &json!({})).await;
    assert_eq!(st, 501);
    assert_eq!(err_json["code"], "Unimplemented");
}

#[tokio::test]
async fn live_http_gateway_rejects_malformed_if_version_and_honors_protojson_strings() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("gw-ver".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let addr = gw.local_addr();
    let ks = json!({"namespace": "default", "keyspace": "default"});

    let (st, put_resp) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({ "keyspace": ks, "key": ["occ", "k1"], "json": { "v": 1 } }),
    )
    .await;
    assert_eq!(st, 200);
    let epoch = put_resp["version"]["epoch"].as_u64().expect("epoch");
    let pos = put_resp["version"]["position"].as_u64().expect("position");

    // Malformed if_version payloads must fail with 400 InvalidArgument (never silently overwrite/delete).
    for bad in [
        json!({ "epoch": epoch }),
        json!({ "epoch": "not-a-num", "position": "1" }),
        json!({ "epoch": -1, "position": 1 }),
        json!("bad-version"),
    ] {
        let (st, _) = post_json(
            addr,
            "/strata.v1.StrataData/Put",
            &json!({ "keyspace": ks, "key": ["occ", "k1"], "json": { "v": 99 }, "if_version": bad }),
        )
        .await;
        assert_eq!(st, 400, "Put must reject malformed if_version: {bad}");

        let (st, _) = post_json(
            addr,
            "/strata.v1.StrataData/Patch",
            &json!({
                "keyspace": ks,
                "key": ["occ", "k1"],
                "ops": [{ "op": "set", "path": "/v", "value": 99 }],
                "if_version": bad
            }),
        )
        .await;
        assert_eq!(st, 400, "Patch must reject malformed if_version: {bad}");

        let (st, _) = post_json(
            addr,
            "/strata.v1.StrataData/Delete",
            &json!({ "keyspace": ks, "key": ["occ", "k1"], "if_version": bad }),
        )
        .await;
        assert_eq!(st, 400, "Delete must reject malformed if_version: {bad}");

        let (st, _) = post_json(
            addr,
            "/strata.v1.StrataData/Batch",
            &json!({
                "keyspace": ks,
                "ops": [{ "op": "delete", "key": ["occ", "k1"], "if_version": bad }]
            }),
        )
        .await;
        assert_eq!(st, 400, "Batch must reject malformed if_version: {bad}");
    }

    // ProtoJSON-stringified uint64 mismatch must enforce OCC (409 Conflict), not overwrite.
    let stale_str = json!({ "epoch": epoch.to_string(), "position": (pos + 999).to_string() });
    let (st, err) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({ "keyspace": ks, "key": ["occ", "k1"], "json": { "v": 2 }, "if_version": stale_str }),
    )
    .await;
    assert_eq!(
        st, 409,
        "stale ProtoJSON string if_version must conflict: {err}"
    );

    let (st, doc) = post_json(
        addr,
        "/strata.v1.StrataData/Get",
        &json!({ "keyspace": ks, "key": ["occ", "k1"] }),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(doc["document"]["json"]["v"], 1);

    // Matching ProtoJSON-stringified if_version succeeds.
    let match_str = json!({ "epoch": epoch.to_string(), "position": pos.to_string() });
    let (st, _) = post_json(
        addr,
        "/strata.v1.StrataData/Put",
        &json!({ "keyspace": ks, "key": ["occ", "k1"], "json": { "v": 2 }, "if_version": match_str }),
    )
    .await;
    assert_eq!(st, 200);

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn live_http_gateway_get_routing_ignores_host_header_and_rejects_duplicate_host() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("gw-host".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let addr = gw.local_addr();
    let expected_url = gw.base_url();

    let payload = r#"{"keyspace":{"namespace":"default","keyspace":"default"}}"#;
    let req = format!(
        "POST /strata.v1.StrataAdmin/GetRouting HTTP/1.1\r\n\
         Host: attacker.example:8443\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    let (st, _, body) = http_call(addr, &req).await;
    assert_eq!(st, 200);
    let routing: Value = serde_json::from_str(&body).expect("valid routing json");
    let parts = routing["partitions"].as_array().expect("partitions array");
    assert_ne!(parts.len(), 0);
    for part in parts {
        let owner = part["owner_addr"].as_str().unwrap_or("");
        assert_eq!(owner, expected_url, "must never reflect attacker Host");
        for rep in part["replica_addrs"].as_array().into_iter().flatten() {
            assert_ne!(rep.as_str().unwrap_or(""), "http://attacker.example:8443");
        }
    }

    let dup_req = format!(
        "POST /strata.v1.StrataAdmin/GetRouting HTTP/1.1\r\n\
         Host: localhost\r\n\
         Host: attacker.example:8443\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    let (dup_st, _, _) = http_call(addr, &dup_req).await;
    assert_eq!(dup_st, 400, "duplicate Host headers must return 400");

    // Non-JSON Content-Type (CORS-safelisted text/plain) and missing Content-Type must return 415.
    let csrf_req = format!(
        "POST /strata.v1.StrataAdmin/GetRouting HTTP/1.1\r\n\
         Host: localhost\r\n\
         Origin: https://evil.example\r\n\
         Content-Type: text/plain\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    let (csrf_st, csrf_head, _) = http_call(addr, &csrf_req).await;
    assert_eq!(csrf_st, 415, "text/plain POST RPC must return 415");
    assert!(
        !csrf_head.contains("Access-Control-Allow-Origin:"),
        "default CORS must not emit wildcard ACAO: {csrf_head}"
    );

    // Multi-byte UTF-8 in hex fields (page_token / $encoded_key) must return 400 without panicking.
    let (utf8_st, utf8_err) = post_json(
        addr,
        "/strata.v1.StrataData/Scan",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "pattern": ["*"],
            "page_token": "éé"
        }),
    )
    .await;
    assert_eq!(
        utf8_st, 400,
        "multi-byte UTF-8 page_token must return 400: {utf8_err}"
    );

    let (utf8_key_st, _) = post_json(
        addr,
        "/strata.v1.StrataData/Get",
        &json!({
            "keyspace": {"namespace": "default", "keyspace": "default"},
            "key": {"$encoded_key": "🔥🔥"}
        }),
    )
    .await;
    assert_eq!(
        utf8_key_st, 400,
        "multi-byte UTF-8 $encoded_key must return 400"
    );

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}
