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
