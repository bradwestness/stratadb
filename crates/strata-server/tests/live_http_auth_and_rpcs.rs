//! Live integration tests verifying OIDC/JWT + namespace RBAC enforcement (`AC-01`..`AC-06`)
//! across both gRPC services and the Connect/HTTP-JSON gateway, plus newly wired gateway RPCs
//! (`Batch`, `Snapshot`, `Scan` pagination & `Strata-Filter-Errors`, `EnsureConsumer`,
//! `ListConsumers`, `DropConsumer`, `Subscribe`, `Checkpoint`, `GetCheckpoints`).

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use strata_node::security::jwt::AudienceClaim;
use strata_node::security::{
    AuthMode, JwtClaims, JwtVerifier, NamespaceAccess, OidcVerifierConfig, RbacPolicy,
    sign_hs256_token,
};
use strata_proto::v1;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_server::grpc::auth::ServerAuth;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::metadata::MetadataValue;

const TEST_ISSUER: &str = "https://idp.stratadb.test";
const TEST_AUDIENCE: &str = "stratadb";
const TEST_KID: &str = "kid-ac-1";
const TEST_SECRET: &[u8] = b"stratadb-live-auth-test-secret-32b!";

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("unix clock")
        .as_secs()
}

fn sign_token(
    sub: &str,
    roles: &[&str],
    scp: Option<&str>,
    aud: &str,
    kid: &str,
    exp: u64,
) -> String {
    sign_hs256_token(
        kid,
        TEST_SECRET,
        &JwtClaims {
            sub: sub.to_owned(),
            iss: TEST_ISSUER.to_owned(),
            aud: AudienceClaim::Single(aud.to_owned()),
            exp,
            roles: roles.iter().map(|r| (*r).to_owned()).collect(),
            scp: scp.map(str::to_owned),
            ..JwtClaims::default()
        },
    )
    .expect("sign test jwt")
}

fn role_tok(sub: &str, role: &str, exp: u64) -> String {
    sign_token(sub, &[role], None, TEST_AUDIENCE, TEST_KID, exp)
}

fn scp_tok(sub: &str, scp: &str, exp: u64) -> String {
    sign_token(sub, &[], Some(scp), TEST_AUDIENCE, TEST_KID, exp)
}

fn build_test_auth() -> ServerAuth {
    let mut cfg = OidcVerifierConfig::new(TEST_ISSUER, TEST_AUDIENCE);
    cfg.clock_skew_secs = 0;
    cfg.add_hs256_key(TEST_KID, TEST_SECRET.to_vec());
    let verifier = JwtVerifier::new(cfg).expect("jwt verifier");

    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["ns.reader".to_owned(), "strata.read".to_owned()]),
            write: BTreeSet::from(["ns.writer".to_owned(), "strata.write".to_owned()]),
            admin: BTreeSet::from(["ns.admin".to_owned()]),
        },
    );
    ServerAuth::oidc(verifier, policy)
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

async fn post_json_auth(
    addr: SocketAddr,
    path: &str,
    body: &Value,
    bearer: Option<&str>,
) -> (u16, String, Value) {
    let bytes = serde_json::to_string(body).expect("json");
    let auth_line = bearer.map_or_default(|t| format!("Authorization: Bearer {t}\r\n"));
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n{auth_line}Content-Length: {}\r\nConnection: close\r\n\r\n{bytes}",
        bytes.len()
    );
    let (status, headers, resp_body) = http_call(addr, &req).await;
    let parsed: Value = serde_json::from_str(&resp_body).expect("parse json response");
    (status, headers, parsed)
}

async fn assert_unauthenticated_tokens_rejected(addr: SocketAddr, now: u64) {
    let get_body =
        json!({ "keyspace": { "namespace": "default", "keyspace": "default" }, "key": ["k1"] });
    let (st, _, err) = post_json_auth(addr, "/strata.v1.StrataData/Get", &get_body, None).await;
    assert_eq!(st, 401);
    assert_eq!(err["reason"], "UNAUTHENTICATED");

    for bad_tok in [
        sign_token(
            "u1",
            &["ns.reader"],
            None,
            TEST_AUDIENCE,
            TEST_KID,
            now - 10,
        ),
        sign_token("u1", &["ns.reader"], None, "wrong-aud", TEST_KID, now + 600),
        sign_token(
            "u1",
            &["ns.reader"],
            None,
            TEST_AUDIENCE,
            "kid-nope",
            now + 600,
        ),
    ] {
        let (st, _, _) =
            post_json_auth(addr, "/strata.v1.StrataData/Get", &get_body, Some(&bad_tok)).await;
        assert_eq!(st, 401);
    }

    let (st, _, _) = http_call(
        addr,
        "GET /v1/events HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert_eq!(st, 401);
}

#[tokio::test]
async fn live_http_gateway_enforces_oidc_jwt_and_namespace_rbac() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(
        "auth-gw-1".to_owned(),
        "zone-a".to_owned(),
        dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    node.context().set_auth(build_test_auth()).await;
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let addr = gw.local_addr();
    let now = now_secs();

    let (st, _, health) =
        post_json_auth(addr, "/strata.v1.StrataAdmin/Health", &json!({}), None).await;
    assert_eq!(st, 200);
    assert_eq!(health["ready"], true);

    assert_unauthenticated_tokens_rejected(addr, now).await;
    assert_rbac_roles_and_scopes(addr, now).await;

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}

async fn assert_rbac_roles_and_scopes(addr: SocketAddr, now: u64) {
    let reader_role = role_tok("r1", "ns.reader", now + 600);
    let reader_scp = scp_tok("r2", "strata.read", now + 600);
    let writer_scp = scp_tok("w1", "strata.write", now + 600);
    let admin_tok = role_tok("a1", "ns.admin", now + 600);

    let get_body =
        json!({ "keyspace": { "namespace": "default", "keyspace": "default" }, "key": ["k1"] });
    assert_eq!(
        post_json_auth(
            addr,
            "/strata.v1.StrataData/Get",
            &get_body,
            Some(&reader_role)
        )
        .await
        .0,
        200
    );
    assert_eq!(
        post_json_auth(
            addr,
            "/strata.v1.StrataData/Get",
            &get_body,
            Some(&reader_scp)
        )
        .await
        .0,
        200
    );

    let put_body = json!({
        "keyspace": { "namespace": "default", "keyspace": "default" },
        "key": ["p1"],
        "json": { "title": "Widget", "price": 10 },
        "idempotency_key": "ac-put-1"
    });
    let (st, _, err) = post_json_auth(
        addr,
        "/strata.v1.StrataData/Put",
        &put_body,
        Some(&reader_role),
    )
    .await;
    assert_eq!(st, 403);
    assert_eq!(err["reason"], "PERMISSION_DENIED");
    assert_eq!(err["metadata"]["namespace"], "default");
    assert_eq!(err["metadata"]["required_level"], "write");

    let (st, _, put_ok) = post_json_auth(
        addr,
        "/strata.v1.StrataData/Put",
        &put_body,
        Some(&writer_scp),
    )
    .await;
    assert_eq!(st, 200);
    assert!(put_ok["version"]["position"].as_u64().unwrap() >= 1);

    assert_consumer_rbac(addr, &reader_role, &writer_scp, &admin_tok).await;
}

async fn assert_consumer_rbac(
    addr: SocketAddr,
    reader_role: &str,
    writer_scp: &str,
    admin_tok: &str,
) {
    let ensure_body = json!({
        "keyspace": { "namespace": "default", "keyspace": "default" },
        "consumer_group": "cg_ac",
        "principal": "r1"
    });
    // T1-07: EnsureConsumer provisions durable lease/deadletter keyspaces and requires Write access.
    assert_eq!(
        post_json_auth(
            addr,
            "/strata.v1.StrataAdmin/EnsureConsumer",
            &ensure_body,
            Some(reader_role),
        )
        .await
        .0,
        403
    );
    assert_eq!(
        post_json_auth(
            addr,
            "/strata.v1.StrataAdmin/EnsureConsumer",
            &ensure_body,
            Some(writer_scp),
        )
        .await
        .0,
        200
    );

    let drop_body = json!({
        "keyspace": { "namespace": "default", "keyspace": "default" },
        "consumer_group": "cg_ac",
        "force": true
    });
    let (st, _, err) = post_json_auth(
        addr,
        "/strata.v1.StrataAdmin/DropConsumer",
        &drop_body,
        Some(writer_scp),
    )
    .await;
    assert_eq!(st, 403);
    assert_eq!(err["metadata"]["required_level"], "admin");

    let (st, _, dropped) = post_json_auth(
        addr,
        "/strata.v1.StrataAdmin/DropConsumer",
        &drop_body,
        Some(admin_tok),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(dropped["dropped"], true);
}

async fn assert_batch_and_paginated_scan(addr: SocketAddr) {
    let (st, _, batch_resp) = post_json_auth(
        addr,
        "/strata.v1.StrataData/Batch",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "idempotency_key": "batch-1",
            "ops": [
                { "op": "put", "key": ["g1", "a"], "json": { "n": 1 } },
                { "op": "put", "key": ["g1", "b"], "json": { "n": 2 } },
                { "op": "put", "key": ["g1", "c"], "json": { "n": 3 } }
            ]
        }),
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(batch_resp["results"].as_array().unwrap().len(), 3);

    let (st, _, page1) = post_json_auth(
        addr,
        "/strata.v1.StrataData/Scan",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": ["g1", "*"],
            "limit": 2,
            "include_metrics": true
        }),
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(page1["documents"].as_array().unwrap().len(), 2);
    let token = page1["next_page_token"].as_str().expect("next_page_token");
    assert_ne!(token, "");

    let (st, _, page2) = post_json_auth(
        addr,
        "/strata.v1.StrataData/Scan",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "pattern": ["g1", "*"],
            "limit": 2,
            "page_token": token
        }),
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(page2["documents"].as_array().unwrap().len(), 1);
    assert!(page2["next_page_token"].is_null());
}

#[tokio::test]
async fn live_http_gateway_batch_snapshot_scan_pagination_and_feed_rpcs() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("rpc-gw-1".to_owned(), "zone-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let addr = gw.local_addr();

    assert_batch_and_paginated_scan(addr).await;

    let (st, _, snap) = post_json_auth(
        addr,
        "/strata.v1.StrataData/Snapshot",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "batch_size": 10
        }),
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(snap["done"], true);
    assert_eq!(snap["documents"].as_array().unwrap().len(), 3);
    assert!(snap["snapshot_position"]["position"].as_u64().unwrap() >= 1);

    let (st, _, sub) = post_json_auth(
        addr,
        "/strata.v1.StrataFeed/Subscribe",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "consumer_group": "cg-http",
            "from_beginning": true,
            "max_items": 10,
            "wait_ms": 150
        }),
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_ne!(sub["items"].as_array().unwrap().len(), 0);

    let (st, _, cp) = post_json_auth(
        addr,
        "/strata.v1.StrataFeed/Checkpoint",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "consumer_group": "cg-http",
            "cursors": [{ "partition_id": node.context().partition_id, "epoch": 1, "position": 2 }]
        }),
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(cp["updated_count"], 1);

    let (st, _, cps) = post_json_auth(
        addr,
        "/strata.v1.StrataFeed/GetCheckpoints",
        &json!({
            "keyspace": { "namespace": "default", "keyspace": "default" },
            "consumer_group": "cg-http"
        }),
        None,
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(cps["cursors"][0]["position"], 2);

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn grpc_subscribe_terminates_with_unauthenticated_when_token_expires_mid_stream() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config(
        "sub-exp-1".to_owned(),
        "zone-a".to_owned(),
        dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    node.context().set_auth(build_test_auth()).await;

    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");
    let short_tok = sign_token(
        "sub-reader",
        &["ns.reader"],
        None,
        TEST_AUDIENCE,
        TEST_KID,
        now_secs() + 1,
    );
    let mut req = tonic::Request::new(v1::SubscribeRequest {
        keyspace: Some(v1::KeyspaceRef {
            namespace: "default".to_owned(),
            keyspace: "default".to_owned(),
        }),
        consumer_group: "cg-exp".to_owned(),
        partition_id: node.context().partition_id.clone(),
        start_from: Some(v1::subscribe_request::StartFrom::FromLatest(true)),
        max_batch_size: 16,
    });
    req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {short_tok}")).expect("header"),
    );
    let mut stream = feed.subscribe(req).await.expect("subscribe").into_inner();
    let err = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match stream.message().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("stream ended cleanly instead of Unauthenticated"),
                Err(status) => return status,
            }
        }
    })
    .await
    .expect("must terminate within 5s after token expiry");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    node.shutdown().await.expect("shutdown");
}
