//! Live integration tests for PR 4.2 `SetUpgradeGate`/`GetUpgradeGate` automation pause
//! and declarative `ApplySchema.access` RBAC updates (anti-self-lockout `AC-05`, live
//! reload, and object-store persistence across restart).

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
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_server::grpc::auth::ServerAuth;
use strata_substrate::Env;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::Code;
use tonic::metadata::MetadataValue;

const TEST_ISSUER: &str = "https://idp.stratadb.test";
const TEST_AUDIENCE: &str = "stratadb";
const TEST_KID: &str = "kid-pr4-2";
const TEST_SECRET: &[u8] = b"stratadb-pr42-auth-secret-key-32b";

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("unix clock")
        .as_secs()
}

fn role_tok(sub: &str, roles: &[&str], exp: u64) -> String {
    sign_hs256_token(
        TEST_KID,
        TEST_SECRET,
        &JwtClaims {
            sub: sub.to_owned(),
            iss: TEST_ISSUER.to_owned(),
            aud: AudienceClaim::Single(TEST_AUDIENCE.to_owned()),
            exp,
            roles: roles.iter().map(|r| (*r).to_owned()).collect(),
            ..JwtClaims::default()
        },
    )
    .expect("sign test jwt")
}

fn build_auth() -> ServerAuth {
    let mut cfg = OidcVerifierConfig::new(TEST_ISSUER, TEST_AUDIENCE);
    cfg.clock_skew_secs = 0;
    cfg.add_hs256_key(TEST_KID, TEST_SECRET.to_vec());
    let verifier = JwtVerifier::new(cfg).expect("jwt verifier");
    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        cluster_admin_role: "strata.cluster.admin".to_owned(),
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["ns.reader".to_owned()]),
            write: BTreeSet::from(["ns.writer".to_owned()]),
            admin: BTreeSet::from(["ns.admin".to_owned()]),
        },
    );
    ServerAuth::oidc(verifier, policy)
}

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

fn ks_ref(ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: ks.to_owned(),
    }
}

fn auth_req<T>(msg: T, token: &str) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    let hdr = MetadataValue::try_from(format!("Bearer {token}")).expect("auth header");
    req.metadata_mut().insert("authorization", hdr);
    req
}

async fn post_json(
    addr: SocketAddr,
    path: &str,
    body: &Value,
    bearer: Option<&str>,
) -> (u16, Value) {
    let bytes = serde_json::to_string(body).expect("json");
    let auth_line = bearer.map_or_default(|t| format!("Authorization: Bearer {t}\r\n"));
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n{auth_line}Content-Length: {}\r\nConnection: close\r\n\r\n{bytes}",
        bytes.len()
    );
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    stream.write_all(req.as_bytes()).await.expect("write");
    stream.flush().await.expect("flush");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    let text = String::from_utf8(buf).expect("utf8");
    let (head, body_text) = text.split_once("\r\n\r\n").expect("http framing");
    let status: u16 = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    let parsed = serde_json::from_str(body_text).unwrap_or_else(|_| json!({ "raw": body_text }));
    (status, parsed)
}

#[tokio::test]
async fn upgrade_gate_and_rbac_access_persist_and_reject_self_lockout() {
    let dir = TempDir::new().expect("tempdir");
    let exp = now_secs() + 600;
    let admin_tok = role_tok("alice", &["ns.admin", "strata.cluster.admin"], exp);
    let ns_admin_tok = role_tok("bob", &["ns.admin"], exp);
    let new_reader_tok = role_tok("carol", &["team.readonly"], exp);

    let mut cfg = dev_config("n1".into(), "z1".into(), dir.path(), false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start auth node");
    node.context().set_auth(build_auth()).await;
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let http_addr = gw.local_addr();
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");

    // 1. UpgradeGate set/get via gRPC and HTTP Gateway + automation pause check.
    let gate_resp = admin
        .set_upgrade_gate(auth_req(
            v1::SetUpgradeGateRequest {
                paused: true,
                target_version: "0.5.0".to_owned(),
                reason: "rolling upgrade window".to_owned(),
            },
            &admin_tok,
        ))
        .await
        .expect("set upgrade gate")
        .into_inner();
    assert!(gate_resp.paused);
    assert_eq!(gate_resp.target_version, "0.5.0");
    assert_ne!(gate_resp.audit_record_path, "");
    assert!(
        strata_node::ops::is_automation_paused(node.context().env.primary_store(), 1)
            .await
            .expect("check paused")
    );

    let (st, gw_gate) = post_json(
        http_addr,
        "/strata.v1.StrataAdmin/GetUpgradeGate",
        &json!({}),
        Some(&admin_tok),
    )
    .await;
    assert_eq!(st, 200, "gateway get_upgrade_gate: {gw_gate}");
    assert_eq!(gw_gate["configured"], json!(true));
    assert_eq!(gw_gate["paused"], json!(true));
    assert_eq!(gw_gate["target_version"], json!("0.5.0"));

    verify_rbac_access_and_restart(
        http_addr,
        &mut admin,
        &mut data,
        &admin_tok,
        &ns_admin_tok,
        &new_reader_tok,
    )
    .await;
    gw.shutdown().await;
    node.shutdown().await.expect("shutdown 1");
    verify_persisted_access_after_restart(dir.path(), &new_reader_tok).await;
}

async fn verify_rbac_access_and_restart(
    http_addr: SocketAddr,
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    data: &mut StrataDataClient<tonic::transport::Channel>,
    admin_tok: &str,
    ns_admin_tok: &str,
    new_reader_tok: &str,
) {
    // 2. ApplySchema.access self-lockout rejected (`AC-05`) for a namespace-only admin.
    let lockout = admin
        .apply_schema(auth_req(
            v1::ApplySchemaRequest {
                namespace: "default".to_owned(),
                access: Some(v1::NamespaceAccessSpec {
                    read: vec!["ns.reader".to_owned()],
                    write: vec!["ns.writer".to_owned()],
                    admin: vec!["someone.else".to_owned()],
                }),
                ..Default::default()
            },
            ns_admin_tok,
        ))
        .await
        .expect_err("self-lockout must be rejected");
    assert_eq!(lockout.code(), Code::FailedPrecondition);

    // 2b. HTTP ApplySchema with non-object "access" must return 400 (never wipe grants).
    let (bad_acc, _) = post_json(
        http_addr,
        "/strata.v1.StrataAdmin/ApplySchema",
        &json!({ "namespace": "default", "access": "admin" }),
        Some(admin_tok),
    )
    .await;
    assert_eq!(bad_acc, 400, "non-object access must return 400");

    // 3. Valid ApplySchema.access adds team.readonly and persists across restart.
    let pre = data
        .get(auth_req(
            v1::GetRequest {
                keyspace: Some(ks_ref("default")),
                key: Some(tuple_key(&["k1"])),
                ..Default::default()
            },
            new_reader_tok,
        ))
        .await
        .expect_err("carol denied before grant");
    assert_eq!(pre.code(), Code::PermissionDenied);

    let applied = admin
        .apply_schema(auth_req(
            v1::ApplySchemaRequest {
                namespace: "default".to_owned(),
                access: Some(v1::NamespaceAccessSpec {
                    read: vec!["ns.reader".to_owned(), "team.readonly".to_owned()],
                    write: vec!["ns.writer".to_owned()],
                    admin: vec!["ns.admin".to_owned()],
                }),
                ..Default::default()
            },
            admin_tok,
        ))
        .await
        .expect("apply access grant")
        .into_inner();
    assert!(applied.applied);
    assert!(
        applied
            .changes
            .iter()
            .any(|c| c.target == "default.access" && c.action == "ALTER")
    );

    let ok = data
        .get(auth_req(
            v1::GetRequest {
                keyspace: Some(ks_ref("default")),
                key: Some(tuple_key(&["k1"])),
                ..Default::default()
            },
            new_reader_tok,
        ))
        .await
        .expect("carol allowed after grant");
    assert!(ok.into_inner().document.is_none());
}

async fn verify_persisted_access_after_restart(dir: &std::path::Path, new_reader_tok: &str) {
    // Restart node with original static auth config; persisted `_access.json` must reload!
    let mut cfg2 = dev_config("n1".into(), "z1".into(), dir, false);
    "127.0.0.1:0".clone_into(&mut cfg2.network.listen_addr);
    let node2 = RunningNode::start(cfg2).await.expect("restart auth node");
    node2.context().set_auth(build_auth()).await;
    let mut data2 = StrataDataClient::connect(node2.endpoint_uri())
        .await
        .expect("data2");
    data2
        .get(auth_req(
            v1::GetRequest {
                keyspace: Some(ks_ref("default")),
                key: Some(tuple_key(&["k1"])),
                ..Default::default()
            },
            new_reader_tok,
        ))
        .await
        .expect("persisted access grant must survive restart");
    node2.shutdown().await.expect("shutdown 2");
}
