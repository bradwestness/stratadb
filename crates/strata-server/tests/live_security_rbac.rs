//! Integration tests for OIDC/JWT + namespace RBAC gRPC error status framing,
//! anti-self-lockout, KMS envelope encryption, and mTLS/OIDC `ServerConfig` validation.

use std::collections::BTreeSet;

use strata_node::security::jwt::AudienceClaim;
use strata_node::security::{
    AccessLevel, AuthMode, EnvelopeCipher, JwtClaims, JwtVerifier, LocalStaticKms, NamespaceAccess,
    OidcVerifierConfig, RbacPolicy, sign_hs256_token,
};
use strata_proto::decode_error_detail;
use strata_server::grpc::{map_security_error, permission_denied_status, unauthenticated_status};
use tonic::Code;

#[test]
fn grpc_security_statuses_carry_canonical_error_info_metadata() {
    let unauth = unauthenticated_status("missing bearer token");
    assert_eq!(unauth.code(), Code::Unauthenticated);
    let detail = decode_error_detail(unauth.details()).expect("decode unauth detail");
    let info = detail.info.expect("error info");
    assert_eq!(info.reason, "UNAUTHENTICATED");
    assert_eq!(info.domain, "stratadb.io");

    let denied = permission_denied_status("payments", AccessLevel::Write);
    assert_eq!(denied.code(), Code::PermissionDenied);
    let detail = decode_error_detail(denied.details()).expect("decode denied detail");
    let info = detail.info.expect("error info");
    assert_eq!(info.reason, "PERMISSION_DENIED");
    assert_eq!(
        info.metadata.get("namespace").map(String::as_str),
        Some("payments")
    );
    assert_eq!(
        info.metadata.get("required_level").map(String::as_str),
        Some("write")
    );
}

#[test]
fn oidc_jwt_end_to_end_rbac_and_kms_envelope_integration() {
    let mut cfg = OidcVerifierConfig::new("https://login.example.com", "stratadb");
    cfg.add_hs256_key("kid-2026", b"test-oidc-hmac-secret-key-bytes!".to_vec());
    let mut verifier = JwtVerifier::new(cfg).expect("verifier");

    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "orders".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["Orders.Reader".to_owned()]),
            write: BTreeSet::from(["Orders.Writer".to_owned()]),
            admin: BTreeSet::from(["Orders.Admin".to_owned()]),
        },
    );

    let token = sign_hs256_token(
        "kid-2026",
        b"test-oidc-hmac-secret-key-bytes!",
        &JwtClaims {
            sub: "svc-checkout".to_owned(),
            iss: "https://login.example.com".to_owned(),
            aud: AudienceClaim::Single("stratadb".to_owned()),
            exp: 10_000,
            roles: vec!["Orders.Reader".to_owned()],
            ..JwtClaims::default()
        },
    )
    .expect("sign");

    let caller = verifier
        .verify_bearer(&format!("Bearer {token}"), 9_500)
        .expect("verify");
    assert!(
        policy
            .authorize(Some(&caller), "orders", AccessLevel::Read)
            .is_ok()
    );

    let err = policy
        .authorize(Some(&caller), "orders", AccessLevel::Write)
        .unwrap_err();
    let status = map_security_error(&err);
    assert_eq!(status.code(), Code::PermissionDenied);
    let detail = decode_error_detail(status.details()).expect("decode");
    assert_eq!(
        detail
            .info
            .expect("info")
            .metadata
            .get("required_level")
            .map(String::as_str),
        Some("write")
    );

    // Envelope encryption round-trip across KEK rotation.
    let mut kms = LocalStaticKms::new();
    kms.insert_key("aws-kms-arn-v1", [0x5A; 32]);
    let cipher = EnvelopeCipher::new(kms);
    let aad = b"gen-1/partitions/p0/segments/e0001.seg";
    let sealed = cipher
        .encrypt(
            "aws-kms-arn-v1",
            &[0x99; 32],
            &[0x07; 12],
            aad,
            b"stle-segment",
        )
        .expect("encrypt");
    let (kid, decrypted) = cipher.decrypt(aad, &sealed).expect("decrypt");
    assert_eq!(kid, "aws-kms-arn-v1");
    assert_eq!(decrypted.as_ref(), b"stle-segment");
}

const SSE_TEST_SECRET: &[u8] = b"sse-rbac-test-secret-32-bytes!!!";
const SSE_TEST_KID: &str = "kid-sse";

fn sign_sse_role_token(sub: &str, role: &str) -> String {
    use std::time::{SystemTime, UNIX_EPOCH};

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    sign_hs256_token(
        SSE_TEST_KID,
        SSE_TEST_SECRET,
        &JwtClaims {
            sub: sub.to_owned(),
            iss: "https://idp.test".to_owned(),
            aud: AudienceClaim::Single("stratadb".to_owned()),
            exp: now + 600,
            roles: vec![role.to_owned()],
            ..JwtClaims::default()
        },
    )
    .expect("sign token")
}

fn build_sse_rbac_auth() -> strata_server::grpc::auth::ServerAuth {
    let mut cfg = OidcVerifierConfig::new("https://idp.test", "stratadb");
    cfg.clock_skew_secs = 0;
    cfg.add_hs256_key(SSE_TEST_KID, SSE_TEST_SECRET.to_vec());
    let verifier = JwtVerifier::new(cfg).expect("verifier");

    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["default.reader".to_owned()]),
            write: BTreeSet::new(),
            admin: BTreeSet::new(),
        },
    );
    policy.namespaces.insert(
        "retail".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["retail.reader".to_owned()]),
            write: BTreeSet::from(["retail.writer".to_owned()]),
            admin: BTreeSet::from(["retail.admin".to_owned()]),
        },
    );
    strata_server::grpc::auth::ServerAuth::oidc(verifier, policy)
}

async fn http_exchange(addr: std::net::SocketAddr, raw: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(raw.as_bytes()).await.expect("write");
    s.flush().await.expect("flush");
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.expect("read");
    let text = String::from_utf8(buf).expect("utf8");
    let (head, body) = text.split_once("\r\n\r\n").expect("http framing");
    let st: u16 = head
        .lines()
        .next()
        .unwrap_or("")
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    (st, body.to_owned())
}

async fn post_bearer_json(
    addr: std::net::SocketAddr,
    path: &str,
    bearer: &str,
    body: &serde_json::Value,
) -> (u16, String) {
    let encoded = serde_json::to_string(body).expect("json");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAuthorization: Bearer {bearer}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{encoded}",
        encoded.len()
    );
    http_exchange(addr, &req).await
}

#[tokio::test]
async fn sse_events_authorizes_against_query_namespace_and_keyspace() {
    use serde_json::json;
    use strata_server::RunningNode;
    use strata_server::config::dev_config;
    use tempfile::TempDir;

    let dir = TempDir::new().expect("tempdir");
    let mut node_cfg = dev_config("sse-rbac".to_owned(), "zone-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut node_cfg.network.listen_addr);
    let node = RunningNode::start(node_cfg).await.expect("start node");
    node.context().set_auth(build_sse_rbac_auth()).await;
    let gw = node.start_http_gateway("127.0.0.1:0").await.expect("gw");
    let addr = gw.local_addr();

    let retail_admin = sign_sse_role_token("admin-r", "retail.admin");
    let retail_writer = sign_sse_role_token("writer-r", "retail.writer");
    let retail_reader = sign_sse_role_token("reader-r", "retail.reader");
    let default_reader = sign_sse_role_token("reader-d", "default.reader");

    let (st, _) = post_bearer_json(
        addr,
        "/strata.v1.StrataAdmin/CreateKeyspace",
        &retail_admin,
        &json!({
            "spec": {
                "keyspace": { "namespace": "retail", "keyspace": "orders" },
                "key_levels": [{ "name": "order_id", "level_type": "STRING" }],
                "group_depth": 1
            },
            "if_not_exists": true
        }),
    )
    .await;
    assert_eq!(st, 200);

    let (st, _) = post_bearer_json(
        addr,
        "/strata.v1.StrataData/Put",
        &retail_writer,
        &json!({
            "keyspace": { "namespace": "retail", "keyspace": "orders" },
            "key": ["ord-1"],
            "json": { "total": 42 }
        }),
    )
    .await;
    assert_eq!(st, 200);

    // Retail-only reader (no access to "default") MUST succeed on GET /v1/events?namespace=retail&keyspace=orders.
    let (st, sse_body) = http_exchange(
        addr,
        &format!(
            "GET /v1/events?namespace=retail&keyspace=orders&from_beginning=true&max_events=1 HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nAuthorization: Bearer {retail_reader}\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(
        st, 200,
        "retail reader must be authorized for retail/orders SSE: {sse_body}"
    );
    assert!(sse_body.contains("event: change"));
    assert!(sse_body.contains("ord-1"));

    // Retail-only reader MUST still be denied on bootstrap default /v1/events.
    let (st, _) = http_exchange(
        addr,
        &format!(
            "GET /v1/events HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {retail_reader}\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(st, 403);

    // Default-only reader MUST be denied on retail/orders SSE.
    let (st, _) = http_exchange(
        addr,
        &format!(
            "GET /v1/events?namespace=retail&keyspace=orders&from_beginning=true&max_events=1 HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nAuthorization: Bearer {default_reader}\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(st, 403);

    gw.shutdown().await;
    node.shutdown().await.expect("shutdown");
}
