//! Regression integration tests for Round 1 security, TLS/mTLS, JWKS, gateway, and lifecycle fixes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use strata_node::ops::AuditRecord;
use strata_node::security::{AuthMode, DEFAULT_CLUSTER_ADMIN_ROLE};
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer::v1::peer_replication_client::PeerReplicationClient;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::{AuthConfig, SecurityConfig, TlsConfig, dev_config};
use strata_substrate::{Env, ObjectPath, ObjectStore};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tonic::Code;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

use super::certs::{
    TEST_CA_PEM, TEST_CLIENT_CERT_PEM, TEST_CLIENT_KEY_PEM, TlsPaths, generate_ec_key, sign_es256,
    start_jwks_http_server, with_bearer, write_tls_fixtures,
};
use super::{
    default_ks, start_mtls_two_node_cluster, start_oidc_node, str_key, test_client_cert_subject,
};

fn mtls_client_tls() -> ClientTlsConfig {
    ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(TEST_CA_PEM))
        .identity(Identity::from_pem(
            TEST_CLIENT_CERT_PEM,
            TEST_CLIENT_KEY_PEM,
        ))
        .domain_name("localhost")
}

#[tokio::test]
async fn mtls_enforces_rbac_ignores_spoofed_auth_header_and_drains_stalled_tls_sockets() {
    let (_dir, n1, n2) = start_mtls_two_node_cluster().await;
    let ch1 = Channel::from_shared(n1.endpoint_uri())
        .expect("uri")
        .tls_config(mtls_client_tls())
        .expect("tls")
        .connect()
        .await
        .expect("connect");
    let mut admin = StrataAdminClient::new(ch1);

    // 1. Client cert only has default.writer (not cluster admin); DrainNode must be denied even
    // when a spoofed Authorization header is supplied.
    let mut drain_req = tonic::Request::new(v1::DrainNodeRequest {
        node_id: "n1".to_owned(),
        drain: true,
        reason: "rbac test".to_owned(),
    });
    drain_req
        .metadata_mut()
        .insert("authorization", MetadataValue::from_static("spoofed@corp"));
    let denied = admin
        .drain_node(drain_req)
        .await
        .expect_err("non-admin mTLS cert must not drain node");
    assert_eq!(denied.code(), Code::PermissionDenied);

    // 2. RunningNode::start_http_gateway must inherit the node's TLS/mTLS acceptor (https://).
    let extra_gw = n1
        .start_http_gateway("127.0.0.1:0")
        .await
        .expect("start_http_gateway");
    assert!(
        extra_gw.base_url().starts_with("https://"),
        "start_http_gateway must inherit node TLS"
    );

    // 3. Stalled raw TCP socket (zero bytes sent, mid-TLS-handshake) must not block shutdown.
    let _stalled = TcpStream::connect(extra_gw.local_addr())
        .await
        .expect("stalled tcp");
    tokio::time::timeout(Duration::from_secs(3), extra_gw.shutdown())
        .await
        .expect("gateway shutdown must not hang on stalled TLS handshake");

    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");
}

#[tokio::test]
async fn mtls_cluster_admin_audit_actor_uses_verified_cert_fingerprint_never_header() {
    let dir = TempDir::new().expect("tempdir");
    let TlsPaths {
        ca,
        srv_crt,
        srv_key,
        ..
    } = write_tls_fixtures(dir.path());
    let client_sub = test_client_cert_subject();
    let mut mtls_subject_roles = BTreeMap::new();
    mtls_subject_roles.insert(
        client_sub.clone(),
        BTreeSet::from([DEFAULT_CLUSTER_ADMIN_ROLE.to_owned()]),
    );
    let mut cfg = dev_config("mtls-adm".into(), "local".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.security = Some(Box::new(SecurityConfig {
        tls: TlsConfig {
            cert_path: Some(srv_crt),
            key_path: Some(srv_key),
            client_ca_path: Some(ca),
            require_client_cert: true,
            server_name: Some("localhost".to_owned()),
        },
        auth: AuthConfig {
            mode: AuthMode::Mtls,
            mtls_subject_roles,
            ..AuthConfig::default()
        },
        ..SecurityConfig::default()
    }));
    let node = RunningNode::start(cfg).await.expect("start mtls admin");
    let ch = Channel::from_shared(node.endpoint_uri())
        .expect("uri")
        .tls_config(mtls_client_tls())
        .expect("tls")
        .connect()
        .await
        .expect("connect");
    let mut admin = StrataAdminClient::new(ch);

    let mut req = tonic::Request::new(v1::DrainNodeRequest {
        node_id: "mtls-adm".to_owned(),
        drain: true,
        reason: "spoof check".to_owned(),
    });
    req.metadata_mut().insert(
        "authorization",
        MetadataValue::from_static("spoofed-admin@evil.io"),
    );
    let resp = admin.drain_node(req).await.expect("drain").into_inner();
    let audit_path = ObjectPath::parse(&resp.audit_record_path).expect("audit path");
    let raw = node
        .env()
        .primary_store()
        .get(&audit_path, None)
        .await
        .expect("audit");
    let record: AuditRecord = serde_json::from_slice(&raw.bytes).expect("parse");
    assert_eq!(record.actor.sub, client_sub);
    assert_eq!(record.actor.sub.len(), 5 + 64);

    node.shutdown().await.expect("shutdown");
}

async fn assert_peer_rpcs_require_auth(uri: String) {
    let mut peer = PeerReplicationClient::connect(uri)
        .await
        .expect("peer connect");
    let probe_err = peer
        .probe(peer_v1::ProbeRequest {
            partition_id: "p0".to_owned(),
            epoch: 99,
            ..peer_v1::ProbeRequest::default()
        })
        .await
        .expect_err("unauthenticated peer probe must fail");
    assert_eq!(probe_err.code(), Code::Unauthenticated);
    let fetch_err = peer
        .fetch_log(peer_v1::FetchLogRequest {
            partition_id: "p0".to_owned(),
            min_epoch: 1,
            from_position: 1,
            max_entries: 10,
            mode: peer_v1::FetchMode::Committed as i32,
        })
        .await
        .expect_err("unauthenticated peer fetch_log must fail");
    assert_eq!(fetch_err.code(), Code::Unauthenticated);
}

#[tokio::test]
async fn oidc_blocks_unauthenticated_peer_rpcs_coalesces_rotation_and_keeps_metrics_nonblocking() {
    let (kp1, jwk1) = generate_ec_key("ec-v1");
    let (kp2, jwk2) = generate_ec_key("ec-v2");
    let jwks_body = Arc::new(RwLock::new(serde_json::json!({"keys": [jwk1]}).to_string()));
    let jwks_uri = start_jwks_http_server(Arc::clone(&jwks_body)).await;
    let (_dir, node) = start_oidc_node(jwks_uri).await;

    assert_peer_rpcs_require_auth(node.endpoint_uri()).await;

    // 2. Put a document with ec-v1, then verify /metrics never blocks on the data-plane mutex.
    let mut d1 = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("d1");
    let mut d2 = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("d2");
    let tok1 = sign_es256(&kp1, "ec-v1", "alice", "cli", &["ns.writer"]);
    d1.put(with_bearer(
        v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["k1"])),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..v1::PutRequest::default()
        },
        &tok1,
    ))
    .await
    .expect("put");

    let store_arc = node.context().owner_store().await.expect("owner store");
    let held_guard = store_arc.lock().await;
    let http_base = node.http_base_url().expect("http");
    let metrics_resp = tokio::time::timeout(
        Duration::from_secs(2),
        reqwest::Client::new()
            .get(format!("{http_base}/metrics"))
            .send(),
    )
    .await
    .expect("/metrics must not block while owner store mutex is held")
    .expect("metrics send");
    assert_eq!(metrics_resp.status(), reqwest::StatusCode::OK);
    let body = metrics_resp.text().await.expect("text");
    assert!(body.contains("strata_memtable_bytes{"));
    drop(held_guard);

    // 3. Concurrent unknown-kid rotation burst: both callers coalesce and succeed.
    *jwks_body.write().expect("write") = serde_json::json!({"keys": [jwk2]}).to_string();
    let tok2 = sign_es256(&kp2, "ec-v2", "bob", "svc", &["ns.reader"]);
    let (r1, r2) = tokio::join!(
        d1.get(with_bearer(
            v1::GetRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["k1"])),
                ..v1::GetRequest::default()
            },
            &tok2,
        )),
        d2.get(with_bearer(
            v1::GetRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["k1"])),
                ..v1::GetRequest::default()
            },
            &tok2,
        )),
    );
    assert!(
        r1.is_ok(),
        "first concurrent rotated-key caller must succeed"
    );
    assert!(
        r2.is_ok(),
        "second concurrent rotated-key caller must coalesce and succeed"
    );

    // 4. Empty JWKS response on unknown kid must NOT wipe active keys.
    *jwks_body.write().expect("write") = serde_json::json!({"keys": []}).to_string();
    let tok_missing = sign_es256(&kp2, "ec-v3-missing", "eve", "svc", &["ns.reader"]);
    let err = d1
        .get(with_bearer(
            v1::GetRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["k1"])),
                ..v1::GetRequest::default()
            },
            &tok_missing,
        ))
        .await
        .expect_err("unknown kid must fail");
    assert_eq!(err.code(), Code::Unauthenticated);

    d1.get(with_bearer(
        v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["k1"])),
            ..v1::GetRequest::default()
        },
        &tok2,
    ))
    .await
    .expect("active ec-v2 key must survive empty JWKS response");

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn partial_startup_failure_does_not_leak_grpc_port_or_journal_lock() {
    let dir = TempDir::new().expect("tempdir");
    // Occupy an HTTP port so HTTP gateway binding fails during startup.
    let occupied_http = TcpListener::bind("127.0.0.1:0").await.expect("bind busy");
    let busy_addr = occupied_http.local_addr().expect("busy addr").to_string();

    // Pick a free port outside the OS ephemeral range (32768..=60999) so parallel sibling tests
    // calling bind("127.0.0.1:0") cannot race and steal the port between drop and restart.
    let mut grpc_addr = None;
    for port in 19_400..19_500 {
        let candidate = format!("127.0.0.1:{port}");
        if let Ok(probe) = TcpListener::bind(&candidate).await {
            drop(probe);
            grpc_addr = Some(candidate);
            break;
        }
    }
    let grpc_addr = grpc_addr.expect("find free non-ephemeral test port");

    let mut failing_cfg = dev_config("leak-1".into(), "local".into(), dir.path(), false);
    failing_cfg.network.listen_addr.clone_from(&grpc_addr);
    failing_cfg.network.http_listen_addr = Some(busy_addr);

    assert!(
        RunningNode::start(failing_cfg).await.is_err(),
        "startup must fail when http_listen_addr is already in use"
    );

    // Immediately starting a clean node on the same gRPC port + journal dir must succeed
    // (proving neither the gRPC server task nor the journal lock leaked).
    let mut clean_cfg = dev_config("leak-1".into(), "local".into(), dir.path(), false);
    clean_cfg.network.listen_addr = grpc_addr;
    clean_cfg.network.http_listen_addr = None;
    let node = RunningNode::start(clean_cfg)
        .await
        .expect("restarting on same gRPC port and journal dir must succeed");
    node.shutdown().await.expect("shutdown");
    drop(occupied_http);
}

#[tokio::test]
async fn external_client_mtls_cert_cannot_invoke_peer_replication_with_or_without_peer_tls() {
    // 1. With separate client CA and peer CA, a client cert signed by client CA MUST be rejected
    // by PeerReplication with UNAUTHENTICATED (no cross-CA bypass).
    let (_dir, n1, n2) = start_mtls_two_node_cluster().await;
    let ch = Channel::from_shared(n1.endpoint_uri())
        .expect("uri")
        .tls_config(mtls_client_tls())
        .expect("tls")
        .connect()
        .await
        .expect("connect");
    let mut peer = PeerReplicationClient::new(ch);
    let err = peer
        .probe(peer_v1::ProbeRequest {
            partition_id: "p0".to_owned(),
            epoch: 99,
            ..peer_v1::ProbeRequest::default()
        })
        .await
        .expect_err("external client mTLS cert must not authorize PeerReplication");
    assert_eq!(err.code(), Code::Unauthenticated);
    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");

    // 2. With client mTLS enabled and peer_tls disabled, a non-admin client mTLS cert MUST NOT
    // bypass RBAC via client_ca fallback; PeerReplication must require cluster admin.
    let dir2 = TempDir::new().expect("tempdir");
    let paths = write_tls_fixtures(dir2.path());
    let mut cfg = dev_config("mtls-nopeer".into(), "local".into(), dir2.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.security = Some(Box::new(SecurityConfig {
        tls: TlsConfig {
            cert_path: Some(paths.srv_crt),
            key_path: Some(paths.srv_key),
            client_ca_path: Some(paths.ca),
            require_client_cert: true,
            server_name: Some("localhost".to_owned()),
        },
        auth: AuthConfig {
            mode: AuthMode::Mtls,
            ..AuthConfig::default()
        },
        ..SecurityConfig::default()
    }));
    let single = RunningNode::start(cfg).await.expect("start single mtls");
    let ch2 = Channel::from_shared(single.endpoint_uri())
        .expect("uri2")
        .tls_config(mtls_client_tls())
        .expect("tls2")
        .connect()
        .await
        .expect("connect2");
    let mut peer2 = PeerReplicationClient::new(ch2);
    let err2 = peer2
        .probe(peer_v1::ProbeRequest {
            partition_id: "p0".to_owned(),
            epoch: 99,
            ..peer_v1::ProbeRequest::default()
        })
        .await
        .expect_err("non-admin client mTLS cert must not bypass PeerReplication RBAC");
    assert_eq!(err2.code(), Code::PermissionDenied);
    single.shutdown().await.expect("shutdown single");
}
