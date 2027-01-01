//! End-to-end v1.0 PR B security, peer-mTLS-under-OIDC, live RBAC sync, TLS healthcheck,
//! chunked HTTP gateway, and configurable CORS regression tests.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_node::ops::{AuditAction, list_audit_records};
use strata_node::security::{AuthMode, DEFAULT_CLUSTER_ADMIN_ROLE, NamespaceAccess};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::peer::v1 as peer_v1;
use strata_proto::peer::v1::peer_replication_client::PeerReplicationClient;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::{
    AuthConfig, FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, SecurityConfig, ServerConfig, SubstrateSection, TlsConfig, dev_config,
};
use strata_server::healthcheck::{HealthcheckTlsConfig, probe_ready_with_tls};
use strata_substrate::Env;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::Code;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

use super::certs::{
    TEST_CA_PEM, TlsPaths, generate_ec_key, sign_es256, start_jwks_http_server, with_bearer,
    write_tls_fixtures,
};
use super::{default_ks, str_key};

fn oidc_with_peer_mtls_security(paths: &TlsPaths, jwks_uri: &str) -> SecurityConfig {
    let mut grants = BTreeMap::new();
    grants.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["ns.reader".to_owned()]),
            write: BTreeSet::from(["ns.writer".to_owned()]),
            admin: BTreeSet::from(["ns.admin".to_owned()]),
        },
    );
    SecurityConfig {
        tls: TlsConfig {
            cert_path: Some(paths.srv_crt.clone()),
            key_path: Some(paths.srv_key.clone()),
            client_ca_path: None,
            require_client_cert: false,
            server_name: Some("localhost".to_owned()),
        },
        peer_tls: TlsConfig {
            cert_path: Some(paths.cli_crt.clone()),
            key_path: Some(paths.cli_key.clone()),
            client_ca_path: Some(paths.ca.clone()),
            require_client_cert: true,
            server_name: Some("localhost".to_owned()),
        },
        auth: AuthConfig {
            mode: AuthMode::Oidc,
            issuer: Some("https://idp.live.test".to_owned()),
            audience: Some("stratadb".to_owned()),
            jwks_uri: Some(jwks_uri.to_owned()),
            namespace_grants: grants,
            ..AuthConfig::default()
        },
        kms: strata_server::config::KmsConfig::default(),
    }
}

async fn start_oidc_peer_mtls_two_node_cluster(
    jwks_uri: &str,
) -> (TempDir, TlsPaths, RunningNode, RunningNode) {
    let dir = TempDir::new().expect("tempdir");
    let paths = write_tls_fixtures(dir.path());
    let store_dir = dir.path().join("store");
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind1");
    let a1 = l1.local_addr().expect("addr1");
    drop(l1);
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind2");
    let a2 = l2.local_addr().expect("addr2");
    drop(l2);

    let mut peers = BTreeMap::new();
    peers.insert("n1".to_owned(), format!("https://localhost:{}", a1.port()));
    peers.insert("n2".to_owned(), format!("https://localhost:{}", a2.port()));
    let replicas = BTreeSet::from(["n1".to_owned(), "n2".to_owned()]);

    let mk_cfg = |id: &str, zone: &str, addr: std::net::SocketAddr| ServerConfig {
        node: NodeConfig {
            node_id: id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::Full,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: store_dir.clone(),
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: dir.path().join(format!("journal-{id}")),
            }),
        },
        network: NetworkConfig {
            listen_addr: addr.to_string(),
            http_listen_addr: Some("127.0.0.1:0".to_owned()),
            advertise_addr: Some(format!("https://localhost:{}", addr.port())),
            peers: peers.clone(),
            replicas: replicas.clone(),
            initial_owner: Some("n1".to_owned()),
            security: Some(Box::new(oidc_with_peer_mtls_security(&paths, jwks_uri))),
            ..NetworkConfig::default()
        },
        dr: strata_server::config::DrConfig::default(),
    };

    let n2 = RunningNode::start(mk_cfg("n2", "az-b", a2))
        .await
        .expect("start n2");
    let n1 = RunningNode::start(mk_cfg("n1", "az-a", a1))
        .await
        .expect("start n1");
    (dir, paths, n1, n2)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn oidc_plus_peer_mtls_cluster_allows_non_mtls_oidc_clients_and_syncs_rbac_live() {
    let (kp, jwk) = generate_ec_key("ec-v1");
    let jwks_body = Arc::new(RwLock::new(serde_json::json!({"keys": [jwk]}).to_string()));
    let jwks_uri = start_jwks_http_server(jwks_body).await;
    let (_dir, paths, n1, n2) = start_oidc_peer_mtls_two_node_cluster(&jwks_uri).await;

    // 1. External OIDC client connects over TLS WITHOUT any client cert.
    let tls_no_client_cert = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(TEST_CA_PEM))
        .domain_name("localhost");
    let ch1 = Channel::from_shared(format!("https://localhost:{}", n1.local_addr().port()))
        .expect("uri1")
        .tls_config(tls_no_client_cert.clone())
        .expect("tls1")
        .connect()
        .await
        .expect("connect n1 without client cert");
    let ch2 = Channel::from_shared(format!("https://localhost:{}", n2.local_addr().port()))
        .expect("uri2")
        .tls_config(tls_no_client_cert)
        .expect("tls2")
        .connect()
        .await
        .expect("connect n2 without client cert");

    let writer_tok = sign_es256(&kp, "ec-v1", "writer-1", "cli", &["ns.writer", "ns.reader"]);
    let admin_tok = sign_es256(
        &kp,
        "ec-v1",
        "admin-1",
        "cli",
        &["ns.admin", "ns.writer", "ns.reader"],
    );
    let cluster_tok = sign_es256(
        &kp,
        "ec-v1",
        "ops-1",
        "cli",
        &[DEFAULT_CLUSTER_ADMIN_ROLE, "ns.admin"],
    );
    let reader2_tok = sign_es256(&kp, "ec-v1", "reader-2", "cli", &["ns.reader2"]);

    // RF=2 replicated write succeeds over peer mTLS while client has no client cert.
    let mut data1 = StrataDataClient::new(ch1.clone());
    data1
        .put(with_bearer(
            v1::PutRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["oidc-peer-mtls"])),
                json: Bytes::from_static(br#"{"ok":true}"#),
                idempotency_key: "idem-oidc-peer-1".to_owned(),
                ..v1::PutRequest::default()
            },
            &writer_tok,
        ))
        .await
        .expect("RF=2 replicated Put succeeds under OIDC + peer mTLS");

    // 2. PeerReplication RPC without peer client cert must be rejected with UNAUTHENTICATED.
    let mut peer_cli = PeerReplicationClient::new(ch2.clone());
    let peer_err = peer_cli
        .probe(peer_v1::ProbeRequest {
            partition_id: "p0".to_owned(),
            epoch: 99,
            ..peer_v1::ProbeRequest::default()
        })
        .await
        .expect_err("PeerReplication without peer client cert must fail");
    assert_eq!(peer_err.code(), Code::Unauthenticated);

    // 3. GetUpgradeGate & GetDrStatus require cluster admin (not namespace reader).
    let mut admin1 = StrataAdminClient::new(ch1.clone());
    let err_gate = admin1
        .get_upgrade_gate(with_bearer(v1::GetUpgradeGateRequest {}, &writer_tok))
        .await
        .expect_err("non-cluster-admin must be denied GetUpgradeGate");
    assert_eq!(err_gate.code(), Code::PermissionDenied);
    let err_dr = admin1
        .get_dr_status(with_bearer(v1::GetDrStatusRequest {}, &writer_tok))
        .await
        .expect_err("non-cluster-admin must be denied GetDrStatus");
    assert_eq!(err_dr.code(), Code::PermissionDenied);
    admin1
        .get_upgrade_gate(with_bearer(v1::GetUpgradeGateRequest {}, &cluster_tok))
        .await
        .expect("cluster admin reads upgrade gate");
    admin1
        .get_dr_status(with_bearer(v1::GetDrStatusRequest {}, &cluster_tok))
        .await
        .expect("cluster admin reads DR status");

    // 4. HTTPS /readyz healthcheck succeeds with --ca-cert.
    let https_readyz = format!(
        "https://localhost:{}/readyz",
        n1.http_addr().expect("http addr").port()
    );
    let hc_tls = HealthcheckTlsConfig {
        ca_cert_path: Some(paths.ca.clone()),
        client_cert_path: None,
        client_key_path: None,
    };
    probe_ready_with_tls(&https_readyz, Duration::from_secs(3), &hc_tls)
        .await
        .expect("HTTPS healthcheck succeeds with custom CA");

    // 5. Dynamic ApplySchema.access grant & revocation propagate to peer node n2 & emit audit.
    let mut admin2 = StrataAdminClient::new(ch2);
    let denied_before = admin2
        .list_keyspaces(with_bearer(
            v1::ListKeyspacesRequest {
                namespace: "default".to_owned(),
            },
            &reader2_tok,
        ))
        .await
        .expect_err("reader2 denied before grant");
    assert_eq!(denied_before.code(), Code::PermissionDenied);

    admin1
        .apply_schema(with_bearer(
            v1::ApplySchemaRequest {
                namespace: "default".to_owned(),
                keyspaces: Vec::new(),
                dry_run: false,
                expected_schema_versions: std::collections::HashMap::new(),
                drop_keyspaces: Vec::new(),
                drop_grace_seconds: None,
                access: Some(v1::NamespaceAccessSpec {
                    read: vec!["ns.reader".to_owned(), "ns.reader2".to_owned()],
                    write: vec!["ns.writer".to_owned()],
                    admin: vec!["ns.admin".to_owned()],
                }),
            },
            &admin_tok,
        ))
        .await
        .expect("grant ns.reader2 on n1");

    // Verify AuditAction::ApplySchema recorded in primary store.
    let audits = list_audit_records(n1.env().primary_store(), 1, None, 32)
        .await
        .expect("list audits");
    assert!(
        audits
            .iter()
            .any(|a| a.action == AuditAction::ApplySchema && a.target == "default.access"),
        "expected ApplySchema audit record for default.access"
    );

    // Poll n2 until periodic RBAC sync picks up the grant.
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        if admin2
            .list_keyspaces(with_bearer(
                v1::ListKeyspacesRequest {
                    namespace: "default".to_owned(),
                },
                &reader2_tok,
            ))
            .await
            .is_ok()
        {
            break;
        }
        assert!(Instant::now() < deadline, "n2 did not sync RBAC grant");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Revoke ns.reader2 on n1 and verify n2 enforces revocation after sync.
    admin1
        .apply_schema(with_bearer(
            v1::ApplySchemaRequest {
                namespace: "default".to_owned(),
                keyspaces: Vec::new(),
                dry_run: false,
                expected_schema_versions: std::collections::HashMap::new(),
                drop_keyspaces: Vec::new(),
                drop_grace_seconds: None,
                access: Some(v1::NamespaceAccessSpec {
                    read: vec!["ns.reader".to_owned()],
                    write: vec!["ns.writer".to_owned()],
                    admin: vec!["ns.admin".to_owned()],
                }),
            },
            &admin_tok,
        ))
        .await
        .expect("revoke ns.reader2 on n1");

    let revoke_deadline = Instant::now() + Duration::from_secs(6);
    loop {
        if let Err(st) = admin2
            .list_keyspaces(with_bearer(
                v1::ListKeyspacesRequest {
                    namespace: "default".to_owned(),
                },
                &reader2_tok,
            ))
            .await
            && st.code() == Code::PermissionDenied
        {
            break;
        }
        assert!(
            Instant::now() < revoke_deadline,
            "n2 did not sync RBAC revocation"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");
}

#[tokio::test]
async fn http_gateway_supports_chunked_body_and_configurable_cors_allowlist() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cors-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    cfg.network.cors_allowed_origins = vec!["https://console.example".to_owned()];

    let node = RunningNode::start(cfg).await.expect("start node");
    let addr = node.http_addr().expect("http addr");

    // 1. Chunked POST with allowed Origin succeeds and echoes Origin + Vary: Origin.
    let raw_req = concat!(
        "POST /strata.v1.StrataAdmin/Health HTTP/1.1\r\n",
        "Host: localhost\r\n",
        "Origin: https://console.example\r\n",
        "Content-Type: application/json\r\n",
        "Transfer-Encoding: chunked\r\n",
        "\r\n",
        "2\r\n",
        "{}\r\n",
        "0\r\n",
        "\r\n"
    );
    let resp1 = send_raw_http(addr, raw_req).await;
    assert!(resp1.starts_with("HTTP/1.1 200 OK"), "resp1: {resp1}");
    assert!(
        resp1.contains("Access-Control-Allow-Origin: https://console.example\r\n"),
        "resp1: {resp1}"
    );
    assert!(resp1.contains("Vary: Origin\r\n"), "resp1: {resp1}");
    assert!(resp1.contains("\"node_id\":\"cors-1\""), "resp1: {resp1}");

    // 2. Disallowed Origin receives no Access-Control-Allow-Origin header.
    let bad_origin_req = concat!(
        "GET /healthz HTTP/1.1\r\n",
        "Host: localhost\r\n",
        "Origin: https://untrusted.example\r\n",
        "\r\n"
    );
    let resp2 = send_raw_http(addr, bad_origin_req).await;
    assert!(resp2.starts_with("HTTP/1.1 200 OK"), "resp2: {resp2}");
    assert!(
        !resp2.contains("Access-Control-Allow-Origin:"),
        "disallowed origin must not receive ACAO: {resp2}"
    );

    // 3. Unsupported Transfer-Encoding returns 501 Not Implemented.
    let bad_te = concat!(
        "POST /strata.v1.StrataAdmin/Health HTTP/1.1\r\n",
        "Host: localhost\r\n",
        "Transfer-Encoding: gzip\r\n",
        "\r\n"
    );
    let resp3 = send_raw_http(addr, bad_te).await;
    assert!(
        resp3.starts_with("HTTP/1.1 501 Not Implemented"),
        "resp3: {resp3}"
    );

    node.shutdown().await.expect("shutdown");
}

async fn send_raw_http(addr: std::net::SocketAddr, raw: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(raw.as_bytes()).await.expect("write");
    stream.flush().await.expect("flush");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    String::from_utf8_lossy(&buf).into_owned()
}
