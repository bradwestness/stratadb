//! Live integration tests for PR 2 server security, TLS/mTLS, ES256 JWKS rotation,
//! KMS envelope encryption, real verified `AuditActor`, and HTTP `/readyz` + `/metrics`.

mod certs;
mod hardening;
mod v1_hardening;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject;
use strata_node::ops::AuditRecord;
use strata_node::security::{AuthMode, ENVELOPE_MAGIC, NamespaceAccess};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::{
    AuthConfig, FilesystemConfig, FilesystemTag, KmsConfig, LogAdapterKind, LogDeviceConfig,
    NetworkConfig, PrimaryStoreConfig, SecurityConfig, ServerConfig, SubstrateSection, TlsConfig,
    dev_config,
};
use strata_server::grpc::auth::mtls_subject_from_der;
use strata_substrate::{Env, ObjectPath, ObjectStore};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tonic::Code;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

use certs::{
    TEST_CA_PEM, TEST_CLIENT_CERT_PEM, TEST_CLIENT_KEY_PEM, TlsPaths, generate_ec_key, sign_es256,
    start_jwks_http_server, with_bearer, write_tls_fixtures,
};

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

pub(crate) async fn start_oidc_node(jwks_uri: String) -> (TempDir, RunningNode) {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("sec-1".into(), "local".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());
    let mut grants = BTreeMap::new();
    grants.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["ns.reader".to_owned()]),
            write: BTreeSet::from(["ns.writer".to_owned()]),
            admin: BTreeSet::from(["ns.admin".to_owned()]),
        },
    );
    cfg.network.security = Some(Box::new(SecurityConfig {
        auth: AuthConfig {
            mode: AuthMode::Oidc,
            issuer: Some("https://idp.live.test".to_owned()),
            audience: Some("stratadb".to_owned()),
            jwks_uri: Some(jwks_uri),
            namespace_grants: grants,
            ..AuthConfig::default()
        },
        ..SecurityConfig::default()
    }));
    let node = RunningNode::start(cfg).await.expect("start oidc node");
    (dir, node)
}

#[tokio::test]
async fn live_oidc_es256_jwks_rotation_audit_actor_and_http_readyz_metrics() {
    let (kp1, jwk1) = generate_ec_key("ec-v1");
    let (kp2, jwk2) = generate_ec_key("ec-v2");
    let jwks_body = Arc::new(RwLock::new(serde_json::json!({"keys": [jwk1]}).to_string()));
    let jwks_uri = start_jwks_http_server(Arc::clone(&jwks_body)).await;
    let (_dir, node) = start_oidc_node(jwks_uri).await;

    let http_base = node.http_base_url().expect("http gateway mounted");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("admin");

    let unauth = data
        .get(v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["a"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect_err("unauthenticated must fail");
    assert_eq!(unauth.code(), Code::Unauthenticated);

    let tok1 = sign_es256(
        &kp1,
        "ec-v1",
        "alice@corp.io",
        "ops-cli",
        &["Strata.Cluster.Admin"],
    );
    data.put(with_bearer(
        v1::PutRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["k1"])),
            json: Bytes::from_static(br#"{"ok":1}"#),
            ..v1::PutRequest::default()
        },
        &tok1,
    ))
    .await
    .expect("put with es256");

    let http = reqwest::Client::new();
    let ready = http
        .get(format!("{http_base}/readyz"))
        .send()
        .await
        .expect("readyz");
    assert_eq!(ready.status(), reqwest::StatusCode::OK);
    let metrics_text = http
        .get(format!("{http_base}/metrics"))
        .send()
        .await
        .expect("metrics")
        .text()
        .await
        .expect("text");
    assert!(metrics_text.contains("strata_node_ready{"));
    assert!(metrics_text.contains("strata_auth_enabled{node_id=\"sec-1\"} 1"));

    let drain = admin
        .drain_node(with_bearer(
            v1::DrainNodeRequest {
                node_id: "sec-1".to_owned(),
                drain: true,
                reason: "maintenance".to_owned(),
            },
            &tok1,
        ))
        .await
        .expect("drain")
        .into_inner();
    let audit_path = ObjectPath::parse(&drain.audit_record_path).expect("audit path");
    let raw_audit = node
        .env()
        .primary_store()
        .get(&audit_path, None)
        .await
        .expect("audit");
    let record: AuditRecord = serde_json::from_slice(&raw_audit.bytes).expect("parse audit");
    assert_eq!(record.actor.sub, "alice@corp.io");
    assert_eq!(record.actor.client_id.as_deref(), Some("ops-cli"));

    let draining = http
        .get(format!("{http_base}/readyz"))
        .send()
        .await
        .expect("readyz 503");
    assert_eq!(draining.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

    *jwks_body.write().expect("write") = serde_json::json!({"keys": [jwk2]}).to_string();
    let tok2 = sign_es256(&kp2, "ec-v2", "bob@corp.io", "svc-read", &["ns.reader"]);
    let got = data
        .get(with_bearer(
            v1::GetRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["k1"])),
                ..v1::GetRequest::default()
            },
            &tok2,
        ))
        .await
        .expect("unknown-kid refresh must fetch ec-v2 and authorize")
        .into_inner();
    assert_eq!(got.document.expect("doc").json.as_ref(), br#"{"ok":1}"#);

    node.shutdown().await.expect("shutdown");
}

fn collect_files(dir: &Path, out: &mut Vec<PathBuf>) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                collect_files(&p, out);
            } else if p.is_file()
                && !p
                    .file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with('.'))
            {
                out.push(p);
            }
        }
    }
}

#[tokio::test]
async fn live_kms_envelope_encryption_encrypts_all_objects_on_disk() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("kms-1".into(), "local".into(), dir.path(), false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.security = Some(Box::new(SecurityConfig {
        kms: KmsConfig {
            enabled: true,
            key_id: Some("kek-prod-1".to_owned()),
            local_key_hex: Some("11".repeat(32)),
            ..KmsConfig::default()
        },
        ..SecurityConfig::default()
    }));

    let node = RunningNode::start(cfg).await.expect("start kms node");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("data");
    data.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(&["secret-key"])),
        json: Bytes::from_static(br#"{"secret":"ULTRA_CONFIDENTIAL_PAYLOAD"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put encrypted");

    let got = data
        .get(v1::GetRequest {
            keyspace: Some(default_ks()),
            key: Some(str_key(&["secret-key"])),
            ..v1::GetRequest::default()
        })
        .await
        .expect("get encrypted")
        .into_inner();
    assert_eq!(
        got.document.expect("doc").json.as_ref(),
        br#"{"secret":"ULTRA_CONFIDENTIAL_PAYLOAD"}"#
    );
    node.shutdown().await.expect("shutdown");

    let mut files = Vec::new();
    collect_files(&dir.path().join("store/objects"), &mut files);
    assert!(
        !files.is_empty(),
        "expected persisted store objects on disk"
    );
    for f in files {
        let bytes = std::fs::read(&f).expect("read object");
        assert!(
            bytes
                .windows(ENVELOPE_MAGIC.len())
                .any(|w| w == ENVELOPE_MAGIC),
            "object {} must contain STEN envelope magic",
            f.display()
        );
        assert!(
            !bytes
                .windows(b"ULTRA_CONFIDENTIAL_PAYLOAD".len())
                .any(|w| w == b"ULTRA_CONFIDENTIAL_PAYLOAD"),
            "plaintext leaked in {}",
            f.display()
        );
    }
}

pub(crate) fn test_client_cert_subject() -> String {
    let cert = CertificateDer::pem_slice_iter(TEST_CLIENT_CERT_PEM.as_bytes())
        .next()
        .expect("cert")
        .expect("parse cert");
    mtls_subject_from_der(cert.as_ref())
}

fn build_mtls_security(paths: &TlsPaths, client_sub: &str) -> Box<SecurityConfig> {
    let mut namespace_grants = BTreeMap::new();
    namespace_grants.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::new(),
            write: BTreeSet::from(["default.writer".to_owned()]),
            admin: BTreeSet::new(),
        },
    );
    let mut mtls_subject_roles = BTreeMap::new();
    mtls_subject_roles.insert(
        client_sub.to_owned(),
        BTreeSet::from(["default.writer".to_owned()]),
    );
    Box::new(SecurityConfig {
        tls: TlsConfig {
            cert_path: Some(paths.srv_crt.clone()),
            key_path: Some(paths.srv_key.clone()),
            client_ca_path: Some(paths.ca.clone()),
            require_client_cert: true,
            server_name: Some("localhost".to_owned()),
        },
        peer_tls: TlsConfig {
            cert_path: Some(paths.peer_crt.clone()),
            key_path: Some(paths.peer_key.clone()),
            client_ca_path: Some(paths.peer_ca.clone()),
            require_client_cert: true,
            server_name: Some("localhost".to_owned()),
        },
        auth: AuthConfig {
            mode: AuthMode::Mtls,
            namespace_grants,
            mtls_subject_roles,
            ..AuthConfig::default()
        },
        ..SecurityConfig::default()
    })
}

pub(crate) async fn start_mtls_two_node_cluster() -> (TempDir, RunningNode, RunningNode) {
    let dir = TempDir::new().expect("tempdir");
    let paths = write_tls_fixtures(dir.path());
    let (obj_dir, j1_dir, j2_dir) = (
        dir.path().join("objects"),
        dir.path().join("j1"),
        dir.path().join("j2"),
    );
    for p in [&obj_dir, &j1_dir, &j2_dir] {
        std::fs::create_dir_all(p).expect("mkdir");
    }
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("l1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("l2");
    let (a1, a2) = (l1.local_addr().expect("a1"), l2.local_addr().expect("a2"));
    let client_sub = test_client_cert_subject();

    let make_cfg = |id: &str, zone: &str, jdir: &Path, http: bool| ServerConfig {
        node: NodeConfig {
            node_id: id.to_owned(),
            zone: zone.to_owned(),
            default_profile: TierProfile::Full,
            multi_zone: false,
            allow_volatile_log: false,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: obj_dir.clone(),
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: jdir.to_path_buf(),
            }),
        },
        network: NetworkConfig {
            listen_addr: if id == "n1" {
                a1.to_string()
            } else {
                a2.to_string()
            },
            http_listen_addr: http.then(|| "127.0.0.1:0".to_owned()),
            partition_id: "p0".to_owned(),
            initial_owner: Some("n1".to_owned()),
            replicas: BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            peers: [
                ("n1".to_owned(), format!("https://{a1}")),
                ("n2".to_owned(), format!("https://{a2}")),
            ]
            .into_iter()
            .collect(),
            security: Some(build_mtls_security(&paths, &client_sub)),
            ..NetworkConfig::default()
        },
        dr: strata_server::DrConfig::default(),
    };
    let n2 = RunningNode::start_with_listener(make_cfg("n2", "az-b", &j2_dir, false), l2)
        .await
        .expect("start mtls follower");
    let n1 = RunningNode::start_with_listener(make_cfg("n1", "az-a", &j1_dir, true), l1)
        .await
        .expect("start mtls owner");
    (dir, n1, n2)
}

#[tokio::test]
async fn live_two_node_mtls_grpc_peer_replication_and_https_gateway() {
    let (_dir, n1, n2) = start_mtls_two_node_cluster().await;
    assert!(n1.endpoint_uri().starts_with("https://"));
    assert!(
        n1.http_base_url()
            .expect("https gw")
            .starts_with("https://")
    );

    let client_tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(TEST_CA_PEM))
        .identity(Identity::from_pem(
            TEST_CLIENT_CERT_PEM,
            TEST_CLIENT_KEY_PEM,
        ))
        .domain_name("localhost");
    let ch1 = Channel::from_shared(n1.endpoint_uri())
        .expect("uri")
        .tls_config(client_tls.clone())
        .expect("tls")
        .connect()
        .await
        .expect("connect mtls n1");
    let ch2 = Channel::from_shared(n2.endpoint_uri())
        .expect("uri")
        .tls_config(client_tls)
        .expect("tls")
        .connect()
        .await
        .expect("connect mtls n2");
    let mut d1 = StrataDataClient::new(ch1);
    let mut d2 = StrataDataClient::new(ch2);

    d1.put(v1::PutRequest {
        keyspace: Some(default_ks()),
        key: Some(str_key(&["mtls", "k1"])),
        json: Bytes::from_static(br#"{"encrypted_in_transit":true}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("mtls rf2 put");

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(resp) = d2
            .get(v1::GetRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["mtls", "k1"])),
                consistency: v1::ReadConsistency::Eventual as i32,
                as_of_micros: None,
            })
            .await
            && resp.into_inner().document.is_some()
        {
            break;
        }
        assert!(Instant::now() < deadline, "mTLS follower did not replicate");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Plaintext HTTP/2 RPC against mTLS listener MUST fail handshake!
    let plain_res = async {
        let mut plain = StrataDataClient::connect(format!("http://{}", n1.local_addr()))
            .await
            .map_err(|_| ())?;
        plain
            .get(v1::GetRequest {
                keyspace: Some(default_ks()),
                key: Some(str_key(&["mtls", "k1"])),
                ..v1::GetRequest::default()
            })
            .await
            .map_err(|_| ())
    }
    .await;
    assert!(plain_res.is_err(), "plaintext RPC must fail against mTLS");

    n1.shutdown().await.expect("shutdown n1");
    n2.shutdown().await.expect("shutdown n2");
}
