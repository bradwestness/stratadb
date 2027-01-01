//! Unit tests for `ServerConfig`, `STRATA_STORE_URL`, and TLS/mTLS/OIDC security config.

use std::path::PathBuf;

use strata_cloud::CloudStoreConfig;
use strata_node::TierProfile;
use strata_node::security::AuthMode;
use strata_substrate::Redundancy;
use tempfile::TempDir;

use super::*;

#[test]
fn parses_file_and_memory_store_urls() {
    let dir = TempDir::new().expect("tempdir");
    let file_url = format!("file://{}", dir.path().display());
    match parse_store_url(&file_url).expect("parse file URL") {
        PrimaryStoreConfig::Filesystem(cfg) => assert_eq!(cfg.path, dir.path()),
        other => panic!("expected Filesystem, got {other:?}"),
    }

    match parse_store_url("memory://local?redundancy=multi-zone").expect("parse memory URL") {
        PrimaryStoreConfig::Memory(cfg) => assert_eq!(cfg.redundancy, Redundancy::MultiZone),
        other => panic!("expected Memory, got {other:?}"),
    }
}

#[test]
fn delegates_cloud_store_urls_to_strata_cloud() {
    match parse_store_url("s3://my-bucket?region=us-west-2").expect("parse s3 URL") {
        PrimaryStoreConfig::Cloud(CloudStoreConfig::S3 { bucket, region, .. }) => {
            assert_eq!(bucket, "my-bucket");
            assert_eq!(region, "us-west-2");
        }
        other => panic!("expected Cloud S3, got {other:?}"),
    }
}

#[test]
fn parses_toml_with_substrate_log_network_and_security_sections() {
    let raw = r#"
[node]
node_id = "node-1"
zone = "zone-a"
default_profile = "full"

[substrate.primary]
adapter = "filesystem"
path = "/tmp/strata-store"

[substrate.log]
adapter = "local-file"
path = "/tmp/strata-journal"

[network]
listen_addr = "127.0.0.1:7101"
partition_id = "p0"
namespace = "prod"
keyspace = "orders"
replicas = ["node-1", "node-2"]
staged_a5_journal_reclaim = "enabled"

[network.peers]
node-2 = "127.0.0.1:7102"

[network.security.tls]
cert_path = "/etc/strata/server.crt"
key_path = "/etc/strata/server.key"
client_ca_path = "/etc/strata/ca.crt"
require_client_cert = true

[network.security.peer_tls]
cert_path = "/etc/strata/peer.crt"
key_path = "/etc/strata/peer.key"
client_ca_path = "/etc/strata/peer-ca.crt"
require_client_cert = true

[network.security.auth]
mode = "oidc"
issuer = "https://idp.example.com"
audience = "stratadb-api"
"#;
    let cfg: ServerConfig = toml::from_str(raw).expect("parse toml");
    assert_eq!(cfg.node.default_profile, TierProfile::Full);
    let log = cfg.substrate.log.expect("log section present");
    assert_eq!(log.adapter, LogAdapterKind::LocalFile);
    assert_eq!(log.path, PathBuf::from("/tmp/strata-journal"));
    assert_eq!(cfg.network.listen_addr, "127.0.0.1:7101");
    assert_eq!(cfg.network.namespace, "prod");
    assert_eq!(cfg.network.keyspace, "orders");
    assert_eq!(
        cfg.network.staged_a5_journal_reclaim,
        JournalReclaim::Enabled
    );
    assert_eq!(
        cfg.network.peers.get("node-2").map(String::as_str),
        Some("127.0.0.1:7102")
    );
    let security = cfg.network.security.expect("security section parsed");
    assert_eq!(security.auth.mode, AuthMode::Oidc);
    assert!(security.validate().is_ok());
}

#[test]
fn security_config_rejects_incomplete_tls_mtls_and_oidc_configs() {
    let mut incomplete_tls = SecurityConfig::default();
    incomplete_tls.tls.cert_path = Some(PathBuf::from("/tmp/cert.pem"));
    assert!(incomplete_tls.validate().is_err());

    let mut missing_client_ca = SecurityConfig::default();
    missing_client_ca.auth.mode = AuthMode::Mtls;
    assert!(missing_client_ca.validate().is_err());

    let mut missing_oidc_claims = SecurityConfig::default();
    missing_oidc_claims.auth.mode = AuthMode::Oidc;
    assert!(missing_oidc_claims.validate().is_err());

    // peer_tls enabled without server tls must be rejected.
    let mut peer_without_server_tls = SecurityConfig::default();
    peer_without_server_tls.peer_tls.cert_path = Some(PathBuf::from("/tmp/peer.crt"));
    peer_without_server_tls.peer_tls.key_path = Some(PathBuf::from("/tmp/peer.key"));
    assert!(peer_without_server_tls.validate().is_err());

    // peer_tls requiring client certs while shared tls listener uses optional client auth
    // (e.g. OIDC + peer mTLS on one port) must be accepted.
    let mut peer_mtls_with_server_tls = SecurityConfig::default();
    peer_mtls_with_server_tls.tls.cert_path = Some(PathBuf::from("/tmp/server.crt"));
    peer_mtls_with_server_tls.tls.key_path = Some(PathBuf::from("/tmp/server.key"));
    peer_mtls_with_server_tls.peer_tls.cert_path = Some(PathBuf::from("/tmp/peer.crt"));
    peer_mtls_with_server_tls.peer_tls.key_path = Some(PathBuf::from("/tmp/peer.key"));
    peer_mtls_with_server_tls.peer_tls.client_ca_path = Some(PathBuf::from("/tmp/ca.crt"));
    peer_mtls_with_server_tls.peer_tls.require_client_cert = true;
    assert!(peer_mtls_with_server_tls.validate().is_ok());

    // Sharing the exact same client_ca_path between client mTLS and peer mTLS must be rejected.
    let mut shared_ca_mtls = peer_mtls_with_server_tls;
    shared_ca_mtls.tls.require_client_cert = true;
    shared_ca_mtls.tls.client_ca_path = Some(PathBuf::from("/tmp/ca.crt"));
    assert!(shared_ca_mtls.validate().is_err());
}
