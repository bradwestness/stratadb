//! End-to-end live server test verifying `[network.security.kms]` with a remote cloud KMS
//! provider (`HashiCorp` Vault Transit over loopback HTTP):
//! - Objects written to disk are sealed inside `"STEN"` envelopes (never plaintext).
//! - Live gRPC `Put` / `Get` and restart recovery decrypt transparently through the KMS adapter.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use serde_json::{Value, json};
use strata_node::security::ENVELOPE_MAGIC;
use strata_node::{NodeConfig, TierProfile};
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, KmsConfig, KmsProviderKind, NetworkConfig, PrimaryStoreConfig,
    SecurityConfig, ServerConfig, SubstrateSection,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_mock_vault() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let addr = listener.local_addr().expect("addr");
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_bg = Arc::clone(&calls);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let counter = Arc::clone(&calls_bg);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut tmp = [0_u8; 4096];
                let header_end = loop {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    raw.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head = String::from_utf8_lossy(&raw[..header_end]).into_owned();
                let path = head
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_owned();
                let mut headers = BTreeMap::new();
                for line in head.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                    }
                }
                let clen = headers
                    .get("content-length")
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(0);
                while raw.len() < header_end + clen {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        break;
                    };
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&tmp[..n]);
                }
                let body_str = String::from_utf8_lossy(&raw[header_end..header_end + clen]);
                let body: Value = serde_json::from_str(&body_str).unwrap_or(Value::Null);
                counter.fetch_add(1, Ordering::SeqCst);
                let resp = if path == "/v1/transit/encrypt/strata-master" {
                    let pt = body["plaintext"].as_str().unwrap_or("");
                    json!({ "data": { "ciphertext": format!("vault:v1:{pt}") } })
                } else if path == "/v1/transit/decrypt/strata-master" {
                    let ct = body["ciphertext"].as_str().unwrap_or("");
                    let pt = ct.strip_prefix("vault:v1:").unwrap_or("");
                    json!({ "data": { "plaintext": pt } })
                } else {
                    json!({ "errors": ["bad path"] })
                };
                let bytes = serde_json::to_vec(&resp).expect("json");
                let wire = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes.len()
                );
                let _ = stream.write_all(wire.as_bytes()).await;
                let _ = stream.write_all(&bytes).await;
            });
        }
    });
    (format!("http://{addr}"), calls)
}

fn find_files_recursive(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with('.'))
            {
                continue;
            }
            if p.is_dir() {
                find_files_recursive(&p, out);
            } else if p.is_file() {
                out.push(p);
            }
        }
    }
}

fn vault_server_config(node_id: &str, store_dir: &Path, vault_url: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: "az-a".to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::MemoryObject,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: store_dir.to_path_buf(),
            }),
            secondary: None,
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            partition_id: "0000000000000001".to_owned(),
            security: Some(Box::new(SecurityConfig {
                kms: KmsConfig {
                    enabled: true,
                    provider: KmsProviderKind::Vault,
                    key_id: Some("strata-master".to_owned()),
                    endpoint: Some(vault_url.to_owned()),
                    access_token: Some("hvs.live-test".to_owned()),
                    cache_ttl_secs: 60,
                    allow_http: true,
                    ..KmsConfig::default()
                },
                ..SecurityConfig::default()
            })),
            ..NetworkConfig::default()
        },
        dr: strata_server::DrConfig::default(),
    }
}

#[tokio::test]
async fn live_server_encrypts_object_store_with_hashicorp_vault_kms_and_recovers_on_restart() {
    let (vault_url, vault_calls) = spawn_mock_vault().await;
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    std::fs::create_dir_all(&store_dir).expect("mkdir");

    let node1 = RunningNode::start(vault_server_config("kms-node-1", &store_dir, &vault_url))
        .await
        .expect("start node1");
    let mut client1 = StrataDataClient::connect(node1.endpoint_uri())
        .await
        .expect("connect node1");
    let key = v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::StringValue("secret-doc".to_owned())),
        }],
    };
    let ks = v1::KeyspaceRef {
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
    };
    client1
        .put(v1::PutRequest {
            keyspace: Some(ks.clone()),
            key: Some(key.clone()),
            json: Bytes::from_static(br#"{"classified":"vault-protected-payload"}"#),
            ..Default::default()
        })
        .await
        .expect("put encrypted doc");
    node1.shutdown().await.expect("shutdown node1");

    // Verify raw files on disk are sealed in STEN envelopes and do not contain plaintext!
    let mut files = Vec::new();
    find_files_recursive(&store_dir.join("objects"), &mut files);
    assert!(
        !files.is_empty(),
        "object store must contain encrypted files"
    );
    for file in &files {
        let raw = std::fs::read(file).expect("read object file");
        assert!(
            raw.windows(ENVELOPE_MAGIC.len())
                .any(|w| w == ENVELOPE_MAGIC),
            "object {} must be envelope-encrypted with STEN magic",
            file.display()
        );
        assert!(
            !raw.windows(23).any(|w| w == b"vault-protected-payload"),
            "plaintext leaked to disk in {}",
            file.display()
        );
    }
    assert!(vault_calls.load(Ordering::SeqCst) > 0);

    // Boot a brand-new node with a cold KMS cache and verify transparent decryption on takeover!
    let node2 = RunningNode::start(vault_server_config("kms-node-2", &store_dir, &vault_url))
        .await
        .expect("start node2");
    let mut client2 = StrataDataClient::connect(node2.endpoint_uri())
        .await
        .expect("connect node2");
    let got = client2
        .get(v1::GetRequest {
            keyspace: Some(ks),
            key: Some(key),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .expect("get recovered encrypted doc")
        .into_inner();
    assert_eq!(
        got.document.expect("doc present").json,
        Bytes::from_static(br#"{"classified":"vault-protected-payload"}"#)
    );
    node2.shutdown().await.expect("shutdown node2");
}
