//! Integration tests for `strata-cli local up/status/down` and NDJSON `strata-cli inspect`.

use tokio::process::Command as AsyncCommand;

use bytes::Bytes;
use serde_json::Value;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{ClientConfig, KeyElement, KeyspaceRef, PutOptions, StrataClient};
use tempfile::TempDir;

#[test]
fn cli_local_up_status_down_and_encode_key_ndjson() {
    let bin = env!("CARGO_BIN_EXE_strata-cli");
    let dir = TempDir::new().expect("tempdir");
    let cluster_dir = dir.path().join("local-2node");

    let up = std::process::Command::new(bin)
        .args([
            "local",
            "up",
            "--nodes",
            "2",
            "--dir",
            cluster_dir.to_str().unwrap(),
            "--base-port",
            "7200",
        ])
        .output()
        .expect("run local up");
    assert!(
        up.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&up.stderr)
    );
    let manifest: Value = serde_json::from_slice(&up.stdout).expect("manifest json");
    assert_eq!(manifest["nodes"].as_array().unwrap().len(), 2);
    assert!(cluster_dir.join("node-1.toml").exists());
    assert!(cluster_dir.join("node-2.toml").exists());

    let status = std::process::Command::new(bin)
        .args(["local", "status", "--dir", cluster_dir.to_str().unwrap()])
        .output()
        .expect("run local status");
    assert!(status.status.success());

    let down = std::process::Command::new(bin)
        .args(["local", "down", "--dir", cluster_dir.to_str().unwrap()])
        .output()
        .expect("run local down");
    assert!(down.status.success());
    assert!(!cluster_dir.exists());

    let enc = std::process::Command::new(bin)
        .args(["inspect", "encode-key", "--key", "acme:orders:0x0102"])
        .output()
        .expect("run encode-key");
    assert!(enc.status.success());
    let encoded: Value = serde_json::from_slice(&enc.stdout).expect("encode json");
    assert!(encoded["len"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn cli_inspect_health_get_and_scan_against_live_server() {
    let bin = env!("CARGO_BIN_EXE_strata-cli");
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cli-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let endpoint = node.endpoint_uri();

    let client = StrataClient::connect(ClientConfig::new(endpoint.clone()))
        .await
        .expect("connect");
    client
        .put(
            &KeyspaceRef::new("default", "default"),
            &[KeyElement::str("acme"), KeyElement::str("k1")],
            Bytes::from_static(br#"{"status":"ok"}"#),
            PutOptions::default(),
        )
        .await
        .expect("seed doc");

    let health = AsyncCommand::new(bin)
        .args(["inspect", "health", "--endpoint", &endpoint])
        .output()
        .await
        .expect("run inspect health");
    assert!(
        health.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&health.stderr)
    );
    let h: Value = serde_json::from_slice(&health.stdout).unwrap();
    assert_eq!(h["node_id"], "cli-1");

    let get = AsyncCommand::new(bin)
        .args([
            "inspect",
            "get",
            "--endpoint",
            &endpoint,
            "--key",
            "acme:k1",
        ])
        .output()
        .await
        .expect("run inspect get");
    assert!(get.status.success());
    let g: Value = serde_json::from_slice(&get.stdout).unwrap();
    assert_eq!(g["found"], true);
    assert_eq!(g["json"]["status"], "ok");

    let scan = AsyncCommand::new(bin)
        .args([
            "inspect",
            "scan",
            "--endpoint",
            &endpoint,
            "--pattern",
            "acme:*",
        ])
        .output()
        .await
        .expect("run inspect scan");
    assert!(scan.status.success());
    let lines: Vec<&str> = std::str::from_utf8(&scan.stdout)
        .unwrap()
        .lines()
        .filter(|l| !l.is_empty())
        .collect();
    assert_eq!(lines.len(), 1);

    node.shutdown().await.expect("shutdown");
}
