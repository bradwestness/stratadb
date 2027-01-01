//! Live end-to-end integration test running the real `strata-cli export` binary against a
//! live `RunningNode` gRPC server and validating the resulting Apache Iceberg v2 table and
//! ZSTD-compressed Parquet files on local filesystem storage.

use std::path::Path;
#[cfg(unix)]
use std::process::Stdio;
#[cfg(unix)]
use std::time::Duration;

use arrow_array::{Array, BooleanArray, Int64Array, StringArray};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use strata_lakehouse::{TableMetadata, decode_manifest_list};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{
    ClientConfig, DeleteOptions, KeyElement, KeyspaceRef, PutOptions, StrataClient,
};
use tempfile::TempDir;
#[cfg(unix)]
use tokio::io::{AsyncBufReadExt, BufReader};
#[cfg(unix)]
use tokio::net::TcpListener;
use tokio::process::Command as AsyncCommand;

#[tokio::test]
async fn cli_export_iceberg_v2_snapshot_then_incremental_live_roundtrip() {
    let node_dir = TempDir::new().expect("node tempdir");
    let lake_dir = TempDir::new().expect("lake tempdir");

    let mut cfg = dev_config(
        "lake-1".to_owned(),
        "local".to_owned(),
        node_dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let endpoint = node.endpoint_uri();

    let client = StrataClient::connect(ClientConfig::new(endpoint.clone()))
        .await
        .expect("connect client");
    let ks = KeyspaceRef::new("default", "default");

    client
        .put(
            &ks,
            &[KeyElement::str("acme"), KeyElement::str("ord-1")],
            Bytes::from_static(br#"{"pricing":{"total":4200},"status":"paid"}"#),
            PutOptions::default(),
        )
        .await
        .expect("seed ord-1");

    let store_url = format!("file://{}", lake_dir.path().display());

    let s1 = run_export_cli(&endpoint, &store_url, "200").await;
    assert_eq!(s1["format"], "iceberg");
    assert_eq!(s1["ran_initial_snapshot"], true);
    assert_eq!(s1["exported_records"], 1);
    assert_eq!(s1["total_records"], 1);

    client
        .put(
            &ks,
            &[KeyElement::str("beta"), KeyElement::str("ord-2")],
            Bytes::from_static(br#"{"pricing":{"total":9900},"status":"pending"}"#),
            PutOptions::default(),
        )
        .await
        .expect("put ord-2");
    client
        .delete(
            &ks,
            &[KeyElement::str("acme"), KeyElement::str("ord-1")],
            DeleteOptions::default(),
        )
        .await
        .expect("delete ord-1");

    let s2 = run_export_cli(&endpoint, &store_url, "250").await;
    assert_eq!(s2["ran_initial_snapshot"], false);
    assert_eq!(s2["exported_records"], 2);
    assert_eq!(s2["total_records"], 3);

    let table_root = lake_dir.path().join("lakehouse/default/default");
    assert_iceberg_v2_on_disk(&table_root);

    let rows = collect_parquet_rows(&table_root.join("data"));
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&("snapshot".to_owned(), false, "acme".to_owned(), Some(4200))));
    assert!(rows.contains(&("upsert".to_owned(), false, "beta".to_owned(), Some(9900))));
    assert!(rows.contains(&("delete".to_owned(), true, "acme".to_owned(), None)));

    let cps = client
        .get_checkpoints(&ks, "e2e_lakehouse")
        .await
        .expect("get checkpoints");
    assert!(!cps.is_empty(), "expected mirrored checkpoint in StrataDB");

    node.shutdown().await.expect("shutdown node");
}

#[cfg(unix)]
#[tokio::test]
async fn cli_export_continuous_flushes_live_mutations_and_exits_cleanly_on_sigterm() {
    let node_dir = TempDir::new().expect("node tempdir");
    let lake_dir = TempDir::new().expect("lake tempdir");

    let mut cfg = dev_config(
        "lake-cont-1".to_owned(),
        "local".to_owned(),
        node_dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let endpoint = node.endpoint_uri();

    let client = StrataClient::connect(ClientConfig::new(endpoint.clone()))
        .await
        .expect("connect client");
    let ks = KeyspaceRef::new("default", "default");
    client
        .put(
            &ks,
            &[KeyElement::str("acme"), KeyElement::str("ord-1")],
            Bytes::from_static(br#"{"pricing":{"total":4200}}"#),
            PutOptions::default(),
        )
        .await
        .expect("seed ord-1");

    let store_url = format!("file://{}", lake_dir.path().display());
    let child = spawn_continuous_export_cli(&endpoint, &store_url);
    let pid = child.id().expect("child pid");

    let table_root = lake_dir.path().join("lakehouse/default/default");
    let hint_path = table_root.join("metadata/version-hint.text");
    wait_for_version_hint(&hint_path, "1").await;

    client
        .put(
            &ks,
            &[KeyElement::str("beta"), KeyElement::str("ord-2")],
            Bytes::from_static(br#"{"pricing":{"total":9900}}"#),
            PutOptions::default(),
        )
        .await
        .expect("put ord-2");
    client
        .delete(
            &ks,
            &[KeyElement::str("acme"), KeyElement::str("ord-1")],
            DeleteOptions::default(),
        )
        .await
        .expect("delete ord-1");

    wait_for_committed_rows(&table_root, 3).await;

    let kill_status = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(kill_status.success(), "kill -TERM failed: {kill_status}");

    let out = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .expect("continuous exporter must exit promptly on SIGTERM")
        .expect("wait_with_output");
    assert!(
        out.status.success(),
        "expected exit code 0 on SIGTERM, got {:?}; stderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    let summary: Value =
        serde_json::from_slice(&out.stdout).expect("parse continuous summary json");
    assert_eq!(summary["format"], "iceberg");
    assert_eq!(summary["ran_initial_snapshot"], true);
    assert_eq!(summary["total_records"], 3);
    assert!(summary["commits"].as_u64().unwrap_or(0) >= 2);

    assert_iceberg_v2_latest_rows(&table_root, 3);
    let rows = collect_parquet_rows(&table_root.join("data"));
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&("snapshot".to_owned(), false, "acme".to_owned(), Some(4200))));
    assert!(rows.contains(&("upsert".to_owned(), false, "beta".to_owned(), Some(9900))));
    assert!(rows.contains(&("delete".to_owned(), true, "acme".to_owned(), None)));

    node.shutdown().await.expect("shutdown node");
}

#[cfg(unix)]
#[tokio::test]
async fn cli_export_continuous_sigterm_during_connect_exits_without_creating_store() {
    let lake_dir = TempDir::new().expect("lake tempdir");
    let store_dir = lake_dir.path().join("never-created");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!("https://{}", listener.local_addr().expect("addr"));
    let store_url = format!("file://{}", store_dir.display());

    let child = spawn_continuous_export_cli(&endpoint, &store_url);
    let pid = child.id().expect("child pid");
    let (_sock, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .expect("cli must attempt TLS handshake")
        .expect("accept");

    send_sigterm(pid);
    let out = tokio::time::timeout(Duration::from_secs(5), child.wait_with_output())
        .await
        .expect("SIGTERM during connect must interrupt promptly")
        .expect("wait_with_output");
    assert!(
        !out.status.success(),
        "expected non-zero exit on startup SIGTERM"
    );
    assert!(out.stdout.is_empty(), "must not emit summary JSON on abort");
    assert!(
        !store_dir.exists(),
        "must not create store dir after startup SIGTERM"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cli_export_continuous_second_sigterm_force_aborts_stalled_rpc() {
    let lake_dir = TempDir::new().expect("lake tempdir");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
    let store_url = format!("file://{}", lake_dir.path().display());

    let mut child = spawn_continuous_export_cli(&endpoint, &store_url);
    let pid = child.id().expect("child pid");
    let (_sock, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .expect("cli must connect")
        .expect("accept");
    wait_for_path_exists(&lake_dir.path().join(".strata-export.lock")).await;

    let mut stderr = BufReader::new(child.stderr.take().expect("stderr"));
    send_sigterm(pid);
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), stderr.read_line(&mut line))
        .await
        .expect("first SIGTERM must log graceful shutdown notice")
        .expect("read stderr");
    assert!(
        n > 0 && line.contains("shutting down gracefully"),
        "stderr: {line:?}"
    );

    send_sigterm(pid);
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .expect("second SIGTERM must force abort stalled continuous export")
        .expect("wait");
    assert!(!status.success(), "second SIGTERM must exit non-zero");
}

#[cfg(unix)]
fn send_sigterm(pid: u32) {
    let status = std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(status.success(), "kill -TERM failed: {status}");
}

#[cfg(unix)]
async fn wait_for_path_exists(path: &Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(unix)]
fn spawn_continuous_export_cli(endpoint: &str, store_url: &str) -> tokio::process::Child {
    let bin = env!("CARGO_BIN_EXE_strata-cli");
    AsyncCommand::new(bin)
        .args([
            "export",
            "--endpoint",
            endpoint,
            "--store",
            store_url,
            "--namespace",
            "default",
            "--keyspace",
            "default",
            "--consumer-group",
            "e2e_continuous",
            "--column",
            "tenant:string:@key.0",
            "--column",
            "total_cents:int64:pricing.total",
            "--continuous",
            "--flush-interval-ms",
            "150",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn strata-cli export --continuous")
}

#[cfg(unix)]
async fn wait_for_version_hint(hint_path: &Path, expected: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(text) = std::fs::read_to_string(hint_path)
            && text.trim() == expected
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {} to reach {:?}",
            hint_path.display(),
            expected
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(unix)]
async fn wait_for_committed_rows(table_root: &Path, expected_rows: i64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if latest_manifest_row_count(table_root) == Some(expected_rows) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected_rows} committed Iceberg rows under {}",
            table_root.display()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(unix)]
fn latest_manifest_row_count(table_root: &Path) -> Option<i64> {
    let ver = std::fs::read_to_string(table_root.join("metadata/version-hint.text")).ok()?;
    let meta_bytes =
        std::fs::read(table_root.join(format!("metadata/v{}.metadata.json", ver.trim()))).ok()?;
    let meta: TableMetadata = serde_json::from_slice(&meta_bytes).ok()?;
    let last = meta.snapshots.last()?;
    let ml_rel = last
        .manifest_list
        .strip_prefix(&format!("{}/", meta.location))?;
    let ml_bytes = std::fs::read(table_root.join(ml_rel)).ok()?;
    let manifests = decode_manifest_list(&ml_bytes).ok()?;
    Some(manifests.iter().map(|m| m.added_rows_count).sum())
}

#[cfg(unix)]
fn assert_iceberg_v2_latest_rows(table_root: &Path, expected_rows: i64) {
    let ver_str = std::fs::read_to_string(table_root.join("metadata/version-hint.text")).unwrap();
    let ver: usize = ver_str.trim().parse().expect("parse version hint");
    assert!(ver >= 2, "expected at least 2 metadata versions, got {ver}");
    let meta_bytes =
        std::fs::read(table_root.join(format!("metadata/v{ver}.metadata.json"))).unwrap();
    let meta: TableMetadata = serde_json::from_slice(&meta_bytes).unwrap();
    assert_eq!(meta.format_version, 2);
    assert_eq!(meta.snapshots.len(), ver);
    assert_eq!(latest_manifest_row_count(table_root), Some(expected_rows));
}

async fn run_export_cli(endpoint: &str, store_url: &str, idle_ms: &str) -> Value {
    let bin = env!("CARGO_BIN_EXE_strata-cli");
    let out = AsyncCommand::new(bin)
        .args([
            "export",
            "--endpoint",
            endpoint,
            "--store",
            store_url,
            "--namespace",
            "default",
            "--keyspace",
            "default",
            "--consumer-group",
            "e2e_lakehouse",
            "--column",
            "tenant:string:@key.0",
            "--column",
            "total_cents:int64:pricing.total",
            "--idle-timeout-ms",
            idle_ms,
        ])
        .output()
        .await
        .expect("run strata-cli export");
    assert!(
        out.status.success(),
        "export stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("parse export summary json")
}

fn assert_iceberg_v2_on_disk(table_root: &Path) {
    assert_eq!(
        std::fs::read_to_string(table_root.join("metadata/version-hint.text")).unwrap(),
        "2"
    );
    let meta_bytes = std::fs::read(table_root.join("metadata/v2.metadata.json")).unwrap();
    let meta: TableMetadata = serde_json::from_slice(&meta_bytes).unwrap();
    assert_eq!(meta.format_version, 2);
    assert_eq!(meta.snapshots.len(), 2);

    let ml_rel = meta.snapshots[1]
        .manifest_list
        .strip_prefix(&format!("{}/", meta.location))
        .unwrap();
    let ml_bytes = std::fs::read(table_root.join(ml_rel)).unwrap();
    let manifests = decode_manifest_list(&ml_bytes).unwrap();
    assert_eq!(manifests.len(), 2);
    assert_eq!(manifests[0].added_rows_count, 1);
    assert_eq!(manifests[1].added_rows_count, 2);
}

fn collect_parquet_rows(data_root: &Path) -> Vec<(String, bool, String, Option<i64>)> {
    let mut rows = Vec::new();
    for day_entry in std::fs::read_dir(data_root).unwrap() {
        let day_path = day_entry.unwrap().path();
        for file_entry in std::fs::read_dir(day_path).unwrap() {
            let file_bytes = Bytes::from(std::fs::read(file_entry.unwrap().path()).unwrap());
            let reader = ParquetRecordBatchReaderBuilder::try_new(file_bytes)
                .unwrap()
                .build()
                .unwrap();
            for rb in reader.map(Result::unwrap) {
                let ops = rb.column(4).as_any().downcast_ref::<StringArray>().unwrap();
                let deleted = rb
                    .column(5)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap();
                let tenants = rb
                    .column(12)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let totals = rb.column(13).as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..rb.num_rows() {
                    rows.push((
                        ops.value(i).to_owned(),
                        deleted.value(i),
                        tenants.value(i).to_owned(),
                        if totals.is_null(i) {
                            None
                        } else {
                            Some(totals.value(i))
                        },
                    ));
                }
            }
        }
    }
    rows
}
