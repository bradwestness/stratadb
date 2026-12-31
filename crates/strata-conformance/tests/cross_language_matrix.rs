//! Live 6-language cross-SDK conformance matrix (`specs/conformance.md`).
//!
//! Spawns every available SDK conformance runner (Rust, TypeScript/Deno, Python, Go,
//! C#/.NET, Java/Kotlin) against a live `RunningNode` + `HttpGatewayHandle` + `FaultProxy`,
//! verifying byte-identical `KY-05`/`KY-06` tuple encoding, `FN-01`..`FN-04` field naming,
//! the full YAML scenario catalogue (including `RT-01`, `RY-01`, `EX-05`), and live
//! cross-language `(writer, reader)` CRUD interoperability.

mod common;

use common::{PreparedRunner, prepare_runners, repo_root};
use serde_json::json;
use strata_conformance::{
    ConformanceOrchestrator, FaultProxy, GrpcFaultProxy, StdioRunner, load_scenarios_from_dir,
    verify_cross_language_crud, verify_cross_language_field_encryption, verify_field_naming_parity,
    verify_key_encoding_parity,
};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{
    ClientConfig, ClientFeedImageMode, ClientIndexScope, ClientIndexState, ClientKeyLevelKind,
    ClientTierProfile, IndexKeyLevelSpec, IndexScanOptions, IndexSpec, KeyElement, KeyLevelSpec,
    KeyPattern, KeyspaceRef, KeyspaceSpec, PatternElem, StrataClient,
};
use tempfile::TempDir;

fn spawn_prepared(spec: &PreparedRunner) -> StdioRunner {
    let arg_refs: Vec<&str> = spec.args.iter().map(String::as_str).collect();
    StdioRunner::spawn(&spec.name, &spec.program, &arg_refs, spec.cwd.as_deref())
        .unwrap_or_else(|e| panic!("spawn runner '{}' failed: {e}", spec.name))
}

async fn provision_xlang_index(node: &RunningNode) -> (StrataClient, KeyspaceRef) {
    let rust_client = StrataClient::connect(ClientConfig::new(node.endpoint_uri()))
        .await
        .expect("connect rust client for index interop");
    let idx_ks = KeyspaceRef::new("default", "xlang_idx");
    let idx_spec = KeyspaceSpec {
        keyspace: idx_ks.clone(),
        tier_profile: ClientTierProfile::Full,
        key_levels: vec![
            KeyLevelSpec {
                name: "tag".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
            KeyLevelSpec {
                name: "sku".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
        ],
        group_depth: 1,
        feed_images: ClientFeedImageMode::NewAndOld,
        default_ttl_seconds: None,
        indexes: vec![IndexSpec {
            name: "by_brand".to_owned(),
            scope: ClientIndexScope::Global,
            key_levels: vec![IndexKeyLevelSpec {
                name: "brand".to_owned(),
                level_type: ClientKeyLevelKind::String,
                source_expr: "$.brand".to_owned(),
            }],
            state: ClientIndexState::Building,
        }],
        max_group_bytes: None,
    };
    rust_client
        .create_keyspace(&idx_spec, true)
        .await
        .expect("create xlang_idx");
    node.context()
        .run_index_maintenance_once()
        .await
        .expect("build xlang_idx global index");
    (rust_client, idx_ks)
}

async fn verify_ring_interop(
    runners: &mut [StdioRunner],
    node: &RunningNode,
    rust_client: &StrataClient,
    idx_ks: &KeyspaceRef,
) {
    let count = runners.len();
    for i in 0..count {
        let next = (i + 1) % count;
        if i == next {
            continue;
        }
        let tag = format!("ring-{i}-to-{next}");
        let (writer, reader) = if i < next {
            let (left, right) = runners.split_at_mut(next);
            (&mut left[i], &mut right[0])
        } else {
            let (left, right) = runners.split_at_mut(i);
            (&mut right[0], &mut left[next])
        };
        verify_cross_language_crud(writer, reader, &tag)
            .await
            .unwrap_or_else(|e| panic!("cross-language CRUD {tag} failed: {e}"));
        verify_cross_language_field_encryption(writer, reader, &tag)
            .await
            .unwrap_or_else(|e| panic!("cross-language FieldEncryptor {tag} failed: {e}"));
        verify_cross_language_index_interop(writer, reader, node, rust_client, idx_ks, &tag).await;
    }
}

#[tokio::test]
async fn cross_language_conformance_matrix_verifies_all_installed_sdks() {
    let root = repo_root();
    let scratch = TempDir::new().expect("scratch tempdir");
    let specs = prepare_runners(
        &root,
        scratch.path(),
        env!("CARGO_BIN_EXE_strata-conformance-rust-runner"),
    );
    let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
    assert!(
        !specs.is_empty(),
        "expected at least rust runner in conformance matrix"
    );

    let data_dir = TempDir::new().expect("node tempdir");
    let mut cfg = dev_config(
        "xlang-1".to_owned(),
        "zone-a".to_owned(),
        data_dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let http = node
        .start_http_gateway("127.0.0.1:0")
        .await
        .expect("start http gateway");
    let proxy = FaultProxy::start(http.local_addr())
        .await
        .expect("start proxy");
    let grpc_proxy = GrpcFaultProxy::start(node.local_addr())
        .await
        .expect("start gRPC proxy");

    let scenarios =
        load_scenarios_from_dir(&root.join("conformance/scenarios")).expect("load scenarios");
    let http_orch = ConformanceOrchestrator::new(Some(&proxy));
    let grpc_orch = ConformanceOrchestrator::new(Some(&grpc_proxy));

    let mut runners: Vec<StdioRunner> = Vec::with_capacity(specs.len());
    for spec in &specs {
        let mut runner = spawn_prepared(spec);
        let cfg_resp = runner
            .call(
                "configure",
                json!({
                    "base_url": proxy.base_url(),
                    "grpc_url": grpc_proxy.base_url(),
                    "namespace": "default",
                    "keyspace": "default",
                    "max_retries": 3
                }),
            )
            .await
            .expect("configure runner");
        assert!(
            cfg_resp.ok,
            "configure '{}' failed: {cfg_resp:?}",
            spec.name
        );

        verify_key_encoding_parity(&mut runner)
            .await
            .unwrap_or_else(|e| panic!("KY-05/06 parity failed for '{}': {e}", spec.name));
        verify_field_naming_parity(&mut runner)
            .await
            .unwrap_or_else(|e| panic!("FN parity failed for '{}': {e}", spec.name));

        let report = if spec.name == "rust" {
            grpc_orch.run_all(&mut runner, &scenarios).await
        } else {
            http_orch.run_all(&mut runner, &scenarios).await
        };
        for res in &report.results {
            if runners.is_empty() || !matches!(res.id.as_str(), "PA-01" | "CW-01") {
                assert!(
                    res.passed,
                    "runner '{}' failed {} ({}): {:?}",
                    spec.name, res.id, res.area, res.failure_detail
                );
            }
        }
        runners.push(runner);
    }

    let (rust_client, idx_ks) = provision_xlang_index(&node).await;
    verify_ring_interop(&mut runners, &node, &rust_client, &idx_ks).await;

    for runner in runners {
        runner.close().await.expect("close runner");
    }
    grpc_proxy.shutdown().await;
    proxy.shutdown().await;
    http.shutdown().await;
    node.shutdown().await.expect("shutdown node");
    eprintln!("Cross-language conformance matrix passed for: {names:?}");
}

async fn verify_cross_language_index_interop(
    writer: &mut StdioRunner,
    reader: &mut StdioRunner,
    node: &RunningNode,
    rust_client: &StrataClient,
    idx_ks: &KeyspaceRef,
    tag: &str,
) {
    let brand = format!("brand-{tag}");
    let put = writer
        .call(
            "put",
            json!({
                "keyspace": { "namespace": idx_ks.namespace, "keyspace": idx_ks.keyspace },
                "key": [tag, "sku-idx"],
                "json": { "brand": brand, "writer": writer.name() }
            }),
        )
        .await
        .expect("index interop put");
    assert!(
        put.ok,
        "writer '{}' index interop put failed: {:?}",
        writer.name(),
        put.error
    );

    node.context()
        .run_index_maintenance_once()
        .await
        .expect("tail xlang_idx global index");

    let pat = KeyPattern(vec![PatternElem::Eq(KeyElement::String(brand.clone()))]);
    let docs = rust_client
        .index_scan(idx_ks, "by_brand", &pat, IndexScanOptions::default())
        .await
        .expect("rust index_scan");
    assert_eq!(
        docs.len(),
        1,
        "StrataClient::index_scan missed doc written by '{}'",
        writer.name()
    );

    let idx_scan = reader
        .call(
            "scan",
            json!({
                "keyspace": { "namespace": idx_ks.namespace, "keyspace": format!("{}.index.by_brand", idx_ks.keyspace) },
                "pattern": [brand, "*"]
            }),
        )
        .await
        .expect("reader index scan");
    let count = idx_scan
        .value
        .get("documents")
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len);
    assert!(
        idx_scan.ok && count == 1,
        "reader '{}' global index scan after '{}' put failed: {:?}",
        reader.name(),
        writer.name(),
        idx_scan
    );
}
