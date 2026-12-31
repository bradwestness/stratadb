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
    ConformanceOrchestrator, FaultProxy, StdioRunner, load_scenarios_from_dir,
    verify_cross_language_crud, verify_cross_language_field_encryption, verify_field_naming_parity,
    verify_key_encoding_parity,
};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;

fn spawn_prepared(spec: &PreparedRunner) -> StdioRunner {
    let arg_refs: Vec<&str> = spec.args.iter().map(String::as_str).collect();
    StdioRunner::spawn(&spec.name, &spec.program, &arg_refs, spec.cwd.as_deref())
        .unwrap_or_else(|e| panic!("spawn runner '{}' failed: {e}", spec.name))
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

    let scenarios =
        load_scenarios_from_dir(&root.join("conformance/scenarios")).expect("load scenarios");
    let orchestrator = ConformanceOrchestrator::new(Some(&proxy));

    let mut runners: Vec<StdioRunner> = Vec::with_capacity(specs.len());
    for spec in &specs {
        let mut runner = spawn_prepared(spec);
        let cfg_resp = runner
            .call(
                "configure",
                json!({
                    "base_url": proxy.base_url(),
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

        // Run scenarios against a fresh unique-keyed cluster or shared cluster:
        // KY/FN/RT/RY/EX/QY are idempotent; run full suite on each runner against clean proxy state.
        let report = orchestrator.run_all(&mut runner, &scenarios).await;
        for res in &report.results {
            // CW-01 / PA-01 use if_not_exists on fixed keys, so run them once on the first runner
            // and verify full cross-language CRUD on unique keys for every pair below.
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

    // Verify live cross-language (writer -> reader -> patch -> CEL scan -> delete) across every ring pair.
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
    }

    for runner in runners {
        runner.close().await.expect("close runner");
    }
    proxy.shutdown().await;
    http.shutdown().await;
    node.shutdown().await.expect("shutdown node");
    eprintln!("Cross-language conformance matrix passed for: {names:?}");
}
