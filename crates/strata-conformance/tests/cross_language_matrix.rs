//! Live 6-language cross-SDK conformance matrix (`specs/conformance.md`).
//!
//! Spawns every available SDK conformance runner (Rust, TypeScript/Deno, Python, Go,
//! C#/.NET, Java/Kotlin) against a live `RunningNode` + `HttpGatewayHandle` + `FaultProxy`,
//! verifying byte-identical `KY-05`/`KY-06` tuple encoding, `FN-01`..`FN-04` field naming,
//! the full YAML scenario catalogue (including `RT-01`, `RY-01`, `EX-05`), and live
//! cross-language `(writer, reader)` CRUD interoperability.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::json;
use strata_conformance::{
    ConformanceOrchestrator, FaultProxy, StdioRunner, load_scenarios_from_dir,
    verify_cross_language_crud, verify_field_naming_parity, verify_key_encoding_parity,
};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;

struct PreparedRunner {
    name: String,
    program: PathBuf,
    args: Vec<String>,
    cwd: Option<PathBuf>,
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("canonical repo root")
}

fn command_available(cmd: &str, check_arg: &str) -> bool {
    Command::new(cmd)
        .arg(check_arg)
        .output()
        .is_ok_and(|o| o.status.success())
}

fn find_dotnet() -> Option<PathBuf> {
    if command_available("dotnet", "--version") {
        return Some(PathBuf::from("dotnet"));
    }
    if let Ok(home) = std::env::var("HOME") {
        let candidate = PathBuf::from(home).join(".dotnet/dotnet");
        if candidate.exists()
            && Command::new(&candidate)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
        {
            return Some(candidate);
        }
    }
    None
}

fn prepare_runners(root: &Path, scratch: &Path) -> Vec<PreparedRunner> {
    let mut list = vec![PreparedRunner {
        name: "rust".to_owned(),
        program: PathBuf::from(env!("CARGO_BIN_EXE_strata-conformance-rust-runner")),
        args: vec![],
        cwd: None,
    }];

    if command_available("deno", "--version") {
        list.push(PreparedRunner {
            name: "typescript".to_owned(),
            program: PathBuf::from("deno"),
            args: vec![
                "run".to_owned(),
                "--allow-net".to_owned(),
                "--allow-env".to_owned(),
                "runner.ts".to_owned(),
            ],
            cwd: Some(root.join("sdks/typescript")),
        });
    }

    if command_available("python3", "--version") {
        list.push(PreparedRunner {
            name: "python".to_owned(),
            program: PathBuf::from("python3"),
            args: vec!["-u".to_owned(), "runner.py".to_owned()],
            cwd: Some(root.join("sdks/python")),
        });
    }

    if let Some(go_runner) = prepare_go_runner(root, scratch) {
        list.push(go_runner);
    }
    if let Some(dotnet_runner) = prepare_dotnet_runner(root, scratch) {
        list.push(dotnet_runner);
    }
    if let Some(jvm_runner) = prepare_jvm_runner(root, scratch) {
        list.push(jvm_runner);
    }
    list
}

fn prepare_go_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    if !command_available("go", "version") {
        return None;
    }
    let out_bin = scratch.join("go-conformance-runner");
    let status = Command::new("go")
        .args(["build", "-o"])
        .arg(&out_bin)
        .arg("./cmd/conformance-runner")
        .current_dir(root.join("sdks/go"))
        .status()
        .ok()?;
    assert!(status.success(), "go build conformance-runner failed");
    Some(PreparedRunner {
        name: "go".to_owned(),
        program: out_bin,
        args: vec![],
        cwd: None,
    })
}

fn prepare_dotnet_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    let dotnet = find_dotnet()?;
    let out_dir = scratch.join("dotnet-runner");
    let csproj =
        root.join("sdks/dotnet/src/StrataDb.ConformanceRunner/StrataDb.ConformanceRunner.csproj");
    let status = Command::new(&dotnet)
        .args(["build", "-v", "quiet", "-o"])
        .arg(&out_dir)
        .arg(&csproj)
        .status()
        .ok()?;
    assert!(status.success(), "dotnet build conformance-runner failed");
    let dll = out_dir.join("StrataDb.ConformanceRunner.dll");
    Some(PreparedRunner {
        name: "dotnet".to_owned(),
        program: dotnet,
        args: vec![dll.to_string_lossy().into_owned()],
        cwd: None,
    })
}

fn prepare_jvm_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    if !command_available("javac", "-version") || !command_available("java", "-version") {
        return None;
    }
    let classes_dir = scratch.join("jvm-classes");
    std::fs::create_dir_all(&classes_dir).ok()?;
    let src_dir = root.join("sdks/jvm/src/main/java/io/stratadb/client");
    let mut java_files = Vec::new();
    for entry in std::fs::read_dir(&src_dir).ok()? {
        let path = entry.ok()?.path();
        if path.extension().and_then(|e| e.to_str()) == Some("java") {
            java_files.push(path);
        }
    }
    let status = Command::new("javac")
        .arg("-d")
        .arg(&classes_dir)
        .args(&java_files)
        .status()
        .ok()?;
    assert!(status.success(), "javac conformance-runner failed");
    Some(PreparedRunner {
        name: "jvm".to_owned(),
        program: PathBuf::from("java"),
        args: vec![
            "-cp".to_owned(),
            classes_dir.to_string_lossy().into_owned(),
            "io.stratadb.client.ConformanceRunner".to_owned(),
        ],
        cwd: None,
    })
}

fn spawn_prepared(spec: &PreparedRunner) -> StdioRunner {
    let arg_refs: Vec<&str> = spec.args.iter().map(String::as_str).collect();
    StdioRunner::spawn(&spec.name, &spec.program, &arg_refs, spec.cwd.as_deref())
        .unwrap_or_else(|e| panic!("spawn runner '{}' failed: {e}", spec.name))
}

#[tokio::test]
async fn cross_language_conformance_matrix_verifies_all_installed_sdks() {
    let root = repo_root();
    let scratch = TempDir::new().expect("scratch tempdir");
    let specs = prepare_runners(&root, scratch.path());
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
    }

    for runner in runners {
        runner.close().await.expect("close runner");
    }
    proxy.shutdown().await;
    http.shutdown().await;
    node.shutdown().await.expect("shutdown node");
    eprintln!("Cross-language conformance matrix passed for: {names:?}");
}
