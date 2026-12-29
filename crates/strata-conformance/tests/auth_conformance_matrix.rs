//! Live 6-language OIDC/JWT + RBAC (`AC-01`..`AC-05`) and `EX-02` oversized-document
//! cross-SDK conformance matrix (`specs/conformance.md`).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::json;
use strata_conformance::StdioRunner;
use strata_node::security::jwt::AudienceClaim;
use strata_node::security::{
    AuthMode, JwtClaims, JwtVerifier, NamespaceAccess, OidcVerifierConfig, RbacPolicy,
    sign_hs256_token,
};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_server::grpc::auth::ServerAuth;
use tempfile::TempDir;

const TEST_ISSUER: &str = "https://idp.stratadb.test";
const TEST_AUDIENCE: &str = "stratadb";
const TEST_KID: &str = "kid-xlang-ac-1";
const TEST_SECRET: &[u8] = b"stratadb-xlang-auth-test-secret-32b!";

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
    if let Some(r) = prepare_go_runner(root, scratch) {
        list.push(r);
    }
    if let Some(r) = prepare_dotnet_runner(root, scratch) {
        list.push(r);
    }
    if let Some(r) = prepare_jvm_runner(root, scratch) {
        list.push(r);
    }
    list
}

fn prepare_go_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    if !command_available("go", "version") {
        return None;
    }
    let out_bin = scratch.join("go-auth-runner");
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
    let out_dir = scratch.join("dotnet-auth-runner");
    let csproj =
        root.join("sdks/dotnet/src/StrataDb.ConformanceRunner/StrataDb.ConformanceRunner.csproj");
    let status = Command::new(&dotnet)
        .args(["build", "-v", "quiet", "-o"])
        .arg(&out_dir)
        .arg(&csproj)
        .status()
        .ok()?;
    assert!(status.success(), "dotnet build conformance-runner failed");
    Some(PreparedRunner {
        name: "dotnet".to_owned(),
        program: dotnet,
        args: vec![
            out_dir
                .join("StrataDb.ConformanceRunner.dll")
                .to_string_lossy()
                .into_owned(),
        ],
        cwd: None,
    })
}

fn prepare_jvm_runner(root: &Path, scratch: &Path) -> Option<PreparedRunner> {
    if !command_available("javac", "-version") || !command_available("java", "-version") {
        return None;
    }
    let classes_dir = scratch.join("jvm-auth-classes");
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

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("unix clock")
        .as_secs()
}

fn sign_role_token(sub: &str, role: &str, aud: &str, kid: &str, exp: u64) -> String {
    sign_hs256_token(
        kid,
        TEST_SECRET,
        &JwtClaims {
            sub: sub.to_owned(),
            iss: TEST_ISSUER.to_owned(),
            aud: AudienceClaim::Single(aud.to_owned()),
            exp,
            roles: vec![role.to_owned()],
            ..JwtClaims::default()
        },
    )
    .expect("sign test jwt")
}

fn build_test_auth() -> ServerAuth {
    let mut cfg = OidcVerifierConfig::new(TEST_ISSUER, TEST_AUDIENCE);
    cfg.clock_skew_secs = 0;
    cfg.add_hs256_key(TEST_KID, TEST_SECRET.to_vec());
    let verifier = JwtVerifier::new(cfg).expect("jwt verifier");

    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["ns.reader".to_owned()]),
            write: BTreeSet::from(["ns.writer".to_owned()]),
            admin: BTreeSet::from(["ns.admin".to_owned()]),
        },
    );
    ServerAuth::oidc(verifier, policy)
}

async fn verify_runner_auth_and_limits(
    runner: &mut StdioRunner,
    base_url: &str,
    now: u64,
    sdk: &str,
) {
    let expired_tok = sign_role_token("u-exp", "ns.writer", TEST_AUDIENCE, TEST_KID, now - 30);
    let wrong_aud = sign_role_token("u-aud", "ns.writer", "wrong-aud", TEST_KID, now + 600);
    let reader_tok = sign_role_token("u-read", "ns.reader", TEST_AUDIENCE, TEST_KID, now + 600);
    let writer_tok = sign_role_token("u-write", "ns.writer", TEST_AUDIENCE, TEST_KID, now + 600);

    // AC-02: Missing bearer token fails with Unauthenticated.
    let cfg = runner
        .call(
            "configure",
            json!({ "base_url": base_url, "max_retries": 2 }),
        )
        .await
        .expect("configure unauth");
    assert!(cfg.ok, "{sdk} configure failed: {cfg:?}");
    let r = runner
        .call("get", json!({ "key": ["ac", sdk, "k1"] }))
        .await
        .expect("unauth get");
    assert!(
        !r.ok && r.error.as_ref().map(|e| e.kind.as_str()) == Some("Unauthenticated"),
        "{sdk} AC-02 missing token: {r:?}"
    );

    // AC-02: Expired and wrong-audience static tokens fail with Unauthenticated.
    for bad in [&expired_tok, &wrong_aud] {
        let cfg = runner
            .call(
                "configure",
                json!({ "base_url": base_url, "bearer_token": bad, "max_retries": 2 }),
            )
            .await
            .expect("configure bad token");
        assert!(cfg.ok);
        let r = runner
            .call("get", json!({ "key": ["ac", sdk, "k1"] }))
            .await
            .expect("bad token get");
        assert!(
            !r.ok && r.error.as_ref().map(|e| e.kind.as_str()) == Some("Unauthenticated"),
            "{sdk} AC-02 bad token: {r:?}"
        );
    }

    // AC-03: Reader role denied on Put with PermissionDenied.
    let cfg = runner
        .call(
            "configure",
            json!({ "base_url": base_url, "bearer_token": reader_tok, "max_retries": 2 }),
        )
        .await
        .expect("configure reader");
    assert!(cfg.ok);
    let r = runner
        .call(
            "put",
            json!({ "key": ["ac", sdk, "denied"], "json": {"v": 1} }),
        )
        .await
        .expect("reader put");
    assert!(
        !r.ok && r.error.as_ref().map(|e| e.kind.as_str()) == Some("PermissionDenied"),
        "{sdk} AC-03 reader put: {r:?}"
    );

    // AC-01 + AC-05: TokenProvider starts with expired token, receives 401, transparently refreshes to writer token, and succeeds!
    let cfg = runner
        .call(
            "configure",
            json!({
                "base_url": base_url,
                "refresh_tokens": [expired_tok, writer_tok],
                "max_retries": 2
            }),
        )
        .await
        .expect("configure refresh");
    assert!(cfg.ok);
    let put_r = runner
        .call(
            "put",
            json!({ "key": ["ac", sdk, "k1"], "json": {"owner": sdk, "ok": true} }),
        )
        .await
        .expect("ac05 put");
    assert!(
        put_r.ok && put_r.attempts >= 2,
        "{sdk} AC-05 refresh put: {put_r:?}"
    );

    let get_r = runner
        .call("get", json!({ "key": ["ac", sdk, "k1"] }))
        .await
        .expect("ac01 get");
    assert!(
        get_r.ok && get_r.attempts == 1,
        "{sdk} AC-01 cached token reuse: {get_r:?}"
    );
    verify_ex02_oversized_doc(runner, sdk).await;
}

async fn verify_ex02_oversized_doc(runner: &mut StdioRunner, sdk: &str) {
    // EX-02: Oversized > 2 MiB document rejected client-side with LimitExceeded.
    let huge = "x".repeat(2 * 1024 * 1024 + 64);
    let big_r = runner
        .call(
            "put",
            json!({ "key": ["ac", sdk, "huge"], "json": {"blob": huge} }),
        )
        .await
        .expect("ex02 oversized put");
    assert!(
        !big_r.ok && big_r.error.as_ref().map(|e| e.kind.as_str()) == Some("LimitExceeded"),
        "{sdk} EX-02 oversized doc: {big_r:?}"
    );
}

#[tokio::test]
async fn cross_language_auth_and_limits_matrix_passes_for_all_installed_sdks() {
    let root = repo_root();
    let scratch = TempDir::new().expect("scratch tempdir");
    let specs = prepare_runners(&root, scratch.path());
    let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();

    let data_dir = TempDir::new().expect("node tempdir");
    let mut cfg = dev_config(
        "xlang-auth-1".to_owned(),
        "zone-a".to_owned(),
        data_dir.path(),
        true,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    node.context().set_auth(build_test_auth()).await;
    let http = node
        .start_http_gateway("127.0.0.1:0")
        .await
        .expect("start http gateway");
    let base_url = format!("http://{}", http.local_addr());
    let now = now_secs();

    for spec in &specs {
        let arg_refs: Vec<&str> = spec.args.iter().map(String::as_str).collect();
        let mut runner =
            StdioRunner::spawn(&spec.name, &spec.program, &arg_refs, spec.cwd.as_deref())
                .unwrap_or_else(|e| panic!("spawn '{}' failed: {e}", spec.name));
        verify_runner_auth_and_limits(&mut runner, &base_url, now, &spec.name).await;
        runner.close().await.expect("close runner");
    }

    http.shutdown().await;
    node.shutdown().await.expect("shutdown node");
    eprintln!("Cross-language OIDC/JWT AC-01..AC-05 + EX-02 matrix passed for: {names:?}");
}
