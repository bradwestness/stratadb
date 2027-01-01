use strata_cloud::CloudStoreConfig;
use tempfile::TempDir;

use super::*;

fn parse_check_args(tokens: &[&str]) -> Result<CheckSubstrateArgs, clap::Error> {
    let cli = Cli::try_parse_from(tokens)?;
    match cli.command {
        Command::CheckSubstrate(parsed) => Ok(parsed),
        _ => panic!("expected CheckSubstrate"),
    }
}

#[tokio::test]
async fn init_certifies_store_creates_generation_and_writes_valid_toml() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    let cfg_path = dir.path().join("strata.toml");
    let store_url = format!("file://{}", store_dir.display());

    let args = InitArgs {
        store: store_url.clone(),
        output: cfg_path.clone(),
        node_id: "node-a".to_owned(),
        zone: "zone-1".to_owned(),
        multi_zone: false,
        profile: ProfileArg::Object,
        full_size: false,
        force: false,
    };
    run_init(args).await.expect("first init succeeds");

    let rendered = std::fs::read_to_string(&cfg_path).expect("read generated toml");
    assert!(rendered.contains("adapter = \"filesystem\""));
    assert!(rendered.contains("node_id = \"node-a\""));

    // Re-running init without --force must refuse to clobber existing strata.toml.
    std::fs::write(&cfg_path, "# operator custom config\n").expect("edit config");
    let re_init = InitArgs {
        store: store_url.clone(),
        output: cfg_path.clone(),
        node_id: "node-b".to_owned(),
        zone: "zone-1".to_owned(),
        multi_zone: false,
        profile: ProfileArg::Object,
        full_size: false,
        force: false,
    };
    assert!(run_init(re_init).await.is_err());
    assert_eq!(
        std::fs::read_to_string(&cfg_path).expect("config preserved"),
        "# operator custom config\n"
    );

    // Passing --force overwrites atomically and leaves no temp files behind.
    let force_init = InitArgs {
        store: store_url.clone(),
        output: cfg_path.clone(),
        node_id: "node-b".to_owned(),
        zone: "zone-1".to_owned(),
        multi_zone: false,
        profile: ProfileArg::Object,
        full_size: false,
        force: true,
    };
    run_init(force_init).await.expect("force init succeeds");
    let overwritten = std::fs::read_to_string(&cfg_path).expect("read overwritten");
    assert!(overwritten.contains("node_id = \"node-b\""));
    let leftover_tmps: Vec<_> = std::fs::read_dir(dir.path())
        .expect("read_dir")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "leftover tmp files: {leftover_tmps:?}"
    );

    // Running generation marker check a second time preserves the existing generation cleanly.
    let created_again = write_generation_marker(&StoreTarget::from_url(&store_url).expect("url"))
        .await
        .expect("second marker check");
    assert!(!created_again);
}

#[tokio::test]
async fn init_rejects_os12_violation_before_mutating_store() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    let cfg_path = dir.path().join("strata.toml");
    let store_url = format!("file://{}", store_dir.display());

    let args = InitArgs {
        store: store_url,
        output: cfg_path.clone(),
        node_id: "node-a".to_owned(),
        zone: "zone-1".to_owned(),
        multi_zone: true,
        profile: ProfileArg::Object,
        full_size: false,
        force: false,
    };
    let err = run_init(args)
        .await
        .expect_err("multi-zone on single-zone filesystem store must fail");
    assert!(err.to_string().contains("OS12"), "unexpected error: {err}");
    assert!(
        !store_dir.exists(),
        "store must not be mutated before OS12 check"
    );
    assert!(
        !cfg_path.exists(),
        "config must not be written on OS12 failure"
    );

    // Single-zone cloud store with --multi-zone also fails upfront before any network I/O.
    let cloud_args = InitArgs {
        store: "s3://onezone-bucket?region=us-east-1&redundancy=single-zone".to_owned(),
        output: cfg_path.clone(),
        node_id: "node-a".to_owned(),
        zone: "zone-1".to_owned(),
        multi_zone: true,
        profile: ProfileArg::Object,
        full_size: false,
        force: false,
    };
    let err = run_init(cloud_args)
        .await
        .expect_err("multi-zone on single-zone cloud store must fail");
    assert!(err.to_string().contains("OS12"), "unexpected error: {err}");
    assert!(!cfg_path.exists());
}

#[test]
fn check_substrate_explicit_adapter_overrides_env_and_rejects_conflicts() {
    // Explicit --adapter takes precedence over ambient STRATA_STORE_URL.
    let args = parse_check_args(&[
        "strata-cli",
        "check-substrate",
        "--adapter",
        "filesystem",
        "--path",
        "/tmp/local-test",
    ])
    .expect("parse adapter flags");
    let target = resolve_check_target(&args, Some("s3://prod-bucket?region=us-west-2"))
        .expect("resolve adapter");
    assert_eq!(
        target,
        StoreTarget::Filesystem(PathBuf::from("/tmp/local-test"))
    );

    // Ambient STRATA_STORE_URL is used only when neither --store nor --adapter is passed.
    let env_only = parse_check_args(&["strata-cli", "check-substrate"]).expect("parse empty");
    let target = resolve_check_target(&env_only, Some("s3://prod-bucket?region=us-west-2"))
        .expect("resolve env");
    assert_eq!(
        target,
        StoreTarget::Cloud(CloudStoreConfig::S3 {
            bucket: "prod-bucket".to_owned(),
            region: "us-west-2".to_owned(),
            redundancy: Redundancy::MultiZone,
        })
    );

    // Adapter-only flags without --adapter must not silently fall back to STRATA_STORE_URL.
    let stray_flag =
        parse_check_args(&["strata-cli", "check-substrate", "--path", "/tmp/local-test"])
            .expect("parse stray path");
    assert!(resolve_check_target(&stray_flag, Some("s3://prod-bucket?region=us-west-2")).is_err());

    // Explicit --store + --adapter is rejected by clap.
    assert!(
        parse_check_args(&[
            "strata-cli",
            "check-substrate",
            "--store",
            "memory://local",
            "--adapter",
            "filesystem",
            "--path",
            "/tmp/local-test",
        ])
        .is_err()
    );

    // Unsupported flags per adapter (e.g. --endpoint/--allow-http on --adapter s3) are rejected.
    let bad_s3 = parse_check_args(&[
        "strata-cli",
        "check-substrate",
        "--adapter",
        "s3",
        "--bucket",
        "b",
        "--region",
        "us-east-1",
        "--endpoint",
        "http://127.0.0.1:9000",
        "--allow-http",
    ])
    .expect("parse s3 with endpoint");
    assert!(resolve_check_target(&bad_s3, None).is_err());

    // GCS accepts --endpoint + --allow-http for local emulators, and rejects --allow-http alone.
    let gcs_emu = parse_check_args(&[
        "strata-cli",
        "check-substrate",
        "--adapter",
        "gcs",
        "--bucket",
        "strata-test",
        "--endpoint",
        "http://127.0.0.1:4443",
        "--allow-http",
    ])
    .expect("parse gcs with endpoint");
    assert_eq!(
        resolve_check_target(&gcs_emu, None).expect("resolve gcs emulator"),
        StoreTarget::Cloud(CloudStoreConfig::Gcs {
            bucket: "strata-test".to_owned(),
            endpoint: Some("http://127.0.0.1:4443".to_owned()),
            allow_http: true,
            redundancy: Redundancy::MultiZone,
        })
    );
    let bad_gcs = parse_check_args(&[
        "strata-cli",
        "check-substrate",
        "--adapter",
        "gcs",
        "--bucket",
        "strata-test",
        "--allow-http",
    ])
    .expect("parse gcs allow_http without endpoint");
    assert!(resolve_check_target(&bad_gcs, None).is_err());
}

#[test]
#[allow(clippy::too_many_lines)]
fn parses_global_auth_tls_flags_and_all_admin_subcommands() {
    let drain = Cli::try_parse_from([
        "strata-cli",
        "--bearer-token",
        "tok-123",
        "--ca-cert",
        "/tmp/ca.pem",
        "--client-cert",
        "/tmp/cli.pem",
        "--client-key",
        "/tmp/cli.key",
        "--tls-domain",
        "localhost",
        "drain",
        "node-1",
        "--endpoint",
        "https://127.0.0.1:7000",
        "--reason",
        "maintenance",
    ])
    .expect("parse drain with auth/tls");
    assert_eq!(drain.auth.bearer_token.as_deref(), Some("tok-123"));
    assert_eq!(drain.auth.tls_domain.as_deref(), Some("localhost"));
    assert!(matches!(drain.command, Command::Drain(_)));

    let cmds: &[&[&str]] = &[
        &["strata-cli", "drain"],
        &["strata-cli", "upgrade-gate", "get"],
        &[
            "strata-cli",
            "upgrade-gate",
            "set",
            "--paused=true",
            "--target-version",
            "1.0.0",
        ],
        &["strata-cli", "upgrade-gate", "set", "--paused=false"],
        &[
            "strata-cli",
            "dr",
            "freeze",
            "--reason",
            "emergency",
            "--flush-mirror=false",
        ],
        &["strata-cli", "scrub", "--partition-id", "p0"],
        &[
            "strata-cli",
            "restore-to-point",
            "--target-timestamp-us",
            "1700000000000000",
        ],
        &["strata-cli", "restore-cluster", "--dry-run"],
        &[
            "strata-cli",
            "unsafe-recover",
            "--partition-id",
            "p0",
            "--new-owner",
            "node-2",
            "--reason",
            "disk loss",
        ],
        &[
            "strata-cli",
            "split",
            "--keyspace",
            "default/orders",
            "--partition-id",
            "p0",
            "--left-child-id",
            "p1",
            "--right-child-id",
            "p2",
        ],
        &[
            "strata-cli",
            "schema",
            "apply",
            "--file",
            "schema.json",
            "--dry-run",
        ],
        &["strata-cli", "keyspace", "list", "--namespace", "default"],
        &[
            "strata-cli",
            "keyspace",
            "describe",
            "--keyspace",
            "default/orders",
        ],
        &[
            "strata-cli",
            "keyspace",
            "drop",
            "--keyspace",
            "default/orders",
        ],
        &[
            "strata-cli",
            "keyspace",
            "undrop",
            "--keyspace",
            "default/orders",
        ],
        &[
            "strata-cli",
            "consumer",
            "list",
            "--keyspace",
            "default/orders",
        ],
        &[
            "strata-cli",
            "consumer",
            "drop",
            "--keyspace",
            "default/orders",
            "--consumer-group",
            "workers",
            "--force",
        ],
    ];
    for argv in cmds {
        Cli::try_parse_from(*argv).unwrap_or_else(|e| panic!("failed to parse {argv:?}: {e}"));
    }

    // Omitting --paused on upgrade-gate set must fail closed instead of silently unpausing.
    assert!(
        Cli::try_parse_from(["strata-cli", "upgrade-gate", "set", "--reason", "oops"]).is_err()
    );

    // Unknown fields in declarative schema JSON must be rejected.
    let bad_schema = r#"{"namespace":"default","keyspaces":[{"name":"orders","ttl_seconds":60}]}"#;
    assert!(serde_json::from_str::<crate::schema_file::SchemaFile>(bad_schema).is_err());
}
