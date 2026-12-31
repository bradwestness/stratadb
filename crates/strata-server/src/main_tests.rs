use strata_server::boot_node;
use strata_substrate::{DurabilityClass, LogDevice};
use tempfile::TempDir;

use super::*;

fn empty_start_args() -> StartArgs {
    StartArgs {
        config: None,
        store_url: None,
        node_id: None,
        zone: None,
        multi_zone: false,
        profile: CliTierProfile::Object,
        log_dir: None,
        log_adapter: None,
        listen_addr: None,
        http_addr: None,
        advertise_addr: None,
        peers: Vec::new(),
        partition_id: None,
        dr_role: None,
        active_region_endpoint: None,
    }
}

#[test]
fn journal_path_override_keeps_the_configured_adapter_by_default() {
    let dir = TempDir::new().unwrap();
    let config_path = dir.path().join("node.toml");
    let log_path = dir.path().join("volume").join("journal");
    let mut cfg = dev_config("node-a".into(), "local".into(), dir.path(), false);
    cfg.substrate.log.as_mut().unwrap().adapter = LogAdapterKind::SharedVolumeFile;
    std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();

    let resolve = |extra_flags: &[&str]| {
        let args = Cli::try_parse_from(
            [
                "strata-node",
                "start",
                "--config",
                config_path.to_str().unwrap(),
                "--store-url",
                "memory://",
                "--log-dir",
                log_path.to_str().unwrap(),
            ]
            .into_iter()
            .chain(extra_flags.iter().copied()),
        )
        .unwrap();
        let Command::Start(args) = args.command else {
            panic!("expected the start command");
        };
        resolve_start_config(args).unwrap().substrate.log.unwrap()
    };

    let path_only = resolve(&[]);
    assert_eq!(path_only.path, log_path);
    assert_eq!(path_only.adapter, LogAdapterKind::SharedVolumeFile);
    let explicit = resolve(&["--log-adapter", "shared-local-file"]);
    assert_eq!(explicit.path, log_path);
    assert_eq!(explicit.adapter, LogAdapterKind::SharedLocalFile);

    cfg.substrate.log = None;
    std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();
    let fallback = resolve(&[]);
    assert_eq!(fallback.path, log_path);
    assert_eq!(fallback.adapter, LogAdapterKind::LocalFile);
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[test]
fn dev_mode_boots_against_local_directory() {
    let dir = TempDir::new().expect("tempdir");
    let cfg = dev_config("dev-test".to_owned(), "local".to_owned(), dir.path(), false);
    let node = boot_node(&cfg).expect("dev node boots");
    assert_eq!(node.config().node_id, "dev-test");
    assert_eq!(node.config().default_profile, TierProfile::Full);
    assert_eq!(
        node.env().log_device().expect("log device").durability(),
        DurabilityClass::Node
    );
}

#[test]
fn protected_archive_rejects_a_different_primary_store_override() {
    let dir = TempDir::new().expect("tempdir");
    let config_path = dir.path().join("node.toml");
    let mut cfg = dev_config("node-a".into(), "local".into(), dir.path(), false);
    let protection = r#"generation = 1
retention_classes = ["standard"]"#;
    cfg.network.protected_archive = Some(toml::from_str(protection).unwrap());
    std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();

    let original = dir.path().join("store");
    let replacement = dir.path().join("replacement");
    let resolve = |path: &std::path::Path| {
        let mut args = empty_start_args();
        args.config = Some(config_path.clone());
        args.store_url = Some(url::Url::from_file_path(path).unwrap().to_string());
        resolve_start_config(args)
    };
    assert!(
        resolve(&original)
            .unwrap()
            .network
            .protected_archive
            .is_some()
    );
    let error = resolve(&replacement).unwrap_err();
    assert!(error.to_string().contains("network.protected_archive"));

    cfg.network.protected_archive = None;
    std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();
    let resolved = resolve(&replacement).unwrap();
    assert!(matches!(resolved.substrate.primary,
        strata_server::PrimaryStoreConfig::Filesystem(store) if store.path == replacement
    ));
}

#[test]
fn protected_archive_rejects_a_different_partition_override() {
    let dir = TempDir::new().expect("tempdir");
    let config_path = dir.path().join("node.toml");
    let mut cfg = dev_config("node-a".into(), "local".into(), dir.path(), false);
    cfg.network.partition_id = "orders".to_owned();
    cfg.network.protected_archive =
        Some(toml::from_str("generation = 1\nretention_classes = [\"standard\"]").unwrap());
    std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();

    let resolve = |partition: &str| {
        let mut args = empty_start_args();
        args.config = Some(config_path.clone());
        args.partition_id = Some(partition.to_owned());
        resolve_start_config(args)
    };
    let matching = resolve("orders").unwrap();
    assert_eq!(matching.network.partition_id, "orders");
    assert!(matching.network.protected_archive.is_some());
    let error = resolve("p0").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("must match network.partition_id")
    );

    cfg.network.protected_archive = None;
    std::fs::write(&config_path, toml::to_string(&cfg).unwrap()).unwrap();
    assert_eq!(resolve("p0").unwrap().network.partition_id, "p0");
}

#[test]
fn dev_mode_boots_in_memory() {
    let dir = TempDir::new().expect("tempdir");
    let mem_cfg = dev_config("dev-mem".to_owned(), "local".to_owned(), dir.path(), true);
    let mem_node = boot_node(&mem_cfg).expect("in-memory dev node boots");
    assert_eq!(
        mem_node
            .env()
            .log_device()
            .expect("mem log device")
            .durability(),
        DurabilityClass::Process
    );
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[test]
fn start_from_store_url_boots_without_toml() {
    let dir = TempDir::new().expect("tempdir");
    let mut args = empty_start_args();
    args.store_url = Some(format!("file://{}", dir.path().display()));
    args.node_id = Some("url-node".to_owned());
    args.zone = Some("z1".to_owned());
    args.peers = vec!["peer-2=127.0.0.1:7102".to_owned()];

    let cfg = resolve_start_config(args).expect("resolve config");
    let node = boot_node(&cfg).expect("node boots from URL");
    assert_eq!(node.config().node_id, "url-node");
    assert_eq!(
        node.env().transport().peer_addr("peer-2").as_deref(),
        Some("http://127.0.0.1:7102")
    );
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[test]
fn full_profile_boots_with_formatted_journal_and_rejects_missing_log() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    let journal_dir = dir.path().join("journal");

    let mut args = empty_start_args();
    args.store_url = Some(format!("file://{}", store_dir.display()));
    args.node_id = Some("full-node".to_owned());
    args.zone = Some("z1".to_owned());
    args.profile = CliTierProfile::Full;
    args.log_dir = Some(journal_dir);
    args.log_adapter = Some(CliLogAdapter::VolumeFile);

    let cfg = resolve_start_config(args).expect("resolve config");
    let node = boot_node(&cfg).expect("full profile boots with volume journal");
    let log = node.env().log_device().expect("log device attached");
    assert_eq!(log.durability(), DurabilityClass::Volume);

    // Without --log-dir, full profile must fail startup cleanly.
    let mut missing_args = empty_start_args();
    missing_args.store_url = Some(format!("file://{}", store_dir.display()));
    missing_args.node_id = Some("full-node-no-log".to_owned());
    missing_args.zone = Some("z1".to_owned());
    missing_args.profile = CliTierProfile::Full;
    let missing_cfg = resolve_start_config(missing_args).expect("resolve config");
    assert!(boot_node(&missing_cfg).is_err());
}

#[test]
fn web_ui_cli_flag_parses_all_modes() {
    for (flag, expected) in [
        ("observability", WebUiMode::Observability),
        ("read-only", WebUiMode::ReadOnly),
        ("full", WebUiMode::Full),
        ("disabled", WebUiMode::Disabled),
    ] {
        let cli = Cli::try_parse_from(["strata-node", "--web-ui", flag, "dev"]).unwrap();
        assert_eq!(cli.web_ui, Some(expected));
    }
}
