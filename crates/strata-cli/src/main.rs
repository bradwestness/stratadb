//! StrataDB operator CLI (`check-substrate` and `init`).

mod target;

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Result, bail};
use bytes::Bytes;
use clap::{Parser, Subcommand, ValueEnum};
use strata_cloud::CloudObjectStore;
use strata_host::FilesystemObjectStore;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::testkit::{ObjectStoreSuiteConfig, SuiteReport, run_object_store_suite};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};
use uuid::Uuid;

use crate::target::{
    StoreTarget, render_init_config, resolve_check_target, validate_output_path,
    write_config_atomically,
};

#[derive(Debug, Parser)]
#[command(name = "strata-cli", about = "StrataDB operator and substrate tool")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Certifies an object store adapter against the StrataDB OS1–OS11 capability contract.
    CheckSubstrate(CheckSubstrateArgs),
    /// Certifies a store, writes the initial cluster generation marker, and generates `strata.toml`.
    Init(InitArgs),
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub(crate) enum AdapterKind {
    Memory,
    Filesystem,
    S3,
    S3Compatible,
    AzureBlob,
    Gcs,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub(crate) enum ProfileArg {
    Object,
    MemoryObject,
    Full,
}

impl ProfileArg {
    pub(crate) const fn as_toml_str(self) -> &'static str {
        match self {
            Self::Object => "object",
            Self::MemoryObject => "memory-object",
            Self::Full => "full",
        }
    }
}

#[derive(Debug, clap::Args)]
pub(crate) struct CheckSubstrateArgs {
    /// Storage URL (`file://`, `memory://`, `s3://`, `gs://`, `az://`).
    /// Falls back to `STRATA_STORE_URL` when neither `--store` nor `--adapter` is given.
    #[arg(
        long,
        conflicts_with_all = [
            "adapter",
            "path",
            "bucket",
            "region",
            "endpoint",
            "account",
            "allow_http"
        ]
    )]
    pub(crate) store: Option<String>,

    /// Explicit adapter name (alternative to `--store`; takes precedence over `STRATA_STORE_URL`).
    #[arg(long, value_enum)]
    pub(crate) adapter: Option<AdapterKind>,

    /// Root directory (for `--adapter filesystem`).
    #[arg(long)]
    pub(crate) path: Option<PathBuf>,

    /// Bucket or container name (for explicit cloud adapter flags).
    #[arg(long)]
    pub(crate) bucket: Option<String>,

    /// Region name (for `s3` and `s3-compatible`).
    #[arg(long)]
    pub(crate) region: Option<String>,

    /// Custom endpoint URL (for `s3-compatible` or local emulators).
    #[arg(long)]
    pub(crate) endpoint: Option<String>,

    /// Storage account name (for `azure-blob`).
    #[arg(long)]
    pub(crate) account: Option<String>,

    /// Allow plaintext HTTP for local emulators such as MinIO or Azurite.
    #[arg(long, default_value_t = false)]
    pub(crate) allow_http: bool,

    /// Run the full 64 MiB `OS11` SST-sized put check instead of the 1 MiB quick check.
    #[arg(long, default_value_t = false)]
    pub(crate) full_size: bool,
}

#[derive(Debug, clap::Args)]
pub(crate) struct InitArgs {
    /// Storage URL (`file://`, `memory://`, `s3://`, `gs://`, `az://`).
    #[arg(long, env = "STRATA_STORE_URL")]
    pub(crate) store: String,

    /// Output path for the generated `strata.toml`.
    #[arg(long, default_value = "strata.toml")]
    pub(crate) output: PathBuf,

    /// Initial node identifier placed in the generated config.
    #[arg(long, default_value = "node-1")]
    pub(crate) node_id: String,

    /// Initial availability zone label.
    #[arg(long, default_value = "zone-1")]
    pub(crate) zone: String,

    /// Mark the generated config as a multi-zone cluster (`OS12`).
    #[arg(long, default_value_t = false)]
    pub(crate) multi_zone: bool,

    /// Default storage tier profile.
    #[arg(long, value_enum, default_value = "object")]
    pub(crate) profile: ProfileArg,

    /// Run the full 64 MiB `OS11` SST-sized put check during certification.
    #[arg(long, default_value_t = false)]
    pub(crate) full_size: bool,

    /// Overwrite an existing output config file instead of failing.
    #[arg(long, default_value_t = false)]
    pub(crate) force: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::CheckSubstrate(args) => run_check_substrate(args).await,
        Command::Init(args) => run_init(args).await,
    }
}

fn suite_config(full_size: bool) -> Result<ObjectStoreSuiteConfig> {
    let run_id = Uuid::new_v4().simple().to_string();
    if full_size {
        Ok(ObjectStoreSuiteConfig::full(&run_id))
    } else {
        let mut fast = ObjectStoreSuiteConfig::fast();
        fast.prefix = ObjectPath::parse(format!("testkit/{run_id}"))?;
        Ok(fast)
    }
}

async fn certify_target(target: &StoreTarget, full_size: bool) -> Result<SuiteReport> {
    let cfg = suite_config(full_size)?;
    match target {
        StoreTarget::Memory(redundancy) => {
            let store = Arc::new(MemoryObjectStore::new(*redundancy));
            Ok(run_object_store_suite(store, cfg).await?)
        }
        StoreTarget::Filesystem(path) => {
            let store = Arc::new(FilesystemObjectStore::open(path)?);
            Ok(run_object_store_suite(store, cfg).await?)
        }
        StoreTarget::Cloud(cloud_cfg) => {
            let store = Arc::new(CloudObjectStore::from_config(cloud_cfg)?);
            Ok(run_object_store_suite(store, cfg).await?)
        }
    }
}

async fn write_generation_marker(target: &StoreTarget) -> Result<bool> {
    let path = ObjectPath::parse("cluster/generation.json")?;
    let payload = Bytes::from(format!(
        "{{\"generation\":1,\"cluster_id\":\"{}\"}}\n",
        Uuid::new_v4()
    ));

    let res = match target {
        StoreTarget::Memory(redundancy) => {
            MemoryObjectStore::new(*redundancy)
                .put(&path, payload, PutMode::Create)
                .await
        }
        StoreTarget::Filesystem(dir) => {
            FilesystemObjectStore::open(dir)?
                .put(&path, payload, PutMode::Create)
                .await
        }
        StoreTarget::Cloud(cloud_cfg) => {
            CloudObjectStore::from_config(cloud_cfg)?
                .put(&path, payload, PutMode::Create)
                .await
        }
    };

    match res {
        Ok(_) => Ok(true),
        Err(StoreError::AlreadyExists(_)) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

async fn run_check_substrate(args: CheckSubstrateArgs) -> Result<()> {
    let env_store = std::env::var("STRATA_STORE_URL").ok();
    let target = resolve_check_target(&args, env_store.as_deref())?;
    let report = certify_target(&target, args.full_size).await?;
    println!("Substrate certified ({}): {report}", target.label());
    Ok(())
}

async fn run_init(args: InitArgs) -> Result<()> {
    let target = StoreTarget::from_url(&args.store)?;
    if args.multi_zone && target.redundancy() != Redundancy::MultiZone {
        bail!(
            "OS12 violation: --multi-zone requires a multi-zone primary object store, got single-zone ({})",
            target.label()
        );
    }
    validate_output_path(&args.output, args.force)?;
    let rendered = render_init_config(&args, &target)?;

    let report = certify_target(&target, args.full_size).await?;
    println!("1. Substrate certified ({}): {report}", target.label());

    let created = write_generation_marker(&target).await?;
    if created {
        println!("2. Created cluster generation marker (cluster/generation.json).");
    } else {
        println!("2. Existing cluster generation marker found; keeping existing generation.");
    }

    write_config_atomically(&args.output, &rendered, args.force)?;
    println!(
        "3. Wrote config to {}. Start node with: strata-node start --config {}",
        args.output.display(),
        args.output.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use strata_cloud::CloudStoreConfig;
    use tempfile::TempDir;

    use super::*;

    fn parse_check_args(tokens: &[&str]) -> Result<CheckSubstrateArgs, clap::Error> {
        let cli = Cli::try_parse_from(tokens)?;
        match cli.command {
            Command::CheckSubstrate(parsed) => Ok(parsed),
            Command::Init(_) => panic!("expected CheckSubstrate"),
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
        let created_again =
            write_generation_marker(&StoreTarget::from_url(&store_url).expect("url"))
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
        assert!(
            resolve_check_target(&stray_flag, Some("s3://prod-bucket?region=us-west-2")).is_err()
        );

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
    }
}
