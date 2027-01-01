//! StrataDB operator CLI (`check-substrate`, `init`, `local`, `inspect`, `dr`, and admin ops).

mod admin;
mod admin_catalog;
mod dr;
mod export;
mod export_fs;
mod inspect;
mod local;
mod rpc_client;
mod schema_file;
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
    #[command(flatten)]
    auth: rpc_client::ConnectionAuthArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Certifies an object store adapter against the StrataDB OS1–OS11 capability contract.
    CheckSubstrate(CheckSubstrateArgs),
    /// Certifies a store, writes the initial cluster generation marker, and generates `strata.toml`.
    Init(InitArgs),
    /// Generates local multi-node cluster configs and manifests (`local up/status/down`).
    Local(local::LocalArgs),
    /// JSON-lines (`NDJSON`) health, document, scan, and key-encoding inspector.
    Inspect(inspect::InspectArgs),
    /// Cross-region DR status, freeze, promote, and planned RPO-0 switchover orchestration.
    Dr(dr::DrArgs),
    /// Marks a node as draining (or resumes normal placement) with an audit record.
    Drain(admin::DrainArgs),
    /// Reads or updates the cluster rolling-upgrade automation gate.
    UpgradeGate(admin::UpgradeGateArgs),
    /// Verifies head, manifest, and SST SHA-256 integrity for a partition.
    Scrub(admin::ScrubArgs),
    /// Restores documents up to a point-in-time microsecond timestamp (`RestoreToPoint`).
    RestoreToPoint(admin::RestoreToPointArgs),
    /// Cold-restores cluster artifacts from a secondary DR object store (`RestoreCluster`).
    RestoreCluster(admin::RestoreClusterArgs),
    /// Break-glass operator partition head epoch bump and ownership transfer (`UnsafeRecover`).
    UnsafeRecover(admin::UnsafeRecoverArgs),
    /// Triggers a live metadata-only partition split (`SplitPartition`).
    Split(admin::SplitArgs),
    /// Declarative schema-as-code plan and apply (`schema apply`).
    Schema(admin_catalog::SchemaArgs),
    /// Keyspace lifecycle administration (`keyspace list|describe|drop|undrop`).
    Keyspace(admin_catalog::KeyspaceArgs),
    /// Consumer-group administration (`consumer list|drop`).
    Consumer(admin_catalog::ConsumerArgs),
    /// Zero-egress Apache Parquet / Apache Iceberg v2 lakehouse exporter (`export`).
    Export(export::ExportArgs),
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
    let auth = cli.auth;
    match cli.command {
        Command::CheckSubstrate(args) => run_check_substrate(args).await,
        Command::Init(args) => run_init(args).await,
        Command::Local(args) => local::run_local(args),
        Command::Inspect(args) => inspect::run_inspect(args, &auth).await,
        Command::Dr(args) => dr::run_dr(args, &auth).await,
        Command::Export(args) => export::run_export(args, &auth).await,
        other => dispatch_admin_command(other, &auth).await,
    }
}

async fn dispatch_admin_command(cmd: Command, auth: &rpc_client::ConnectionAuthArgs) -> Result<()> {
    match cmd {
        Command::Drain(args) => admin::run_drain(args, auth).await,
        Command::UpgradeGate(args) => admin::run_upgrade_gate(args, auth).await,
        Command::Scrub(args) => admin::run_scrub(args, auth).await,
        Command::RestoreToPoint(args) => admin::run_restore_to_point(args, auth).await,
        Command::RestoreCluster(args) => admin::run_restore_cluster(args, auth).await,
        Command::UnsafeRecover(args) => admin::run_unsafe_recover(args, auth).await,
        Command::Split(args) => admin::run_split(args, auth).await,
        Command::Schema(args) => admin_catalog::run_schema(args, auth).await,
        Command::Keyspace(args) => admin_catalog::run_keyspace(args, auth).await,
        Command::Consumer(args) => admin_catalog::run_consumer(args, auth).await,
        _ => unreachable!("handled in main"),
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
#[path = "main_tests.rs"]
mod tests;
