//! StrataDB engineering and substrate certification CLI.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_host::FilesystemObjectStore;
use strata_substrate::Redundancy;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
use uuid::Uuid;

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
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum AdapterKind {
    Memory,
    Filesystem,
    S3,
    S3Compatible,
    AzureBlob,
    Gcs,
}

#[derive(Debug, clap::Args)]
struct CheckSubstrateArgs {
    /// Object store adapter to certify.
    #[arg(long, value_enum)]
    adapter: AdapterKind,

    /// Root directory (required for `--adapter filesystem`).
    #[arg(long)]
    path: Option<PathBuf>,

    /// Bucket or container name (for cloud adapters).
    #[arg(long)]
    bucket: Option<String>,

    /// Region name (for `s3` and `s3-compatible`).
    #[arg(long)]
    region: Option<String>,

    /// Custom endpoint URL (for `s3-compatible` or local emulators).
    #[arg(long)]
    endpoint: Option<String>,

    /// Storage account name (for `azure-blob`).
    #[arg(long)]
    account: Option<String>,

    /// Allow plaintext HTTP for local emulators such as MinIO or Azurite.
    #[arg(long, default_value_t = false)]
    allow_http: bool,

    /// Run the full 64 MiB `OS11` SST-sized put check instead of the 1 MiB quick check.
    #[arg(long, default_value_t = false)]
    full_size: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Command::CheckSubstrate(args) => run_check_substrate(args).await,
    }
}

async fn run_check_substrate(args: CheckSubstrateArgs) -> Result<()> {
    let run_id = Uuid::new_v4().simple().to_string();
    let suite_cfg = if args.full_size {
        ObjectStoreSuiteConfig::full(&run_id)
    } else {
        let mut fast = ObjectStoreSuiteConfig::fast();
        fast.prefix = strata_substrate::ObjectPath::parse(format!("testkit/{run_id}"))?;
        fast
    };

    let report = match args.adapter {
        AdapterKind::Memory => {
            let store = Arc::new(MemoryObjectStore::default());
            run_object_store_suite(store, suite_cfg).await?
        }
        AdapterKind::Filesystem => {
            let Some(path) = args.path else {
                bail!("--path is required for --adapter filesystem");
            };
            let store = Arc::new(FilesystemObjectStore::open(path)?);
            run_object_store_suite(store, suite_cfg).await?
        }
        AdapterKind::S3 => {
            let cfg = CloudStoreConfig::S3 {
                bucket: req_arg(args.bucket, "--bucket")?,
                region: req_arg(args.region, "--region")?,
                redundancy: Redundancy::MultiZone,
            };
            let store = Arc::new(CloudObjectStore::from_config(&cfg)?);
            run_object_store_suite(store, suite_cfg).await?
        }
        AdapterKind::S3Compatible => {
            let cfg = CloudStoreConfig::S3Compatible {
                bucket: req_arg(args.bucket, "--bucket")?,
                endpoint: req_arg(args.endpoint, "--endpoint")?,
                region: args.region.unwrap_or_else(|| "us-east-1".to_owned()),
                allow_http: args.allow_http,
                redundancy: Redundancy::MultiZone,
            };
            let store = Arc::new(CloudObjectStore::from_config(&cfg)?);
            run_object_store_suite(store, suite_cfg).await?
        }
        AdapterKind::AzureBlob => {
            let cfg = CloudStoreConfig::AzureBlob {
                account: req_arg(args.account, "--account")?,
                container: req_arg(args.bucket, "--bucket")?,
                endpoint: args.endpoint,
                redundancy: Redundancy::MultiZone,
            };
            let store = Arc::new(CloudObjectStore::from_config(&cfg)?);
            run_object_store_suite(store, suite_cfg).await?
        }
        AdapterKind::Gcs => {
            let cfg = CloudStoreConfig::Gcs {
                bucket: req_arg(args.bucket, "--bucket")?,
                redundancy: Redundancy::MultiZone,
            };
            let store = Arc::new(CloudObjectStore::from_config(&cfg)?);
            run_object_store_suite(store, suite_cfg).await?
        }
    };

    println!("Substrate certified ({:?}): {report}", args.adapter);
    Ok(())
}

fn req_arg(val: Option<String>, flag: &str) -> Result<String> {
    val.ok_or_else(|| anyhow::anyhow!("{flag} is required for this adapter"))
}
