//! StrataDB operator CLI (`check-substrate` and `init`).

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_host::FilesystemObjectStore;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::testkit::{ObjectStoreSuiteConfig, SuiteReport, run_object_store_suite};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};
use url::Url;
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
    /// Certifies a store, writes the initial cluster generation marker, and generates `strata.toml`.
    Init(InitArgs),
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

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ProfileArg {
    Object,
    MemoryObject,
    Full,
}

impl ProfileArg {
    const fn as_toml_str(self) -> &'static str {
        match self {
            Self::Object => "object",
            Self::MemoryObject => "memory-object",
            Self::Full => "full",
        }
    }
}

#[derive(Debug, clap::Args)]
struct CheckSubstrateArgs {
    /// Storage URL (`file://`, `memory://`, `s3://`, `gs://`, `az://`).
    #[arg(long, env = "STRATA_STORE_URL")]
    store: Option<String>,

    /// Explicit adapter name (alternative to `--store`).
    #[arg(long, value_enum)]
    adapter: Option<AdapterKind>,

    /// Root directory (for `--adapter filesystem`).
    #[arg(long)]
    path: Option<PathBuf>,

    /// Bucket or container name (for explicit cloud adapter flags).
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

#[derive(Debug, clap::Args)]
struct InitArgs {
    /// Storage URL (`file://`, `memory://`, `s3://`, `gs://`, `az://`).
    #[arg(long, env = "STRATA_STORE_URL")]
    store: String,

    /// Output path for the generated `strata.toml`.
    #[arg(long, default_value = "strata.toml")]
    output: PathBuf,

    /// Initial node identifier placed in the generated config.
    #[arg(long, default_value = "node-1")]
    node_id: String,

    /// Initial availability zone label.
    #[arg(long, default_value = "zone-1")]
    zone: String,

    /// Mark the generated config as a multi-zone cluster (`OS12`).
    #[arg(long, default_value_t = false)]
    multi_zone: bool,

    /// Default storage tier profile.
    #[arg(long, value_enum, default_value = "object")]
    profile: ProfileArg,

    /// Run the full 64 MiB `OS11` SST-sized put check during certification.
    #[arg(long, default_value_t = false)]
    full_size: bool,
}

enum StoreTarget {
    Memory(Redundancy),
    Filesystem(PathBuf),
    Cloud(CloudStoreConfig),
}

impl StoreTarget {
    fn from_url(raw: &str) -> Result<Self> {
        let parsed = Url::parse(raw).with_context(|| format!("invalid store URL {raw:?}"))?;
        match parsed.scheme() {
            "file" => {
                let path = parsed
                    .to_file_path()
                    .map_err(|()| anyhow::anyhow!("invalid file:// URL {raw:?}"))?;
                Ok(Self::Filesystem(path))
            }
            "memory" => {
                let redundancy = parsed
                    .query_pairs()
                    .find(|(k, _)| k == "redundancy")
                    .map(|(_, v)| match v.as_ref() {
                        "multi-zone" => Ok(Redundancy::MultiZone),
                        "single-zone" => Ok(Redundancy::SingleZone),
                        other => bail!("invalid redundancy {other:?}"),
                    })
                    .transpose()?
                    .unwrap_or(Redundancy::SingleZone);
                Ok(Self::Memory(redundancy))
            }
            _ => Ok(Self::Cloud(CloudStoreConfig::from_url(raw)?)),
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Memory(_) => "memory",
            Self::Filesystem(_) => "filesystem",
            Self::Cloud(CloudStoreConfig::S3 { .. }) => "s3",
            Self::Cloud(CloudStoreConfig::S3Compatible { .. }) => "s3-compatible",
            Self::Cloud(CloudStoreConfig::AzureBlob { .. }) => "azure-blob",
            Self::Cloud(CloudStoreConfig::Gcs { .. }) => "gcs",
        }
    }
}

#[derive(Serialize)]
struct GeneratedConfig<'a> {
    node: GeneratedNode<'a>,
    substrate: GeneratedSubstrate<'a>,
}

#[derive(Serialize)]
struct GeneratedNode<'a> {
    node_id: &'a str,
    zone: &'a str,
    multi_zone: bool,
    default_profile: &'a str,
}

#[derive(Serialize)]
struct GeneratedSubstrate<'a> {
    primary: GeneratedPrimary<'a>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum GeneratedPrimary<'a> {
    Filesystem {
        adapter: &'static str,
        path: &'a PathBuf,
    },
    Memory {
        adapter: &'static str,
        redundancy: Redundancy,
    },
    Cloud(&'a CloudStoreConfig),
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
    let target = resolve_check_target(&args)?;
    let report = certify_target(&target, args.full_size).await?;
    println!("Substrate certified ({}): {report}", target.label());
    Ok(())
}

fn resolve_check_target(args: &CheckSubstrateArgs) -> Result<StoreTarget> {
    if let Some(url) = args.store.as_deref() {
        return StoreTarget::from_url(url);
    }
    let Some(kind) = args.adapter else {
        bail!("provide either --store <URL> (or STRATA_STORE_URL) or --adapter <name>");
    };
    match kind {
        AdapterKind::Memory => Ok(StoreTarget::Memory(Redundancy::MultiZone)),
        AdapterKind::Filesystem => {
            let path = args
                .path
                .clone()
                .ok_or_else(|| anyhow::anyhow!("--path is required for --adapter filesystem"))?;
            Ok(StoreTarget::Filesystem(path))
        }
        AdapterKind::S3 => Ok(StoreTarget::Cloud(CloudStoreConfig::S3 {
            bucket: req_arg(args.bucket.clone(), "--bucket")?,
            region: req_arg(args.region.clone(), "--region")?,
            redundancy: Redundancy::MultiZone,
        })),
        AdapterKind::S3Compatible => Ok(StoreTarget::Cloud(CloudStoreConfig::S3Compatible {
            bucket: req_arg(args.bucket.clone(), "--bucket")?,
            endpoint: req_arg(args.endpoint.clone(), "--endpoint")?,
            region: args
                .region
                .clone()
                .unwrap_or_else(|| "us-east-1".to_owned()),
            allow_http: args.allow_http,
            redundancy: Redundancy::MultiZone,
        })),
        AdapterKind::AzureBlob => Ok(StoreTarget::Cloud(CloudStoreConfig::AzureBlob {
            account: req_arg(args.account.clone(), "--account")?,
            container: req_arg(args.bucket.clone(), "--bucket")?,
            endpoint: args.endpoint.clone(),
            redundancy: Redundancy::MultiZone,
        })),
        AdapterKind::Gcs => Ok(StoreTarget::Cloud(CloudStoreConfig::Gcs {
            bucket: req_arg(args.bucket.clone(), "--bucket")?,
            redundancy: Redundancy::MultiZone,
        })),
    }
}

async fn run_init(args: InitArgs) -> Result<()> {
    let target = StoreTarget::from_url(&args.store)?;
    let report = certify_target(&target, args.full_size).await?;
    println!("1. Substrate certified ({}): {report}", target.label());

    let created = write_generation_marker(&target).await?;
    if created {
        println!("2. Created cluster generation marker (cluster/generation.json).");
    } else {
        println!("2. Existing cluster generation marker found; keeping existing generation.");
    }

    let primary = match &target {
        StoreTarget::Filesystem(path) => GeneratedPrimary::Filesystem {
            adapter: "filesystem",
            path,
        },
        StoreTarget::Memory(redundancy) => GeneratedPrimary::Memory {
            adapter: "memory",
            redundancy: *redundancy,
        },
        StoreTarget::Cloud(cloud_cfg) => GeneratedPrimary::Cloud(cloud_cfg),
    };
    let generated = GeneratedConfig {
        node: GeneratedNode {
            node_id: &args.node_id,
            zone: &args.zone,
            multi_zone: args.multi_zone,
            default_profile: args.profile.as_toml_str(),
        },
        substrate: GeneratedSubstrate { primary },
    };
    let rendered = toml::to_string_pretty(&generated).context("render strata.toml")?;
    std::fs::write(&args.output, rendered)
        .with_context(|| format!("write {}", args.output.display()))?;
    println!(
        "3. Wrote config to {}. Start node with: strata-node start --config {}",
        args.output.display(),
        args.output.display()
    );
    Ok(())
}

fn req_arg(val: Option<String>, flag: &str) -> Result<String> {
    val.ok_or_else(|| anyhow::anyhow!("{flag} is required for this adapter"))
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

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
        };
        run_init(args).await.expect("first init succeeds");

        let rendered = std::fs::read_to_string(&cfg_path).expect("read generated toml");
        assert!(rendered.contains("adapter = \"filesystem\""));
        assert!(rendered.contains("node_id = \"node-a\""));

        // Running init a second time should preserve the existing generation cleanly.
        let created_again =
            write_generation_marker(&StoreTarget::from_url(&store_url).expect("url"))
                .await
                .expect("second marker check");
        assert!(!created_again);
    }
}
