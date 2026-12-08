//! Store target parsing, flag resolution, config rendering, and atomic file commit
//! for `strata-cli`.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Serialize;
use strata_cloud::CloudStoreConfig;
use strata_substrate::Redundancy;
use url::Url;
use uuid::Uuid;

use crate::{AdapterKind, CheckSubstrateArgs, InitArgs};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StoreTarget {
    Memory(Redundancy),
    Filesystem(PathBuf),
    Cloud(CloudStoreConfig),
}

impl StoreTarget {
    pub(crate) fn from_url(raw: &str) -> Result<Self> {
        if raw.chars().any(char::is_control) || raw != raw.trim() {
            bail!("store URL must not contain control characters or surrounding whitespace");
        }
        let parsed = Url::parse(raw).map_err(|e| anyhow::anyhow!("invalid store URL: {e}"))?;
        match parsed.scheme() {
            "file" => parse_file_url(&parsed),
            "memory" => parse_memory_url(&parsed),
            _ => Ok(Self::Cloud(CloudStoreConfig::from_url(raw)?)),
        }
    }

    pub(crate) const fn redundancy(&self) -> Redundancy {
        match self {
            Self::Filesystem(_) => Redundancy::SingleZone,
            Self::Memory(redundancy)
            | Self::Cloud(
                CloudStoreConfig::S3 { redundancy, .. }
                | CloudStoreConfig::S3Compatible { redundancy, .. }
                | CloudStoreConfig::AzureBlob { redundancy, .. }
                | CloudStoreConfig::Gcs { redundancy, .. },
            ) => *redundancy,
        }
    }

    pub(crate) const fn label(&self) -> &'static str {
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

fn reject_common_envelope(parsed: &Url, scheme: &str) -> Result<()> {
    if !parsed.username().is_empty() || parsed.password().is_some() {
        bail!("{scheme}:// URL must not contain embedded credentials");
    }
    if parsed.port().is_some() {
        bail!("{scheme}:// URL must not specify a port");
    }
    if parsed.fragment().is_some() {
        bail!("{scheme}:// URL must not contain a fragment");
    }
    Ok(())
}

fn parse_file_url(parsed: &Url) -> Result<StoreTarget> {
    reject_common_envelope(parsed, "file")?;
    if parsed.query().is_some() {
        bail!("file:// URL does not accept query parameters");
    }
    let path = parsed
        .to_file_path()
        .map_err(|()| anyhow::anyhow!("invalid file:// URL"))?;
    Ok(StoreTarget::Filesystem(path))
}

fn parse_memory_url(parsed: &Url) -> Result<StoreTarget> {
    reject_common_envelope(parsed, "memory")?;
    let mut params = BTreeMap::new();
    for (k, v) in parsed.query_pairs() {
        let key = k.into_owned();
        if params.insert(key.clone(), v.into_owned()).is_some() {
            bail!("duplicate query parameter {key:?} in memory:// URL");
        }
    }
    for key in params.keys() {
        if key != "redundancy" {
            bail!("unknown query parameter {key:?} for memory:// URL");
        }
    }
    let redundancy = match params.get("redundancy").map(String::as_str) {
        None | Some("single-zone") => Redundancy::SingleZone,
        Some("multi-zone") => Redundancy::MultiZone,
        Some(other) => {
            bail!("invalid redundancy {other:?}; expected 'multi-zone' or 'single-zone'")
        }
    };
    Ok(StoreTarget::Memory(redundancy))
}

pub(crate) fn resolve_check_target(
    args: &CheckSubstrateArgs,
    env_store_url: Option<&str>,
) -> Result<StoreTarget> {
    if let Some(url) = args.store.as_deref() {
        if args.adapter.is_some() || has_any_adapter_flag(args) {
            bail!("--store cannot be combined with --adapter or adapter-specific flags");
        }
        return StoreTarget::from_url(url);
    }

    if let Some(kind) = args.adapter {
        return resolve_adapter_target(kind, args);
    }

    if has_any_adapter_flag(args) {
        bail!(
            "adapter-specific flags (--path, --bucket, --region, --endpoint, --account, --allow-http) require --adapter"
        );
    }

    if let Some(url) = env_store_url.filter(|u| !u.is_empty()) {
        return StoreTarget::from_url(url);
    }

    bail!("provide either --store <URL> (or STRATA_STORE_URL) or --adapter <name>")
}

fn has_any_adapter_flag(args: &CheckSubstrateArgs) -> bool {
    args.path.is_some()
        || args.bucket.is_some()
        || args.region.is_some()
        || args.endpoint.is_some()
        || args.account.is_some()
        || args.allow_http
}

fn reject_flag(present: bool, flag: &str, adapter: &str) -> Result<()> {
    if present {
        bail!("{flag} is not valid with --adapter {adapter}");
    }
    Ok(())
}

fn req_arg(val: Option<String>, flag: &str) -> Result<String> {
    val.ok_or_else(|| anyhow::anyhow!("{flag} is required for this adapter"))
}

fn resolve_adapter_target(kind: AdapterKind, args: &CheckSubstrateArgs) -> Result<StoreTarget> {
    match kind {
        AdapterKind::Memory => {
            reject_flag(args.path.is_some(), "--path", "memory")?;
            reject_flag(args.bucket.is_some(), "--bucket", "memory")?;
            reject_flag(args.region.is_some(), "--region", "memory")?;
            reject_flag(args.endpoint.is_some(), "--endpoint", "memory")?;
            reject_flag(args.account.is_some(), "--account", "memory")?;
            reject_flag(args.allow_http, "--allow-http", "memory")?;
            Ok(StoreTarget::Memory(Redundancy::MultiZone))
        }
        AdapterKind::Filesystem => {
            reject_flag(args.bucket.is_some(), "--bucket", "filesystem")?;
            reject_flag(args.region.is_some(), "--region", "filesystem")?;
            reject_flag(args.endpoint.is_some(), "--endpoint", "filesystem")?;
            reject_flag(args.account.is_some(), "--account", "filesystem")?;
            reject_flag(args.allow_http, "--allow-http", "filesystem")?;
            let path = args
                .path
                .clone()
                .ok_or_else(|| anyhow::anyhow!("--path is required for --adapter filesystem"))?;
            Ok(StoreTarget::Filesystem(path))
        }
        AdapterKind::S3 => {
            reject_flag(args.path.is_some(), "--path", "s3")?;
            reject_flag(args.endpoint.is_some(), "--endpoint", "s3")?;
            reject_flag(args.account.is_some(), "--account", "s3")?;
            reject_flag(args.allow_http, "--allow-http", "s3")?;
            let cfg = CloudStoreConfig::S3 {
                bucket: req_arg(args.bucket.clone(), "--bucket")?,
                region: req_arg(args.region.clone(), "--region")?,
                redundancy: Redundancy::MultiZone,
            };
            cfg.validate()?;
            Ok(StoreTarget::Cloud(cfg))
        }
        AdapterKind::S3Compatible => {
            reject_flag(args.path.is_some(), "--path", "s3-compatible")?;
            reject_flag(args.account.is_some(), "--account", "s3-compatible")?;
            let cfg = CloudStoreConfig::S3Compatible {
                bucket: req_arg(args.bucket.clone(), "--bucket")?,
                endpoint: req_arg(args.endpoint.clone(), "--endpoint")?,
                region: args
                    .region
                    .clone()
                    .unwrap_or_else(|| "us-east-1".to_owned()),
                allow_http: args.allow_http,
                redundancy: Redundancy::MultiZone,
            };
            cfg.validate()?;
            Ok(StoreTarget::Cloud(cfg))
        }
        AdapterKind::AzureBlob => {
            reject_flag(args.path.is_some(), "--path", "azure-blob")?;
            reject_flag(args.region.is_some(), "--region", "azure-blob")?;
            let cfg = CloudStoreConfig::AzureBlob {
                account: req_arg(args.account.clone(), "--account")?,
                container: req_arg(args.bucket.clone(), "--bucket")?,
                endpoint: args.endpoint.clone(),
                allow_http: args.allow_http,
                redundancy: Redundancy::MultiZone,
            };
            cfg.validate()?;
            Ok(StoreTarget::Cloud(cfg))
        }
        AdapterKind::Gcs => {
            reject_flag(args.path.is_some(), "--path", "gcs")?;
            reject_flag(args.region.is_some(), "--region", "gcs")?;
            reject_flag(args.endpoint.is_some(), "--endpoint", "gcs")?;
            reject_flag(args.account.is_some(), "--account", "gcs")?;
            reject_flag(args.allow_http, "--allow-http", "gcs")?;
            let cfg = CloudStoreConfig::Gcs {
                bucket: req_arg(args.bucket.clone(), "--bucket")?,
                redundancy: Redundancy::MultiZone,
            };
            cfg.validate()?;
            Ok(StoreTarget::Cloud(cfg))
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

pub(crate) fn render_init_config(args: &InitArgs, target: &StoreTarget) -> Result<String> {
    let primary = match target {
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
    toml::to_string_pretty(&generated).context("render strata.toml")
}

fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

pub(crate) fn validate_output_path(path: &Path, force: bool) -> Result<()> {
    if path.file_name().is_none() || path.is_dir() {
        bail!("output path {} must be a file path", path.display());
    }
    let parent = parent_dir(path);
    if !parent.is_dir() {
        bail!(
            "output directory {} does not exist or is not a directory",
            parent.display()
        );
    }
    if !force && path.exists() {
        bail!(
            "refusing to overwrite existing config {} (pass --force to overwrite)",
            path.display()
        );
    }
    Ok(())
}

pub(crate) fn write_config_atomically(path: &Path, content: &str, force: bool) -> Result<()> {
    let parent = parent_dir(path);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("strata.toml");
    let tmp_path = parent.join(format!(".{file_name}.{}.tmp", Uuid::new_v4().simple()));

    let write_res: Result<()> = (|| {
        let mut tmp = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .with_context(|| format!("create temporary config {}", tmp_path.display()))?;
        tmp.write_all(content.as_bytes())
            .with_context(|| format!("write temporary config {}", tmp_path.display()))?;
        tmp.sync_all()
            .with_context(|| format!("sync temporary config {}", tmp_path.display()))?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if force {
        if let Err(err) = fs::rename(&tmp_path, path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(
                anyhow::Error::new(err).context(format!("commit config to {}", path.display()))
            );
        }
    } else {
        commit_without_overwrite(&tmp_path, path, content)?;
    }

    sync_dir(parent).with_context(|| format!("sync directory {}", parent.display()))?;
    Ok(())
}

fn commit_without_overwrite(tmp_path: &Path, path: &Path, content: &str) -> Result<()> {
    match fs::hard_link(tmp_path, path) {
        Ok(()) => {
            let _ = fs::remove_file(tmp_path);
            Ok(())
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(tmp_path);
            bail!(
                "refusing to overwrite existing config {} (pass --force to overwrite)",
                path.display()
            );
        }
        Err(err) if err.kind() == io::ErrorKind::Unsupported => {
            let _ = fs::remove_file(tmp_path);
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(|e| {
                    if e.kind() == io::ErrorKind::AlreadyExists {
                        anyhow::anyhow!(
                            "refusing to overwrite existing config {} (pass --force to overwrite)",
                            path.display()
                        )
                    } else {
                        anyhow::Error::new(e).context(format!("create {}", path.display()))
                    }
                })?;
            file.write_all(content.as_bytes())
                .with_context(|| format!("write {}", path.display()))?;
            file.sync_all()
                .with_context(|| format!("sync {}", path.display()))?;
            Ok(())
        }
        Err(err) => {
            let _ = fs::remove_file(tmp_path);
            Err(anyhow::Error::new(err).context(format!("commit config to {}", path.display())))
        }
    }
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_target_from_url_redacts_credentials_and_validates_file_and_memory_urls() {
        let err = StoreTarget::from_url("s3://user:super-secret-token@bad host")
            .expect_err("malformed URL must fail");
        assert!(
            !err.to_string().contains("super-secret-token"),
            "error must not leak credentials: {err}"
        );

        let file_err = StoreTarget::from_url("file://user:top-secret@remote-host/tmp/store")
            .expect_err("file URL with credentials must fail");
        assert!(
            !file_err.to_string().contains("top-secret"),
            "error must not leak credentials: {file_err}"
        );

        let invalid_urls = [
            "file:///tmp/store?redundancy=multi-zone",
            "file:///tmp/store#frag",
            "memory://local?redudancy=multi-zone",
            "memory://local?redundancy=single-zone&redundancy=multi-zone",
            "memory://user:pass@local",
            "memory://local:9000",
            "memory://local#frag",
            " memory://local",
            "memory://local\n",
        ];
        for raw in invalid_urls {
            assert!(
                StoreTarget::from_url(raw).is_err(),
                "expected invalid store URL to fail: {raw}"
            );
        }

        assert_eq!(
            StoreTarget::from_url("memory://local?redundancy=multi-zone").expect("memory mz"),
            StoreTarget::Memory(Redundancy::MultiZone)
        );
        assert_eq!(
            StoreTarget::from_url("memory://local").expect("memory default"),
            StoreTarget::Memory(Redundancy::SingleZone)
        );
    }
}
