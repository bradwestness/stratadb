//! Configuration and `STRATA_STORE_URL` parsing for `strata-node`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_host::FilesystemObjectStore;
use strata_node::{NodeConfig, TierProfile};
use strata_substrate::Redundancy;
use strata_substrate::memory::MemoryObjectStore;
use url::Url;

/// CLI-selectable storage tier profile.
#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum CliTierProfile {
    Object,
    MemoryObject,
    Full,
}

impl From<CliTierProfile> for TierProfile {
    fn from(value: CliTierProfile) -> Self {
        match value {
            CliTierProfile::Object => Self::Object,
            CliTierProfile::MemoryObject => Self::MemoryObject,
            CliTierProfile::Full => Self::Full,
        }
    }
}

/// Top-level TOML configuration file for `strata-node`.
#[derive(Debug, Deserialize, Serialize)]
pub struct ServerConfig {
    pub node: NodeConfig,
    pub substrate: SubstrateSection,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SubstrateSection {
    pub primary: PrimaryStoreConfig,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum PrimaryStoreConfig {
    Filesystem(FilesystemConfig),
    Memory(MemoryConfig),
    Cloud(CloudStoreConfig),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct FilesystemConfig {
    pub adapter: FilesystemTag,
    pub path: PathBuf,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum FilesystemTag {
    Filesystem,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct MemoryConfig {
    pub adapter: MemoryTag,
    #[serde(default = "default_single_zone")]
    pub redundancy: Redundancy,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum MemoryTag {
    Memory,
}

const fn default_single_zone() -> Redundancy {
    Redundancy::SingleZone
}

/// Parses any supported `STRATA_STORE_URL` (`file://`, `memory://`, `s3://`, `gs://`, `az://`).
pub fn parse_store_url(raw: &str) -> Result<PrimaryStoreConfig> {
    let parsed = Url::parse(raw).with_context(|| format!("invalid store URL {raw:?}"))?;
    match parsed.scheme() {
        "file" => {
            let path = parsed
                .to_file_path()
                .map_err(|()| anyhow::anyhow!("invalid file:// store URL {raw:?}"))?;
            Ok(PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path,
            }))
        }
        "memory" => {
            let redundancy = parsed
                .query_pairs()
                .find(|(k, _)| k == "redundancy")
                .map(|(_, v)| match v.as_ref() {
                    "multi-zone" => Ok(Redundancy::MultiZone),
                    "single-zone" => Ok(Redundancy::SingleZone),
                    other => bail!("invalid redundancy {other:?} in memory URL"),
                })
                .transpose()?
                .unwrap_or(Redundancy::SingleZone);
            Ok(PrimaryStoreConfig::Memory(MemoryConfig {
                adapter: MemoryTag::Memory,
                redundancy,
            }))
        }
        _ => Ok(PrimaryStoreConfig::Cloud(CloudStoreConfig::from_url(raw)?)),
    }
}

/// Static-dispatch enum over compiled-in [`strata_substrate::ObjectStore`] adapters.
pub enum ConfiguredObjectStore {
    Filesystem(FilesystemObjectStore),
    Memory(MemoryObjectStore),
    Cloud(CloudObjectStore),
}

impl ConfiguredObjectStore {
    /// Instantiates the configured primary store adapter.
    pub fn from_config(cfg: &PrimaryStoreConfig) -> Result<Self> {
        match cfg {
            PrimaryStoreConfig::Filesystem(fs_cfg) => {
                let _ = &fs_cfg.adapter;
                Ok(Self::Filesystem(FilesystemObjectStore::open(&fs_cfg.path)?))
            }
            PrimaryStoreConfig::Memory(mem_cfg) => {
                let _ = &mem_cfg.adapter;
                Ok(Self::Memory(MemoryObjectStore::new(mem_cfg.redundancy)))
            }
            PrimaryStoreConfig::Cloud(cloud_cfg) => {
                Ok(Self::Cloud(CloudObjectStore::from_config(cloud_cfg)?))
            }
        }
    }
}

/// Builds a zero-config local development [`ServerConfig`].
#[must_use]
pub fn dev_config(node_id: String, zone: String, data_dir: &Path, in_memory: bool) -> ServerConfig {
    let primary = if in_memory {
        PrimaryStoreConfig::Memory(MemoryConfig {
            adapter: MemoryTag::Memory,
            redundancy: Redundancy::SingleZone,
        })
    } else {
        PrimaryStoreConfig::Filesystem(FilesystemConfig {
            adapter: FilesystemTag::Filesystem,
            path: data_dir.join("store"),
        })
    };
    ServerConfig {
        node: NodeConfig {
            node_id,
            zone,
            multi_zone: false,
            allow_volatile_log: true,
            default_profile: TierProfile::Object,
        },
        substrate: SubstrateSection { primary },
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn parses_file_and_memory_store_urls() {
        let dir = TempDir::new().expect("tempdir");
        let file_url = format!("file://{}", dir.path().display());
        match parse_store_url(&file_url).expect("parse file URL") {
            PrimaryStoreConfig::Filesystem(cfg) => assert_eq!(cfg.path, dir.path()),
            other => panic!("expected Filesystem, got {other:?}"),
        }

        match parse_store_url("memory://local?redundancy=multi-zone").expect("parse memory URL") {
            PrimaryStoreConfig::Memory(cfg) => assert_eq!(cfg.redundancy, Redundancy::MultiZone),
            other => panic!("expected Memory, got {other:?}"),
        }
    }

    #[test]
    fn delegates_cloud_store_urls_to_strata_cloud() {
        match parse_store_url("s3://my-bucket?region=us-west-2").expect("parse s3 URL") {
            PrimaryStoreConfig::Cloud(CloudStoreConfig::S3 { bucket, region, .. }) => {
                assert_eq!(bucket, "my-bucket");
                assert_eq!(region, "us-west-2");
            }
            other => panic!("expected Cloud S3, got {other:?}"),
        }
    }
}
