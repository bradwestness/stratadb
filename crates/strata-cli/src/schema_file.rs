//! Declarative JSON schema file deserialization for `strata-cli schema apply`.

use std::collections::HashMap;

use anyhow::{Result, bail};
use serde::Deserialize;
use strata_proto::v1;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SchemaFile {
    #[serde(default = "default_ns")]
    namespace: String,
    #[serde(default)]
    keyspaces: Vec<KeyspaceFileSpec>,
    #[serde(default)]
    drop_keyspaces: Vec<String>,
    #[serde(default)]
    expected_schema_versions: HashMap<String, u64>,
    #[serde(default)]
    drop_grace_seconds: Option<u64>,
    #[serde(default)]
    access: Option<AccessFileSpec>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AccessFileSpec {
    #[serde(default)]
    read: Vec<String>,
    #[serde(default)]
    write: Vec<String>,
    #[serde(default)]
    admin: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyspaceFileSpec {
    name: String,
    #[serde(default = "default_profile")]
    tier_profile: String,
    #[serde(default)]
    key_levels: Vec<KeyLevelFileSpec>,
    #[serde(default)]
    group_depth: u32,
    #[serde(default)]
    feed_images: Option<String>,
    #[serde(default)]
    default_ttl_seconds: Option<u64>,
    #[serde(default)]
    max_group_bytes: Option<u64>,
    #[serde(default)]
    indexes: Vec<IndexFileSpec>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyLevelFileSpec {
    name: String,
    #[serde(default = "default_level_type")]
    level_type: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexFileSpec {
    name: String,
    #[serde(default = "default_scope")]
    scope: String,
    #[serde(default)]
    key_levels: Vec<IndexKeyLevelFileSpec>,
    #[serde(default = "default_index_state")]
    state: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexKeyLevelFileSpec {
    name: String,
    #[serde(default = "default_level_type")]
    level_type: String,
    source_expr: String,
}

fn default_ns() -> String {
    "default".to_owned()
}
fn default_profile() -> String {
    "full".to_owned()
}
fn default_level_type() -> String {
    "string".to_owned()
}
fn default_scope() -> String {
    "local".to_owned()
}
fn default_index_state() -> String {
    "active".to_owned()
}

pub(crate) fn build_apply_schema_request(
    file: SchemaFile,
    dry_run: bool,
) -> Result<v1::ApplySchemaRequest> {
    let mut keyspaces = Vec::with_capacity(file.keyspaces.len());
    for ks in file.keyspaces {
        keyspaces.push(build_keyspace_spec(&file.namespace, ks)?);
    }
    let access = file.access.map(|a| v1::NamespaceAccessSpec {
        read: a.read,
        write: a.write,
        admin: a.admin,
    });
    Ok(v1::ApplySchemaRequest {
        namespace: file.namespace,
        keyspaces,
        dry_run,
        expected_schema_versions: file.expected_schema_versions,
        drop_keyspaces: file.drop_keyspaces,
        drop_grace_seconds: file.drop_grace_seconds,
        access,
    })
}

fn build_keyspace_spec(namespace: &str, ks: KeyspaceFileSpec) -> Result<v1::KeyspaceSpec> {
    let key_levels = ks
        .key_levels
        .into_iter()
        .map(|l| {
            Ok(v1::KeyLevelSpec {
                name: l.name,
                level_type: parse_level_type(&l.level_type)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let indexes = ks
        .indexes
        .into_iter()
        .map(build_index_spec)
        .collect::<Result<Vec<_>>>()?;
    Ok(v1::KeyspaceSpec {
        keyspace: Some(v1::KeyspaceRef {
            namespace: namespace.to_owned(),
            keyspace: ks.name,
        }),
        tier_profile: parse_tier_profile(&ks.tier_profile)?,
        key_levels,
        group_depth: ks.group_depth,
        feed_images: parse_feed_images(ks.feed_images.as_deref())?,
        default_ttl_seconds: ks.default_ttl_seconds,
        indexes,
        max_group_bytes: ks.max_group_bytes,
    })
}

fn build_index_spec(idx: IndexFileSpec) -> Result<v1::IndexSpec> {
    let levels = idx
        .key_levels
        .into_iter()
        .map(|l| {
            Ok(v1::IndexKeyLevelSpec {
                name: l.name,
                level_type: parse_level_type(&l.level_type)?,
                source_expr: l.source_expr,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(v1::IndexSpec {
        name: idx.name,
        scope: parse_index_scope(&idx.scope)?,
        key_levels: levels,
        state: parse_index_state(&idx.state)?,
    })
}

fn parse_tier_profile(raw: &str) -> Result<i32> {
    match raw.to_ascii_lowercase().as_str() {
        "object" => Ok(v1::TierProfile::Object as i32),
        "memory-object" | "memory_object" => Ok(v1::TierProfile::MemoryObject as i32),
        "full" => Ok(v1::TierProfile::Full as i32),
        other => bail!("unknown tier_profile {other:?}"),
    }
}

fn parse_level_type(raw: &str) -> Result<i32> {
    match raw.to_ascii_lowercase().as_str() {
        "string" => Ok(v1::KeyLevelType::String as i32),
        "int64" | "int" => Ok(v1::KeyLevelType::Int64 as i32),
        "uint64" | "uint" => Ok(v1::KeyLevelType::Uint64 as i32),
        "uuid" => Ok(v1::KeyLevelType::Uuid as i32),
        "bytes" => Ok(v1::KeyLevelType::Bytes as i32),
        other => bail!("unknown key level_type {other:?}"),
    }
}

fn parse_feed_images(raw: Option<&str>) -> Result<i32> {
    match raw.map(str::to_ascii_lowercase).as_deref() {
        None | Some("new-only" | "new_only" | "after-only" | "after_only") => {
            Ok(v1::FeedImageMode::NewOnly as i32)
        }
        Some("new-and-old" | "new_and_old" | "before-and-after" | "before_and_after") => {
            Ok(v1::FeedImageMode::NewAndOld as i32)
        }
        Some(other) => bail!("unknown feed_images {other:?}"),
    }
}

fn parse_index_scope(raw: &str) -> Result<i32> {
    match raw.to_ascii_lowercase().as_str() {
        "local" => Ok(v1::IndexScope::Local as i32),
        "global" => Ok(v1::IndexScope::Global as i32),
        other => bail!("unknown index scope {other:?}"),
    }
}

fn parse_index_state(raw: &str) -> Result<i32> {
    match raw.to_ascii_lowercase().as_str() {
        "building" => Ok(v1::IndexState::Building as i32),
        "active" => Ok(v1::IndexState::Active as i32),
        "dropping" => Ok(v1::IndexState::Dropping as i32),
        other => bail!("unknown index state {other:?}"),
    }
}
