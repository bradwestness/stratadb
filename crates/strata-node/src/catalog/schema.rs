//! Authoritative keyspace schema records (`gen-{g}/keyspaces/{ns}/{ks}/schema.json`,
//! `specs/formats.md` §5, `specs/proto.md` §5).

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::KeyspaceId;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use crate::TierProfile;
use crate::coord::RetentionClass;

use super::error::CatalogError;
use super::index_schema::{IndexDef, validate_indexes};
use super::{
    MAX_CATALOG_JSON_BYTES, MAX_KEY_LEVELS, parse_catalog_path, validate_keyspace_name,
    validate_namespace,
};

/// Lifecycle state of a keyspace schema record.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeyspaceState {
    #[default]
    Active,
    Dropped,
    /// Terminal state entered via CAS before physical deletion begins.
    Purging,
}

/// Declared type of one hierarchical tuple key level (`specs/formats.md` §2.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeyLevelKind {
    String,
    Int64,
    Uint64,
    Float64,
    Bool,
    Bytes,
    Uuid,
    Timestamp,
}

/// One named level in a keyspace's hierarchical tuple key schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyLevelDef {
    pub name: String,
    pub level_type: KeyLevelKind,
}

/// Change-feed image policy configured per keyspace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FeedImagePolicy {
    New,
    #[default]
    NewAndOld,
}

/// Authoritative keyspace schema stored at `gen-{g}/keyspaces/{ns}/{ks}/schema.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyspaceSchema {
    pub generation: NonZeroU64,
    pub keyspace_id: KeyspaceId,
    pub namespace: String,
    pub keyspace: String,
    pub schema_version: NonZeroU64,
    pub state_version: NonZeroU64,
    #[serde(default)]
    pub state: KeyspaceState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purge_after_ms: Option<u64>,
    #[serde(default)]
    pub tier_profile: TierProfile,
    #[serde(default)]
    pub retention_class: RetentionClass,
    pub key_levels: Vec<KeyLevelDef>,
    #[serde(default)]
    pub group_depth: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_group_bytes: Option<u64>,
    #[serde(default)]
    pub feed_images: FeedImagePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_ttl_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub indexes: Vec<IndexDef>,
    pub updated_at_ms: u64,
}

impl KeyspaceSchema {
    /// Validates keyspace naming, key level count/uniqueness, `group_depth`, and `max_group_bytes`.
    pub fn validate(&self) -> Result<(), CatalogError> {
        validate_keyspace_name(&self.namespace, &self.keyspace)?;
        if self.key_levels.is_empty() || self.key_levels.len() > MAX_KEY_LEVELS {
            return Err(CatalogError::InvalidSchema(format!(
                "key_levels count {} out of bounds 1..={MAX_KEY_LEVELS}",
                self.key_levels.len()
            )));
        }
        let mut names = BTreeSet::new();
        for level in &self.key_levels {
            if level.name.is_empty() || level.name.len() > 64 {
                return Err(CatalogError::InvalidSchema(format!(
                    "invalid key level name {:?}",
                    level.name
                )));
            }
            if !names.insert(level.name.as_str()) {
                return Err(CatalogError::InvalidSchema(format!(
                    "duplicate key level name {:?}",
                    level.name
                )));
            }
        }
        if (self.group_depth as usize) > self.key_levels.len() {
            return Err(CatalogError::InvalidSchema(format!(
                "group_depth {} exceeds key_levels length {}",
                self.group_depth,
                self.key_levels.len()
            )));
        }
        if self.max_group_bytes == Some(0) {
            return Err(CatalogError::InvalidSchema(
                "max_group_bytes must be >= 1 when set".to_owned(),
            ));
        }
        if self.default_ttl_s == Some(0) {
            return Err(CatalogError::InvalidSchema(
                "default_ttl_s must be >= 1 when set".to_owned(),
            ));
        }
        validate_indexes(self)?;
        Ok(())
    }
}

/// Returns the canonical path `gen-{g}/keyspaces/{ns}/{ks}/schema.json`.
pub fn schema_path(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<ObjectPath, CatalogError> {
    validate_keyspace_name(namespace, keyspace)?;
    parse_catalog_path(format!(
        "gen-{}/keyspaces/{namespace}/{keyspace}/schema.json",
        generation.get()
    ))
}

/// Creates a new keyspace schema record via `PutMode::Create`, confirming exact bytes on
/// `Indeterminate` writes.
pub async fn create_keyspace_schema(
    store: &impl ObjectStore,
    schema: &KeyspaceSchema,
) -> Result<VersionToken, CatalogError> {
    schema.validate()?;
    let path = schema_path(schema.generation, &schema.namespace, &schema.keyspace)?;
    let body = Bytes::from(serde_json::to_vec(schema)?);
    if body.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidSchema(format!(
            "schema exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    match store.put(&path, body.clone(), PutMode::Create).await {
        Ok(stored) => Ok(stored.token),
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
            Err(CatalogError::KeyspaceExists {
                namespace: schema.namespace.clone(),
                keyspace: schema.keyspace.clone(),
            })
        }
        Err(StoreError::Indeterminate(_)) => {
            let (existing, token) = load_keyspace_schema(
                store,
                schema.generation,
                &schema.namespace,
                &schema.keyspace,
            )
            .await?;
            if &existing == schema {
                Ok(token)
            } else {
                Err(CatalogError::KeyspaceExists {
                    namespace: schema.namespace.clone(),
                    keyspace: schema.keyspace.clone(),
                })
            }
        }
        Err(err) => Err(err.into()),
    }
}

/// Loads and validates a keyspace schema record together with its current [`VersionToken`].
pub async fn load_keyspace_schema(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<(KeyspaceSchema, VersionToken), CatalogError> {
    let path = schema_path(generation, namespace, keyspace)?;
    let obj = match store
        .get(&path, Some(0..MAX_CATALOG_JSON_BYTES as u64 + 1))
        .await
    {
        Ok(obj) => obj,
        Err(StoreError::NotFound(_)) => {
            return Err(CatalogError::KeyspaceNotFound {
                namespace: namespace.to_owned(),
                keyspace: keyspace.to_owned(),
            });
        }
        Err(err) => return Err(err.into()),
    };
    if obj.bytes.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidSchema(format!(
            "schema at {path} exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    let schema: KeyspaceSchema = serde_json::from_slice(&obj.bytes)?;
    schema.validate()?;
    if schema.generation != generation
        || schema.namespace != namespace
        || schema.keyspace != keyspace
    {
        return Err(CatalogError::InvalidSchema(format!(
            "schema scope mismatch at {path}"
        )));
    }
    Ok((schema, obj.token))
}

/// Conditionally updates an existing keyspace schema via CAS on `expected_token`.
pub async fn update_keyspace_schema(
    store: &impl ObjectStore,
    expected_token: &VersionToken,
    previous: &KeyspaceSchema,
    next: &KeyspaceSchema,
) -> Result<VersionToken, CatalogError> {
    validate_schema_transition(previous, next)?;
    let path = schema_path(next.generation, &next.namespace, &next.keyspace)?;
    let body = Bytes::from(serde_json::to_vec(next)?);
    if body.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidSchema(format!(
            "schema exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    match store
        .put(&path, body, PutMode::Update(expected_token.clone()))
        .await
    {
        Ok(stored) => Ok(stored.token),
        Err(StoreError::Precondition(_)) => Err(CatalogError::VersionConflict {
            expected: previous.schema_version.get(),
            actual: next.schema_version.get(),
        }),
        Err(StoreError::Indeterminate(_)) => {
            let (current, token) =
                load_keyspace_schema(store, next.generation, &next.namespace, &next.keyspace)
                    .await?;
            if &current == next {
                Ok(token)
            } else {
                Err(CatalogError::VersionConflict {
                    expected: previous.schema_version.get(),
                    actual: current.schema_version.get(),
                })
            }
        }
        Err(err) => Err(err.into()),
    }
}

fn validate_schema_transition(
    previous: &KeyspaceSchema,
    next: &KeyspaceSchema,
) -> Result<(), CatalogError> {
    next.validate()?;
    if next.generation != previous.generation
        || next.keyspace_id != previous.keyspace_id
        || next.namespace != previous.namespace
        || next.keyspace != previous.keyspace
    {
        return Err(CatalogError::InvalidSchema(
            "cannot change immutable keyspace identity fields".to_owned(),
        ));
    }
    if previous.state == KeyspaceState::Purging && next.state != KeyspaceState::Purging {
        return Err(CatalogError::InvalidSchema(
            "cannot transition a purging keyspace back to active or dropped".to_owned(),
        ));
    }
    let version_advanced = next.schema_version >= previous.schema_version
        && next.state_version >= previous.state_version
        && (next.schema_version > previous.schema_version
            || next.state_version > previous.state_version);
    if !version_advanced || next.updated_at_ms <= previous.updated_at_ms {
        return Err(CatalogError::InvalidSchema(
            "schema update must strictly advance version and updated_at_ms".to_owned(),
        ));
    }
    Ok(())
}

/// Lists all keyspace schemas in `namespace` in deterministic keyspace-name order.
pub async fn list_keyspaces(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
) -> Result<Vec<KeyspaceSchema>, CatalogError> {
    validate_namespace(namespace)?;
    let prefix = parse_catalog_path(format!("gen-{}/keyspaces/{namespace}", generation.get()))?;
    let slash_prefix = format!("{}/", prefix.as_str());
    let mut start_after: Option<ObjectPath> = None;
    let mut names = BTreeSet::new();
    for _ in 0..64 {
        let metas = store.list(Some(&prefix), start_after.as_ref()).await?;
        if metas.is_empty() {
            break;
        }
        for meta in &metas {
            let rest = meta.path.as_str().strip_prefix(&slash_prefix).unwrap_or("");
            if let Some(ks) = rest.strip_suffix("/schema.json")
                && !ks.contains('/')
            {
                names.insert(ks.to_owned());
            }
        }
        let next_cursor = metas.last().map(|m| m.path.clone());
        if next_cursor == start_after {
            break;
        }
        start_after = next_cursor;
    }
    let mut schemas = Vec::with_capacity(names.len());
    for ks in names {
        let (schema, _) = load_keyspace_schema(store, generation, namespace, &ks).await?;
        schemas.push(schema);
    }
    Ok(schemas)
}
