//! Secondary index schema definitions, validation, and lock-free `state_version` transitions
//! (`specs/formats.md` §5, `specs/proto.md` §5).

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::KeyspaceId;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use super::error::CatalogError;
use super::schema::{KeyLevelKind, KeyspaceSchema, load_keyspace_schema, update_keyspace_schema};
use super::{MAX_KEY_LEVELS, parse_catalog_path, validate_segment};

/// Maximum secondary indexes permitted per keyspace.
pub const MAX_INDEXES_PER_KEYSPACE: usize = 32;

/// Scope of a secondary index (`Local` synchronous inside transaction group vs `Global` async).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IndexScope {
    Local,
    Global,
}

/// Lifecycle state of a secondary index (`specs/proto.md` §1.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IndexState {
    #[default]
    Building,
    Active,
    Dropping,
}

/// One extracted key level in a local or global secondary index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexKeyLevelDef {
    pub name: String,
    pub level_type: KeyLevelKind,
    /// Extraction expression: `$key.<name>`, `key[<i>]`, or `$.path.to.field`.
    pub source_expr: String,
}

/// Authoritative secondary index definition persisted inside [`KeyspaceSchema`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub name: String,
    pub scope: IndexScope,
    pub key_levels: Vec<IndexKeyLevelDef>,
    #[serde(default)]
    pub state: IndexState,
}

/// Returns the internal keyspace name backing a global index (`{ks}.index.{index_name}`).
#[must_use]
pub fn index_keyspace_name(source_ks: &str, index_name: &str) -> String {
    format!("{source_ks}.index.{index_name}")
}

/// Validates all secondary index definitions on `schema`.
pub(super) fn validate_indexes(schema: &KeyspaceSchema) -> Result<(), CatalogError> {
    if schema.indexes.len() > MAX_INDEXES_PER_KEYSPACE {
        return Err(CatalogError::InvalidSchema(format!(
            "indexes count {} exceeds maximum {MAX_INDEXES_PER_KEYSPACE}",
            schema.indexes.len()
        )));
    }
    let mut index_names = BTreeSet::new();
    for index in &schema.indexes {
        validate_single_index(schema, index, &mut index_names)?;
    }
    Ok(())
}

fn validate_single_index<'a>(
    schema: &KeyspaceSchema,
    index: &'a IndexDef,
    seen_names: &mut BTreeSet<&'a str>,
) -> Result<(), CatalogError> {
    validate_segment("index name", &index.name)?;
    if !seen_names.insert(index.name.as_str()) {
        return Err(CatalogError::InvalidSchema(format!(
            "duplicate index name {:?}",
            index.name
        )));
    }
    if index.key_levels.is_empty() || index.key_levels.len() > MAX_KEY_LEVELS {
        return Err(CatalogError::InvalidSchema(format!(
            "index {:?} key_levels count {} out of bounds 1..={MAX_KEY_LEVELS}",
            index.name,
            index.key_levels.len()
        )));
    }
    validate_index_levels(index)?;
    if index.scope == IndexScope::Local {
        validate_local_index_prefix(schema, index)?;
    }
    Ok(())
}

fn validate_index_levels(index: &IndexDef) -> Result<(), CatalogError> {
    let mut level_names = BTreeSet::new();
    for lvl in &index.key_levels {
        if lvl.name.is_empty() || lvl.name.len() > 64 {
            return Err(CatalogError::InvalidSchema(format!(
                "index {:?} has invalid level name {:?}",
                index.name, lvl.name
            )));
        }
        if !level_names.insert(lvl.name.as_str()) {
            return Err(CatalogError::InvalidSchema(format!(
                "index {:?} has duplicate level name {:?}",
                index.name, lvl.name
            )));
        }
        validate_source_expr_syntax(&index.name, &lvl.source_expr)?;
    }
    Ok(())
}

fn validate_source_expr_syntax(index_name: &str, expr: &str) -> Result<(), CatalogError> {
    let trimmed = expr.trim();
    if let Some(rest) = trimmed.strip_prefix("$key.") {
        if !rest.is_empty() && !rest.contains('.') {
            return Ok(());
        }
    } else if let Some(inner) = trimmed
        .strip_prefix("key[")
        .and_then(|s| s.strip_suffix(']'))
    {
        if inner.parse::<usize>().is_ok() {
            return Ok(());
        }
    } else if let Some(rest) = trimmed.strip_prefix("$.")
        && !rest.is_empty()
        && rest.split('.').all(|seg| !seg.is_empty())
    {
        return Ok(());
    }
    Err(CatalogError::InvalidSchema(format!(
        "index {index_name:?} has invalid source_expr {expr:?}"
    )))
}

fn validate_local_index_prefix(
    schema: &KeyspaceSchema,
    index: &IndexDef,
) -> Result<(), CatalogError> {
    let depth = schema.group_depth as usize;
    if depth == 0 {
        return Err(CatalogError::InvalidSchema(format!(
            "local index {:?} requires keyspace group_depth >= 1",
            index.name
        )));
    }
    if index.key_levels.len() < depth {
        return Err(CatalogError::InvalidSchema(format!(
            "local index {:?} must start with all {depth} transaction-group key levels",
            index.name
        )));
    }
    for (i, src_lvl) in schema.key_levels.iter().take(depth).enumerate() {
        let idx_lvl = &index.key_levels[i];
        let matches_expr = idx_lvl.source_expr == format!("$key.{}", src_lvl.name)
            || idx_lvl.source_expr == format!("key[{i}]");
        if !matches_expr || idx_lvl.level_type != src_lvl.level_type {
            return Err(CatalogError::InvalidSchema(format!(
                "local index {:?} level {i} must mirror group key level {:?} ({:?})",
                index.name, src_lvl.name, src_lvl.level_type
            )));
        }
    }
    Ok(())
}

/// Transitions an index's lifecycle state by bumping ONLY `state_version` (never `schema_version`,
/// `specs/formats.md` §5) so concurrent `ApplySchema` checks are not disrupted.
///
/// Rejects transitions out of terminal [`IndexState::Dropping`].
pub async fn transition_index_state(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    index_name: &str,
    next_state: IndexState,
    now_ms: u64,
) -> Result<(KeyspaceSchema, VersionToken), CatalogError> {
    let (current, token) = load_keyspace_schema(store, generation, namespace, keyspace).await?;
    let mut updated = current.clone();
    let Some(idx) = updated.indexes.iter_mut().find(|i| i.name == index_name) else {
        return Err(CatalogError::InvalidSchema(format!(
            "index {index_name:?} not found on keyspace {namespace}/{keyspace}"
        )));
    };
    if idx.state == next_state {
        return Ok((current, token));
    }
    if idx.state == IndexState::Dropping {
        return Err(CatalogError::InvalidSchema(format!(
            "cannot transition dropping index {index_name:?} to {next_state:?}"
        )));
    }
    idx.state = next_state;
    updated.state_version = current
        .state_version
        .checked_add(1)
        .ok_or_else(|| CatalogError::InvalidSchema("state_version overflow".to_owned()))?;
    updated.updated_at_ms = now_ms.max(current.updated_at_ms.saturating_add(1));
    let new_token = update_keyspace_schema(store, &token, &current, &updated).await?;
    Ok((updated, new_token))
}

/// Conditionally transitions an index from `expected_from` to `next_state`, bumping ONLY
/// `state_version`.
///
/// Returns `Ok(None)` cleanly without modifying the schema if the index was removed or moved
/// into a different state (for example, `Building -> Dropping` raced with backfill completion).
#[allow(clippy::too_many_arguments)]
pub async fn transition_index_state_from(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    index_name: &str,
    expected_from: IndexState,
    next_state: IndexState,
    now_ms: u64,
) -> Result<Option<(KeyspaceSchema, VersionToken)>, CatalogError> {
    let (current, token) = load_keyspace_schema(store, generation, namespace, keyspace).await?;
    let mut updated = current.clone();
    let Some(idx) = updated.indexes.iter_mut().find(|i| i.name == index_name) else {
        return Ok(None);
    };
    if idx.state == next_state {
        return Ok(Some((current, token)));
    }
    if idx.state != expected_from {
        return Ok(None);
    }
    idx.state = next_state;
    updated.state_version = current
        .state_version
        .checked_add(1)
        .ok_or_else(|| CatalogError::InvalidSchema("state_version overflow".to_owned()))?;
    updated.updated_at_ms = now_ms.max(current.updated_at_ms.saturating_add(1));
    let new_token = update_keyspace_schema(store, &token, &current, &updated).await?;
    Ok(Some((updated, new_token)))
}

/// Removes an index currently in [`IndexState::Dropping`] from `schema.indexes` after its
/// backing data has been cleaned up, bumping ONLY `state_version` (never `schema_version`).
pub async fn remove_dropping_index(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    index_name: &str,
    now_ms: u64,
) -> Result<(KeyspaceSchema, VersionToken), CatalogError> {
    let (current, token) = load_keyspace_schema(store, generation, namespace, keyspace).await?;
    let Some(pos) = current
        .indexes
        .iter()
        .position(|i| i.name == index_name && i.state == IndexState::Dropping)
    else {
        return Ok((current, token));
    };
    cleanup_index_progress_markers(store, generation, namespace, keyspace, index_name).await?;
    let mut updated = current.clone();
    updated.indexes.remove(pos);
    updated.state_version = current
        .state_version
        .checked_add(1)
        .ok_or_else(|| CatalogError::InvalidSchema("state_version overflow".to_owned()))?;
    updated.updated_at_ms = now_ms.max(current.updated_at_ms.saturating_add(1));
    let new_token = update_keyspace_schema(store, &token, &current, &updated).await?;
    Ok((updated, new_token))
}

/// Lifecycle coordination phase tracked per partition in object storage for multi-partition
/// index builds and drops.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IndexProgressPhase {
    Backfill,
    Drop,
}

impl IndexProgressPhase {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Backfill => "backfill",
            Self::Drop => "drop",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct IndexPartitionProgressMarker {
    keyspace_id: KeyspaceId,
    partition_id: String,
    phase: IndexProgressPhase,
}

fn index_progress_path(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    index_name: &str,
    phase: IndexProgressPhase,
    partition_id: &str,
) -> Result<ObjectPath, CatalogError> {
    parse_catalog_path(format!(
        "gen-{}/keyspaces/{namespace}/{keyspace}/index-progress/{index_name}/{}/{partition_id}.json",
        generation.get(),
        phase.as_str()
    ))
}

/// Records that `partition_id` has completed `phase` (`Backfill` or `Drop`) for `index_name`.
pub async fn record_index_partition_progress(
    store: &impl ObjectStore,
    schema: &KeyspaceSchema,
    index_name: &str,
    phase: IndexProgressPhase,
    partition_id: &str,
) -> Result<(), CatalogError> {
    let path = index_progress_path(
        schema.generation,
        &schema.namespace,
        &schema.keyspace,
        index_name,
        phase,
        partition_id,
    )?;
    let marker = IndexPartitionProgressMarker {
        keyspace_id: schema.keyspace_id,
        partition_id: partition_id.to_owned(),
        phase,
    };
    let bytes = Bytes::from(serde_json::to_vec(&marker)?);
    match store.put(&path, bytes.clone(), PutMode::Create).await {
        Ok(_) => Ok(()),
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
            let existing = store.get(&path, None).await?;
            if let Ok(prev) =
                serde_json::from_slice::<IndexPartitionProgressMarker>(&existing.bytes)
                && prev.keyspace_id == schema.keyspace_id
                && prev.phase == phase
            {
                return Ok(());
            }
            match store
                .put(&path, bytes, PutMode::Update(existing.token))
                .await
            {
                Ok(_) | Err(StoreError::Precondition(_)) => Ok(()),
                Err(err) => Err(err.into()),
            }
        }
        Err(err) => Err(err.into()),
    }
}

/// Returns `true` iff every partition ID in `required_partition_ids` has a valid completion
/// marker for `(schema.keyspace_id, index_name, phase)`.
pub async fn all_partitions_completed_index_phase(
    store: &impl ObjectStore,
    schema: &KeyspaceSchema,
    index_name: &str,
    phase: IndexProgressPhase,
    required_partition_ids: &[String],
) -> Result<bool, CatalogError> {
    if required_partition_ids.is_empty() {
        return Ok(false);
    }
    for pid in required_partition_ids {
        let path = index_progress_path(
            schema.generation,
            &schema.namespace,
            &schema.keyspace,
            index_name,
            phase,
            pid,
        )?;
        match store.get(&path, None).await {
            Ok(obj) => {
                let Ok(marker) = serde_json::from_slice::<IndexPartitionProgressMarker>(&obj.bytes)
                else {
                    return Ok(false);
                };
                if marker.keyspace_id != schema.keyspace_id || marker.phase != phase {
                    return Ok(false);
                }
            }
            Err(StoreError::NotFound(_)) => return Ok(false),
            Err(err) => return Err(err.into()),
        }
    }
    Ok(true)
}

async fn cleanup_index_progress_markers(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    index_name: &str,
) -> Result<(), CatalogError> {
    let prefix = parse_catalog_path(format!(
        "gen-{}/keyspaces/{namespace}/{keyspace}/index-progress/{index_name}",
        generation.get()
    ))?;
    let slash_prefix = format!("{}/", prefix.as_str());
    let mut start_after: Option<ObjectPath> = None;
    for _ in 0..64 {
        let metas = store.list(Some(&prefix), start_after.as_ref()).await?;
        if metas.is_empty() {
            break;
        }
        for meta in &metas {
            if !meta.path.as_str().starts_with(&slash_prefix) {
                continue;
            }
            match store.delete(&meta.path).await {
                Ok(()) | Err(StoreError::NotFound(_)) => {}
                Err(err) => return Err(err.into()),
            }
        }
        let next = metas.last().map(|m| m.path.clone());
        if next.as_ref() <= start_after.as_ref() {
            break;
        }
        start_after = next;
    }
    Ok(())
}

#[cfg(test)]
#[path = "index_schema_tests.rs"]
mod tests;
