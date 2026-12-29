//! Physical purger for soft-dropped keyspaces past `purge_after_ms` (`specs/proto.md` §5).
//!
//! Transitions expired `Dropped` schemas into a terminal `Purging` state via CAS before
//! deleting partition data/manifests/heads, consumer records, and routing tables, and deletes
//! `schema.json` last so any crash mid-purge retries idempotently without racing `UndropKeyspace`.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_substrate::{Env, ObjectPath, ObjectStore, StoreError};

use super::error::CatalogError;
use super::routing::load_latest_routing;
use super::schema::{
    KeyspaceSchema, KeyspaceState, load_keyspace_schema, schema_path, update_keyspace_schema,
};
use super::{parse_catalog_path, validate_keyspace_name};

#[cfg(test)]
#[path = "purge_tests.rs"]
mod tests;

/// Upper bound on object-store list pages scanned in one catalog listing or prefix delete.
/// Reaching this cap without exhausting the listing fails closed so `schema.json` is never
/// removed while orphaned objects remain.
const MAX_LIST_PAGES: usize = 4_096;

/// Summary of one physical keyspace purge pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PurgeReport {
    /// `(namespace, keyspace)` pairs whose catalog and data objects were physically removed.
    pub purged_keyspaces: Vec<(String, String)>,
    /// Total object-store objects deleted during this pass.
    pub deleted_objects: usize,
}

/// Lists all keyspace schemas across every namespace in `generation`, in deterministic order.
pub async fn list_all_keyspace_schemas(
    store: &impl ObjectStore,
    generation: NonZeroU64,
) -> Result<Vec<KeyspaceSchema>, CatalogError> {
    let prefix = parse_catalog_path(format!("gen-{}/keyspaces", generation.get()))?;
    let slash_prefix = format!("{}/", prefix.as_str());
    let mut start_after: Option<ObjectPath> = None;
    let mut pairs = BTreeSet::new();
    let mut exhausted = false;
    for _ in 0..MAX_LIST_PAGES {
        let metas = store.list(Some(&prefix), start_after.as_ref()).await?;
        if metas.is_empty() {
            exhausted = true;
            break;
        }
        collect_schema_pairs(&metas, &slash_prefix, &mut pairs);
        let next_cursor = metas.last().map(|m| m.path.clone());
        if next_cursor.as_ref() <= start_after.as_ref() {
            return Err(StoreError::Unavailable(
                "non-monotonic cursor while listing keyspace schemas".to_owned(),
            )
            .into());
        }
        start_after = next_cursor;
    }
    if !exhausted {
        return Err(StoreError::Unavailable(
            "keyspace schema listing exceeded pagination safety bound".to_owned(),
        )
        .into());
    }
    let mut out = Vec::with_capacity(pairs.len());
    for (ns, ks) in pairs {
        match load_keyspace_schema(store, generation, &ns, &ks).await {
            Ok((schema, _)) => out.push(schema),
            Err(CatalogError::KeyspaceNotFound { .. }) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(out)
}

fn collect_schema_pairs(
    metas: &[strata_substrate::ObjectMeta],
    slash_prefix: &str,
    pairs: &mut BTreeSet<(String, String)>,
) {
    for meta in metas {
        let rest = meta.path.as_str().strip_prefix(slash_prefix).unwrap_or("");
        if let Some(stem) = rest.strip_suffix("/schema.json")
            && let Some((ns, ks)) = stem.split_once('/')
            && !ns.is_empty()
            && !ks.is_empty()
            && !ks.contains('/')
        {
            pairs.insert((ns.to_owned(), ks.to_owned()));
        }
    }
}

/// Physically purges every soft-dropped keyspace whose `purge_after_ms <= now_ms` (and resumes
/// any interrupted `Purging` keyspaces).
pub async fn purge_expired_dropped_keyspaces<E: Env>(
    env: &E,
    generation: NonZeroU64,
    now_ms: u64,
) -> Result<PurgeReport, CatalogError> {
    let store = env.primary_store();
    let schemas = list_all_keyspace_schemas(store, generation).await?;
    let mut report = PurgeReport::default();

    for schema in schemas {
        if !is_purge_candidate(&schema, now_ms) {
            continue;
        }
        if let Some(deleted) =
            purge_expired_keyspace(env, generation, &schema.namespace, &schema.keyspace, now_ms)
                .await?
        {
            report.deleted_objects = report.deleted_objects.saturating_add(deleted);
            report
                .purged_keyspaces
                .push((schema.namespace, schema.keyspace));
        }
    }
    Ok(report)
}

/// Atomically fences and physically purges one `(namespace, keyspace)` if it is `Purging` or
/// `Dropped` with `purge_after_ms <= now_ms`.
///
/// Returns `Ok(Some(deleted_objects))` if the keyspace was physically purged, or `Ok(None)` if
/// the keyspace was active, still in its grace window, already removed, or won by a concurrent
/// `UndropKeyspace` CAS.
pub async fn purge_expired_keyspace<E: Env>(
    env: &E,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    now_ms: u64,
) -> Result<Option<usize>, CatalogError> {
    validate_keyspace_name(namespace, keyspace)?;
    let store = env.primary_store();
    let Some(fenced) =
        fence_keyspace_for_purge(store, generation, namespace, keyspace, now_ms).await?
    else {
        return Ok(None);
    };
    purge_fenced_keyspace(store, generation, &fenced).await
}

fn is_purge_candidate(schema: &KeyspaceSchema, now_ms: u64) -> bool {
    match schema.state {
        KeyspaceState::Active => false,
        KeyspaceState::Purging => true,
        KeyspaceState::Dropped => schema.purge_after_ms.is_some_and(|p| p <= now_ms),
    }
}

async fn fence_keyspace_for_purge(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    now_ms: u64,
) -> Result<Option<KeyspaceSchema>, CatalogError> {
    let (current, token) = match load_keyspace_schema(store, generation, namespace, keyspace).await
    {
        Ok(loaded) => loaded,
        Err(CatalogError::KeyspaceNotFound { .. }) => return Ok(None),
        Err(err) => return Err(err),
    };
    match current.state {
        KeyspaceState::Active => Ok(None),
        KeyspaceState::Purging => Ok(Some(current)),
        KeyspaceState::Dropped => {
            if current.purge_after_ms.is_none_or(|p| p > now_ms) {
                return Ok(None);
            }
            let mut next = current.clone();
            next.state = KeyspaceState::Purging;
            next.state_version = current
                .state_version
                .checked_add(1)
                .ok_or_else(|| CatalogError::InvalidSchema("state_version overflow".to_owned()))?;
            next.updated_at_ms = now_ms.max(current.updated_at_ms.saturating_add(1));
            match update_keyspace_schema(store, &token, &current, &next).await {
                Ok(_) => Ok(Some(next)),
                Err(
                    CatalogError::VersionConflict { .. } | CatalogError::KeyspaceNotFound { .. },
                ) => Ok(None),
                Err(err) => Err(err),
            }
        }
    }
}

async fn purge_fenced_keyspace(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    fenced: &KeyspaceSchema,
) -> Result<Option<usize>, CatalogError> {
    let namespace = &fenced.namespace;
    let keyspace = &fenced.keyspace;
    let mut deleted = 0_usize;

    // 1. Delete partition data objects (SSTs, manifests, archive) and heads for routed partitions.
    let Some(part_deleted) = delete_routed_partitions(store, generation, fenced).await? else {
        return Ok(None);
    };
    deleted = deleted.saturating_add(part_deleted);

    // 2. Delete consumer records and markers strictly within this keyspace's consumer directory.
    let consumer_prefix = parse_catalog_path(format!(
        "gen-{}/consumers/{namespace}/{keyspace}",
        generation.get()
    ))?;
    deleted = deleted.saturating_add(delete_prefix_objects(store, &consumer_prefix, None).await?);

    // 3. Delete all catalog objects under the keyspace except `schema.json`.
    let ks_prefix = parse_catalog_path(format!(
        "gen-{}/keyspaces/{namespace}/{keyspace}",
        generation.get()
    ))?;
    let schema_obj = schema_path(generation, namespace, keyspace)?;
    deleted =
        deleted.saturating_add(delete_prefix_objects(store, &ks_prefix, Some(&schema_obj)).await?);

    // 4. Re-verify `schema.json` still belongs to this fenced keyspace before deleting it last.
    match load_keyspace_schema(store, generation, namespace, keyspace).await {
        Ok((cur, _))
            if cur.state == KeyspaceState::Purging && cur.keyspace_id == fenced.keyspace_id =>
        {
            if delete_ignore_not_found(store, &schema_obj).await? {
                deleted = deleted.saturating_add(1);
            }
            Ok(Some(deleted))
        }
        Err(CatalogError::KeyspaceNotFound { .. }) => Ok(Some(deleted)),
        Ok(_) => Ok(None),
        Err(err) => Err(err),
    }
}

async fn delete_routed_partitions(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    fenced: &KeyspaceSchema,
) -> Result<Option<usize>, CatalogError> {
    let routing =
        match load_latest_routing(store, generation, &fenced.namespace, &fenced.keyspace).await {
            Ok((routing, _)) => routing,
            Err(CatalogError::RoutingNotFound { .. }) => return Ok(Some(0)),
            Err(err) => return Err(err),
        };
    if routing.keyspace_id != fenced.keyspace_id {
        return Ok(None);
    }
    let mut deleted = 0_usize;
    for part in &routing.partitions {
        validate_partition_id_segment(&part.partition_id)?;
        let data_prefix = parse_catalog_path(format!(
            "gen-{}/partitions/{}",
            generation.get(),
            part.partition_id
        ))?;
        deleted = deleted.saturating_add(delete_prefix_objects(store, &data_prefix, None).await?);
        let head_prefix = parse_catalog_path(format!("partitions/{}", part.partition_id))?;
        deleted = deleted.saturating_add(delete_prefix_objects(store, &head_prefix, None).await?);
    }
    Ok(Some(deleted))
}

fn validate_partition_id_segment(partition_id: &str) -> Result<(), CatalogError> {
    if partition_id.is_empty()
        || partition_id == "."
        || partition_id == ".."
        || partition_id.contains('/')
        || partition_id.contains('\\')
    {
        return Err(CatalogError::InvalidName(format!(
            "invalid partition_id {partition_id:?} in routing table"
        )));
    }
    Ok(())
}

async fn delete_prefix_objects(
    store: &impl ObjectStore,
    prefix: &ObjectPath,
    skip: Option<&ObjectPath>,
) -> Result<usize, CatalogError> {
    let slash_prefix = format!("{}/", prefix.as_str());
    let mut deleted = 0_usize;
    let mut start_after: Option<ObjectPath> = None;
    let mut exhausted = false;
    for _ in 0..MAX_LIST_PAGES {
        let metas = store.list(Some(prefix), start_after.as_ref()).await?;
        if metas.is_empty() {
            exhausted = true;
            break;
        }
        for meta in &metas {
            if !path_within_directory(&meta.path, prefix, &slash_prefix) {
                continue;
            }
            if skip.is_some_and(|s| s == &meta.path) {
                continue;
            }
            if delete_ignore_not_found(store, &meta.path).await? {
                deleted = deleted.saturating_add(1);
            }
        }
        let next_cursor = metas.last().map(|m| m.path.clone());
        if next_cursor.as_ref() <= start_after.as_ref() {
            return Err(StoreError::Unavailable(
                "non-monotonic cursor while deleting prefix objects".to_owned(),
            )
            .into());
        }
        start_after = next_cursor;
    }
    if !exhausted {
        return Err(StoreError::Unavailable(
            "prefix deletion exceeded pagination safety bound".to_owned(),
        )
        .into());
    }
    Ok(deleted)
}

fn path_within_directory(path: &ObjectPath, prefix: &ObjectPath, slash_prefix: &str) -> bool {
    path == prefix || path.as_str().starts_with(slash_prefix)
}

async fn delete_ignore_not_found(
    store: &impl ObjectStore,
    path: &ObjectPath,
) -> Result<bool, CatalogError> {
    match store.delete(path).await {
        Ok(()) => Ok(true),
        Err(StoreError::NotFound(_)) => Ok(false),
        Err(err) => Err(err.into()),
    }
}
