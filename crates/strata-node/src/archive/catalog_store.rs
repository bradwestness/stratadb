use bytes::Bytes;
use chrono::{DateTime, Datelike};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

use super::catalog::{CatalogDraft, CatalogError, MAX_CATALOG_BYTES, NodeCatalog};
use super::segment_node_component;

/// Returns the catalog path for the UTC minute containing `at_ms` since the Unix epoch.
pub fn catalog_path(
    generation: u64,
    node_id: &str,
    node_epoch: u64,
    at_ms: u64,
) -> Result<ObjectPath, CatalogError> {
    let prefix = catalog_prefix(generation, node_id, node_epoch)?;
    let minute = i64::try_from(at_ms)
        .ok()
        .and_then(DateTime::from_timestamp_millis)
        .filter(|date| date.year() <= 9999)
        .ok_or(CatalogError::Format(
            "catalog timestamp is outside the UTC path range",
        ))?
        .format("%Y%m%dT%H%M");
    Ok(prefix.child(&format!("{minute}.json"))?)
}

pub(super) fn catalog_prefix(
    generation: u64,
    node_id: &str,
    node_epoch: u64,
) -> Result<ObjectPath, CatalogError> {
    if generation == 0 || node_epoch == 0 {
        return Err(CatalogError::Format(
            "zero catalog generation or node epoch",
        ));
    }
    let node = segment_node_component(node_id)?;
    Ok(ObjectPath::parse(format!(
        "gen-{generation}/catalogs/{node}/{node_epoch}"
    ))?)
}

/// Loads and validates a catalog from the requested UTC minute.
/// A missing minute may be idle or an unpublished hint.
pub async fn load_catalog<S: ObjectStore>(
    store: &S,
    generation: u64,
    node_id: &str,
    node_epoch: u64,
    at_ms: u64,
) -> Result<Option<NodeCatalog>, CatalogError> {
    let path = catalog_path(generation, node_id, node_epoch, at_ms)?;
    load_catalog_at_path(store, generation, &path).await
}

pub(super) async fn load_catalog_at_path<S: ObjectStore>(
    store: &S,
    generation: u64,
    path: &ObjectPath,
) -> Result<Option<NodeCatalog>, CatalogError> {
    match store.get(path, Some(0..MAX_CATALOG_BYTES as u64 + 1)).await {
        Ok(object) => Ok(Some(decode_catalog(&object.bytes, generation, path)?)),
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// Publishes a nonempty catalog with a create-only write. An idle bucket emits no PUT.
///
/// Readback after an ambiguous create or a collision must match the serialized bytes.
/// Different contents in an occupied bucket return a conflict.
pub async fn publish_catalog<S: ObjectStore>(
    store: &S,
    generation: u64,
    draft: &CatalogDraft,
) -> Result<Option<ObjectPath>, CatalogError> {
    let catalog = draft.catalog();
    catalog.validate(generation)?;
    let path = catalog_path(
        generation,
        &catalog.node_id,
        catalog.node_epoch,
        catalog.created_at_ms,
    )?;
    if catalog.segments.is_empty() {
        return Ok(None);
    }
    let bytes = Bytes::from(serde_json::to_vec(catalog)?);
    if bytes.len() > MAX_CATALOG_BYTES {
        return Err(CatalogError::TooLarge);
    }
    match store.put(&path, bytes.clone(), PutMode::Create).await {
        Ok(_) => {}
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
            verify_catalog(store, &path, &bytes, None).await?;
        }
        Err(StoreError::Indeterminate(message)) => {
            verify_catalog(store, &path, &bytes, Some(message)).await?;
        }
        Err(err) => return Err(err.into()),
    }
    Ok(Some(path))
}

async fn verify_catalog<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
    intended: &Bytes,
    ambiguous: Option<String>,
) -> Result<(), CatalogError> {
    let object = store
        .get(path, Some(0..MAX_CATALOG_BYTES as u64 + 1))
        .await
        .map_err(|err| match (ambiguous, err) {
            (Some(message), _) => CatalogError::AmbiguousWrite(message),
            (None, StoreError::Corrupt { .. } | StoreError::Unreadable { .. }) => {
                CatalogError::Conflict(path.clone())
            }
            (None, StoreError::NotFound(_)) => StoreError::Unavailable(format!(
                "catalog at {path} disappeared after a create collision"
            ))
            .into(),
            (None, err) => err.into(),
        })?;
    if object.bytes == *intended {
        Ok(())
    } else {
        Err(CatalogError::Conflict(path.clone()))
    }
}

fn decode_catalog(
    bytes: &[u8],
    generation: u64,
    path: &ObjectPath,
) -> Result<NodeCatalog, CatalogError> {
    if bytes.len() > MAX_CATALOG_BYTES {
        return Err(CatalogError::TooLarge);
    }
    let catalog: NodeCatalog = serde_json::from_slice(bytes)?;
    catalog.validate(generation)?;
    let expected = catalog_path(
        generation,
        &catalog.node_id,
        catalog.node_epoch,
        catalog.created_at_ms,
    )?;
    if *path != expected || catalog.segments.is_empty() {
        return Err(CatalogError::Format(
            "catalog identity or size does not match its path",
        ));
    }
    Ok(catalog)
}
