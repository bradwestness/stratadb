//! Idempotent zero-copy child v1 SST manifest publication for metadata-only splits (`I7`).

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition, ObjectStore, PutMode, StoreError};

use crate::catalog::decode_hex;
use crate::coord::KeyRangeHex;
use crate::repl::crc32c;
use crate::sst::manifest::{CurrentManifest, ManifestScope, SstManifest, SstRef};

use super::error::SplitError;

/// Publishes a zero-copy v1 [`SstManifest`] and `current` pointer for one split child partition,
/// inheriting only those parent [`SstRef`]s whose key bounds overlap `child_range`.
///
/// Fully idempotent on retries: if `m-000000000001.json` or `current` already exists with
/// identical content, confirms and returns cleanly without copying any SST objects.
#[allow(clippy::too_many_arguments)]
pub async fn publish_inherited_child_manifest<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    child_partition_id: &str,
    child_epoch: Epoch,
    child_range: &KeyRangeHex,
    parent_partition_id: &str,
    parent_manifest: Option<&SstManifest>,
    updated_at_ms: u64,
    write_nonce: u64,
) -> Result<SstManifest, SplitError> {
    let scope = ManifestScope::new(generation, child_partition_id)?;
    let child_min = decode_hex(&child_range.min_key_hex)?;
    let child_max = decode_hex(&child_range.max_key_hex)?;

    let (levels, inherited_partitions, applied_hlc_us) = match parent_manifest {
        Some(parent) => {
            let filtered = filter_overlapping_levels(&parent.levels, &child_min, &child_max);
            let referenced: BTreeSet<&str> = filtered
                .iter()
                .flatten()
                .map(|r| r.source_partition_id.as_str())
                .collect();
            let mut lineage = parent.inherited_partitions.clone();
            lineage.insert(parent_partition_id.to_owned());
            lineage.retain(|pid| referenced.contains(pid.as_str()));
            (filtered, lineage, parent.applied_hlc_us)
        }
        None => (Vec::new(), BTreeSet::new(), 0),
    };

    let child_manifest = SstManifest::inherited_split_child(
        &scope,
        child_epoch,
        applied_hlc_us,
        inherited_partitions,
        child_range.clone(),
        levels,
    );
    let manifest_path = scope.manifest_path(NonZeroU64::MIN)?;
    let manifest_bytes = Bytes::from(
        serde_json::to_vec(&child_manifest)
            .map_err(|e| SplitError::InvalidRequest(format!("encode child manifest: {e}")))?,
    );
    let manifest_crc = crc32c(&manifest_bytes);
    put_idempotent_create(store, &manifest_path, &manifest_bytes, "child manifest v1").await?;

    let current = CurrentManifest {
        generation,
        partition_id: child_partition_id.to_owned(),
        manifest_version: 1,
        writer_epoch: child_epoch,
        applied_position: LogPosition(1),
        updated_at_ms: updated_at_ms.max(1),
        reserved_through: 1,
        manifest_crc32c: Some(manifest_crc),
        write_nonce,
    };
    let current_path = scope.current_path()?;
    let current_bytes = Bytes::from(
        serde_json::to_vec(&current)
            .map_err(|e| SplitError::InvalidRequest(format!("encode child current: {e}")))?,
    );
    put_current_idempotent(store, &current_path, &current_bytes, &current).await?;
    Ok(child_manifest)
}

fn filter_overlapping_levels(
    parent_levels: &[Vec<SstRef>],
    child_min: &[u8],
    child_max: &[u8],
) -> Vec<Vec<SstRef>> {
    let mut out = Vec::with_capacity(parent_levels.len());
    for level in parent_levels {
        let kept: Vec<SstRef> = level
            .iter()
            .filter(|table| {
                table.max_key.as_ref() >= child_min
                    && (child_max.is_empty() || table.min_key.as_ref() < child_max)
            })
            .cloned()
            .collect();
        out.push(kept);
    }
    while out.last().is_some_and(Vec::is_empty) {
        out.pop();
    }
    out
}

async fn put_idempotent_create<S: ObjectStore>(
    store: &S,
    path: &strata_substrate::ObjectPath,
    body: &Bytes,
    label: &str,
) -> Result<(), SplitError> {
    match store.put(path, body.clone(), PutMode::Create).await {
        Ok(_) => Ok(()),
        Err(
            StoreError::AlreadyExists(_)
            | StoreError::Precondition(_)
            | StoreError::Indeterminate(_),
        ) => {
            let existing = store.get_for_readback(path, None).await?;
            if existing.bytes == *body {
                Ok(())
            } else {
                Err(SplitError::Conflict(format!(
                    "{label} at {path} already exists with different bytes"
                )))
            }
        }
        Err(err) => Err(err.into()),
    }
}

async fn put_current_idempotent<S: ObjectStore>(
    store: &S,
    path: &strata_substrate::ObjectPath,
    body: &Bytes,
    expected: &CurrentManifest,
) -> Result<(), SplitError> {
    match store.put(path, body.clone(), PutMode::Create).await {
        Ok(_) => Ok(()),
        Err(
            StoreError::AlreadyExists(_)
            | StoreError::Precondition(_)
            | StoreError::Indeterminate(_),
        ) => {
            let existing = store.get_for_readback(path, None).await?;
            let current: CurrentManifest = serde_json::from_slice(&existing.bytes)
                .map_err(|e| SplitError::Conflict(format!("corrupt child current: {e}")))?;
            if current.partition_id == expected.partition_id && current.manifest_version >= 1 {
                Ok(())
            } else {
                Err(SplitError::Conflict(format!(
                    "child current at {path} conflicts with expected v1"
                )))
            }
        }
        Err(err) => Err(err.into()),
    }
}
