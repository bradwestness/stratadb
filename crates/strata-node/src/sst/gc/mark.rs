//! Cluster-wide reachability mark phase across all partitions, cut records, and PITR roots (`I10`).

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroUsize};

use bytes::Buf;
use serde::Deserialize;
use strata_substrate::{ObjectPath, ObjectStore, StoreError};

use crate::coord::error::validate_segment_id;
use crate::doc::ArchivedJournalCut;
use crate::object_io::MetadataIo;
use crate::repl::crc32c;
use crate::sst::manifest::io::read_scoped_current;
use crate::sst::manifest::{MAX_MANIFEST_BYTES, ManifestError, ManifestScope, SstManifest};

use super::{GcError, GcPinnedRoots};

const LIST_PAGE_LIMIT: usize = 256;
const CUT_REFERENCE_BYTES: usize = size_of::<u64>() + size_of::<u32>();
const MAX_JOURNAL_CUT_BYTES: usize = 4096;
const MAX_PITR_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct ReachableSet {
    pub(super) manifests: BTreeSet<ObjectPath>,
    pub(super) tables: BTreeSet<ObjectPath>,
    /// Per-partition `(visible_version, reserved_through)` protecting in-flight reservations.
    pub(super) reserved_ranges: BTreeMap<String, (u64, u64)>,
}

/// Lists all immediate partition IDs beneath `gen-{generation}/partitions/`.
pub(super) async fn discover_partitions(
    store: &impl ObjectStore,
    generation: NonZeroU64,
) -> Result<BTreeSet<String>, GcError> {
    let prefix = ObjectPath::parse(format!("gen-{generation}/partitions"))
        .map_err(|_| GcError::Invalid("invalid generation partitions prefix"))?;
    let prefix_slash = format!("{}/", prefix.as_str());
    let mut partitions = BTreeSet::new();
    let mut continuation = None;
    loop {
        let page = store
            .list_child_prefixes_page(&prefix, continuation.as_deref())
            .await?;
        for child in page.prefixes {
            let trimmed = child.as_str().trim_end_matches('/');
            let Some(pid) = trimmed.strip_prefix(&prefix_slash) else {
                continue;
            };
            if validate_segment_id(pid).is_ok() {
                partitions.insert(pid.to_owned());
            }
        }
        match page.continuation {
            Some(next) if continuation.as_deref() != Some(next.as_str()) => {
                continuation = Some(next);
            }
            Some(_) => return Err(GcError::Invalid("cycling partition prefix listing cursor")),
            None => break,
        }
        tokio::task::yield_now().await;
    }
    Ok(partitions)
}

/// Computes the complete cluster-wide reachable manifest and SST sets.
/// Any unreadable or malformed metadata aborts with an error so GC fails closed.
pub(super) async fn mark_cluster_reachability(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    partitions: &BTreeSet<String>,
    extra_pins: &GcPinnedRoots,
) -> Result<ReachableSet, GcError> {
    let mut reachable = ReachableSet::default();
    reachable.tables.extend(extra_pins.tables.iter().cloned());
    for manifest_path in &extra_pins.manifests {
        mark_extra_manifest(store, generation, manifest_path, &mut reachable).await?;
    }
    for pid in partitions {
        let scope = ManifestScope::new(generation, pid)?;
        mark_partition(store, &scope, &mut reachable).await?;
        tokio::task::yield_now().await;
    }
    mark_pitr_roots(store, generation, &mut reachable).await?;
    Ok(reachable)
}

async fn mark_extra_manifest(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    path: &ObjectPath,
    reachable: &mut ReachableSet,
) -> Result<(), GcError> {
    reachable.manifests.insert(path.clone());
    if let Some(manifest) = read_gc_manifest(store, generation, path, None).await? {
        mark_manifest_tables(&manifest, reachable);
    }
    Ok(())
}

async fn mark_partition(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    reachable: &mut ReachableSet,
) -> Result<(), GcError> {
    mark_current(store, scope, reachable).await?;
    mark_cut_checkpoints(store, scope, reachable).await?;
    mark_journal_cuts(store, scope, reachable).await?;
    Ok(())
}

async fn mark_current(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    reachable: &mut ReachableSet,
) -> Result<(), GcError> {
    let current_path = scope.current_path()?;
    let Some(observed) =
        read_scoped_current(store, scope, &current_path, MetadataIo::Background).await?
    else {
        return Ok(());
    };
    let current = observed.value;
    reachable.reserved_ranges.insert(
        scope.partition_id().to_owned(),
        (current.manifest_version, current.reserved_through),
    );
    let Some(version) = NonZeroU64::new(current.manifest_version) else {
        return Ok(());
    };
    let manifest_path = scope.manifest_path(version)?;
    let checksum = current
        .manifest_crc32c
        .ok_or_else(|| ManifestError::Checksum(manifest_path.clone()))?;
    mark_verified_manifest(
        store,
        scope.generation(),
        &manifest_path,
        checksum,
        reachable,
    )
    .await
}

async fn mark_cut_checkpoints(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    reachable: &mut ReachableSet,
) -> Result<(), GcError> {
    let prefix = ObjectPath::parse(format!(
        "gen-{}/partitions/{}/manifests/cuts",
        scope.generation(),
        scope.partition_id()
    ))
    .map_err(|_| GcError::Invalid("invalid cut checkpoint prefix"))?;
    let paths = list_all_child_paths(store, &prefix).await?;
    for path in paths {
        if !has_extension(&path, "bin") {
            continue;
        }
        let object = store
            .get_for_readback(&path, Some(0..CUT_REFERENCE_BYTES as u64 + 1))
            .await?;
        let (version, checksum) = decode_cut_reference(&object.bytes)?;
        let manifest_path = scope.manifest_path(version)?;
        mark_verified_manifest(
            store,
            scope.generation(),
            &manifest_path,
            checksum,
            reachable,
        )
        .await?;
    }
    Ok(())
}

async fn mark_journal_cuts(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    reachable: &mut ReachableSet,
) -> Result<(), GcError> {
    let prefix = ObjectPath::parse(format!(
        "gen-{}/partitions/{}/journal-cuts",
        scope.generation(),
        scope.partition_id()
    ))
    .map_err(|_| GcError::Invalid("invalid journal cuts prefix"))?;
    let paths = list_all_child_paths(store, &prefix).await?;
    for path in paths {
        if !has_extension(&path, "json") {
            continue;
        }
        let object = store
            .get_for_readback(&path, Some(0..MAX_JOURNAL_CUT_BYTES as u64 + 1))
            .await?;
        if object.bytes.len() > MAX_JOURNAL_CUT_BYTES {
            return Err(GcError::Invalid("journal cut record exceeds size limit"));
        }
        let record: ArchivedJournalCut = serde_json::from_slice(&object.bytes)
            .map_err(|_| GcError::Invalid("malformed archived journal cut"))?;
        let replay = record
            .replay_context(scope)
            .map_err(|_| GcError::Invalid("invalid archived journal cut replay context"))?;
        for (version, checksum) in replay.pinned_manifests() {
            let manifest_path = scope.manifest_path(version)?;
            mark_verified_manifest(
                store,
                scope.generation(),
                &manifest_path,
                checksum,
                reachable,
            )
            .await?;
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct PitrCheckpointRoots {
    #[serde(default)]
    manifests: Vec<ObjectPath>,
    #[serde(default)]
    tables: Vec<ObjectPath>,
}

async fn mark_pitr_roots(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    reachable: &mut ReachableSet,
) -> Result<(), GcError> {
    let prefix = ObjectPath::parse(format!("gen-{generation}/pitr"))
        .map_err(|_| GcError::Invalid("invalid PITR prefix"))?;
    let objects = store.list_for_readback(Some(&prefix), None).await?;
    for meta in objects {
        if !has_extension(&meta.path, "json") {
            continue;
        }
        let object = store
            .get_for_readback(&meta.path, Some(0..MAX_PITR_BYTES as u64 + 1))
            .await?;
        if object.bytes.len() > MAX_PITR_BYTES {
            return Err(GcError::Invalid("PITR checkpoint exceeds size limit"));
        }
        let roots: PitrCheckpointRoots = serde_json::from_slice(&object.bytes)
            .map_err(|_| GcError::Invalid("malformed PITR checkpoint"))?;
        reachable.tables.extend(roots.tables);
        for manifest_path in roots.manifests {
            mark_extra_manifest(store, generation, &manifest_path, reachable).await?;
        }
    }
    Ok(())
}

async fn mark_verified_manifest(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    path: &ObjectPath,
    checksum: u32,
    reachable: &mut ReachableSet,
) -> Result<(), GcError> {
    if !reachable.manifests.insert(path.clone()) {
        return Ok(());
    }
    let Some(manifest) = read_gc_manifest(store, generation, path, Some(checksum)).await? else {
        return Err(StoreError::NotFound(path.clone()).into());
    };
    mark_manifest_tables(&manifest, reachable);
    Ok(())
}

/// Reads an immutable manifest for GC mark reachability.
/// Permits cross-partition `SstRef.source_partition_id` references within the same generation
/// so split children and grandchildren protect inherited parent SSTs (`I10`).
async fn read_gc_manifest(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    path: &ObjectPath,
    expected_crc32c: Option<u32>,
) -> Result<Option<SstManifest>, GcError> {
    let object = match store
        .get_for_readback(path, Some(0..MAX_MANIFEST_BYTES as u64 + 1))
        .await
    {
        Ok(found) => found,
        Err(StoreError::NotFound(_)) if expected_crc32c.is_none() => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    if object.bytes.len() > MAX_MANIFEST_BYTES {
        return Err(ManifestError::TooLarge(MAX_MANIFEST_BYTES).into());
    }
    if let Some(expected) = expected_crc32c
        && crc32c(&object.bytes) != expected
    {
        return Err(ManifestError::Checksum(path.clone()).into());
    }
    let manifest: SstManifest =
        serde_json::from_slice(&object.bytes).map_err(ManifestError::from)?;
    if manifest.generation != generation {
        return Err(ManifestError::Invalid("manifest generation mismatch").into());
    }
    Ok(Some(manifest))
}

fn mark_manifest_tables(manifest: &SstManifest, reachable: &mut ReachableSet) {
    for table in manifest.levels.iter().flatten() {
        reachable.tables.insert(table.path.clone());
    }
}

fn decode_cut_reference(mut bytes: &[u8]) -> Result<(NonZeroU64, u32), GcError> {
    if bytes.len() != CUT_REFERENCE_BYTES {
        return Err(GcError::Invalid("invalid cut checkpoint length"));
    }
    let version = NonZeroU64::new(bytes.get_u64_le())
        .ok_or(GcError::Invalid("zero cut checkpoint version"))?;
    Ok((version, bytes.get_u32_le()))
}

pub(super) fn has_extension(path: &ObjectPath, ext: &str) -> bool {
    path.as_str()
        .rsplit_once('.')
        .is_some_and(|(_, suffix)| suffix == ext)
}

pub(super) async fn list_all_child_paths(
    store: &impl ObjectStore,
    prefix: &ObjectPath,
) -> Result<Vec<ObjectPath>, GcError> {
    let limit = NonZeroUsize::new(LIST_PAGE_LIMIT).expect("nonzero page limit");
    let mut listing = store.child_object_listing(prefix, limit, true);
    let mut results = Vec::new();
    let mut last_cursor: Option<String> = None;
    loop {
        let page = listing.next_page().await?;
        results.extend(page.paths);
        match page.continuation {
            Some(next) if last_cursor.as_deref() != Some(next.as_str()) => {
                last_cursor = Some(next);
            }
            Some(_) => return Err(GcError::Invalid("cycling child object listing cursor")),
            None => break,
        }
        tokio::task::yield_now().await;
    }
    Ok(results)
}
