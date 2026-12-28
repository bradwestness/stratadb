//! Discovers unreachable SSTs and superseded manifests across all partitions (`I10`).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use strata_substrate::{ObjectPath, ObjectStore, StoreError, VersionToken};

use super::mark::{ReachableSet, has_extension, list_all_child_paths};
use super::{CandidateKind, GcError};

/// Lists all unreachable SSTs and superseded immutable manifests across `partitions`.
/// Never includes `manifests/current`, `manifests/cuts/*`, or reserved in-flight manifest versions.
pub(super) async fn inventory_unreachable(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    partitions: &BTreeSet<String>,
    reachable: &ReachableSet,
) -> Result<BTreeMap<ObjectPath, (VersionToken, CandidateKind)>, GcError> {
    let mut unreachable = BTreeMap::new();
    for pid in partitions {
        inventory_partition_tables(store, generation, pid, reachable, &mut unreachable).await?;
        inventory_partition_manifests(store, generation, pid, reachable, &mut unreachable).await?;
        tokio::task::yield_now().await;
    }
    Ok(unreachable)
}

async fn inventory_partition_tables(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    pid: &str,
    reachable: &ReachableSet,
    unreachable: &mut BTreeMap<ObjectPath, (VersionToken, CandidateKind)>,
) -> Result<(), GcError> {
    let prefix = ObjectPath::parse(format!("gen-{generation}/partitions/{pid}/sst"))
        .map_err(|_| GcError::Invalid("invalid partition sst prefix"))?;
    for path in list_all_child_paths(store, &prefix).await? {
        if has_extension(&path, "sst") && !reachable.tables.contains(&path) {
            record_candidate(store, path, CandidateKind::Table, unreachable).await?;
        }
    }
    Ok(())
}

async fn inventory_partition_manifests(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    pid: &str,
    reachable: &ReachableSet,
    unreachable: &mut BTreeMap<ObjectPath, (VersionToken, CandidateKind)>,
) -> Result<(), GcError> {
    let prefix = ObjectPath::parse(format!("gen-{generation}/partitions/{pid}/manifests"))
        .map_err(|_| GcError::Invalid("invalid partition manifests prefix"))?;
    let prefix_slash = format!("{}/", prefix.as_str());
    let reserved = reachable.reserved_ranges.get(pid).copied();
    for path in list_all_child_paths(store, &prefix).await? {
        let Some(version) = parse_manifest_version(&prefix_slash, &path) else {
            continue;
        };
        if reachable.manifests.contains(&path) || is_reserved_in_flight(version, reserved) {
            continue;
        }
        record_candidate(store, path, CandidateKind::Manifest, unreachable).await?;
    }
    Ok(())
}

async fn record_candidate(
    store: &impl ObjectStore,
    path: ObjectPath,
    kind: CandidateKind,
    unreachable: &mut BTreeMap<ObjectPath, (VersionToken, CandidateKind)>,
) -> Result<(), GcError> {
    match store.head(&path).await {
        Ok(meta) => {
            unreachable.insert(path, (meta.token, kind));
            Ok(())
        }
        Err(StoreError::NotFound(_)) => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn is_reserved_in_flight(version: u64, reserved: Option<(u64, u64)>) -> bool {
    reserved
        .is_some_and(|(visible, reserved_through)| version > visible && version <= reserved_through)
}

fn parse_manifest_version(prefix_slash: &str, path: &ObjectPath) -> Option<u64> {
    let name = path.as_str().strip_prefix(prefix_slash)?;
    let digits = name.strip_prefix("m-")?.strip_suffix(".json")?;
    if digits.len() != 12 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok().filter(|&v| v > 0)
}
