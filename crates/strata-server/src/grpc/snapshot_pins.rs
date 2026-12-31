//! RAII manifest-pin registry protecting active `Snapshot` and `Watch(include_initial)` cuts
//! from concurrent SST garbage collection (`I10`).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use strata_node::sst::manifest::ManifestScope;
use strata_substrate::ObjectPath;

/// Shared registry of manifest paths pinned by live in-flight snapshot cuts.
#[derive(Clone, Default)]
pub(crate) struct SnapshotPinRegistry {
    next_id: Arc<AtomicU64>,
    pins: Arc<Mutex<BTreeMap<u64, (NonZeroU64, ObjectPath)>>>,
}

impl SnapshotPinRegistry {
    /// Pins `(generation, partition_id, base_version)` until the returned guard is dropped.
    /// Returns `None` when `base_version == 0` (memtable-only cut) or path construction fails.
    #[must_use]
    pub(crate) fn pin_manifest(
        &self,
        generation: NonZeroU64,
        partition_id: &str,
        base_version: u64,
    ) -> Option<SnapshotPinGuard> {
        let version = NonZeroU64::new(base_version)?;
        let scope = ManifestScope::new(generation, partition_id).ok()?;
        let path = scope.manifest_path(version).ok()?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = self
            .pins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(id, (generation, path));
        Some(SnapshotPinGuard {
            id,
            pins: Arc::clone(&self.pins),
        })
    }

    /// Returns all currently pinned manifest paths belonging to `generation` for GC (`I10`).
    #[must_use]
    pub(crate) fn pinned_manifests_for_generation(
        &self,
        generation: NonZeroU64,
    ) -> BTreeSet<ObjectPath> {
        let guard = self
            .pins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .values()
            .filter(|(gen_id, _)| *gen_id == generation)
            .map(|(_, path)| path.clone())
            .collect()
    }
}

/// RAII handle releasing a snapshot manifest pin when dropped.
pub(crate) struct SnapshotPinGuard {
    id: u64,
    pins: Arc<Mutex<BTreeMap<u64, (NonZeroU64, ObjectPath)>>>,
}

impl Drop for SnapshotPinGuard {
    fn drop(&mut self) {
        let mut guard = self
            .pins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::SnapshotPinRegistry;

    #[test]
    fn snapshot_pin_registers_and_releases_on_drop() {
        let reg = SnapshotPinRegistry::default();
        let gen1 = NonZeroU64::MIN;
        let gen2 = NonZeroU64::new(2).unwrap();
        assert!(reg.pin_manifest(gen1, "part-a", 0).is_none());
        let g1 = reg.pin_manifest(gen2, "part-a", 7).expect("pin v7");
        let g2 = reg.pin_manifest(gen2, "part-a", 7).expect("second pin v7");
        assert!(reg.pinned_manifests_for_generation(gen1).is_empty());
        let pinned = reg.pinned_manifests_for_generation(gen2);
        assert_eq!(pinned.len(), 1);
        assert!(pinned.iter().next().unwrap().as_str().contains("gen-2/"));
        drop(g1);
        assert_eq!(reg.pinned_manifests_for_generation(gen2).len(), 1);
        drop(g2);
        assert!(reg.pinned_manifests_for_generation(gen2).is_empty());
    }
}
