//! Cluster-wide lineage-aware two-scan garbage collection for base-store SSTs and manifests (`I10`).

mod mark;
mod sweep;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::time::Duration;

use strata_substrate::{Clock, Env, MonoTime, ObjectPath, ObjectStore, StoreError, VersionToken};
use thiserror::Error;

use super::manifest::ManifestError;

/// Default grace period before an unreferenced SST or manifest may be deleted (`1 h`, `I10`).
pub const DEFAULT_GC_GRACE: Duration = Duration::from_secs(3600);

/// Default upper bound on object deletions executed in a single GC sweep.
pub const DEFAULT_GC_MAX_DELETES_PER_SWEEP: usize = 256;

/// Configuration for [`GarbageCollector`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcConfig {
    /// Active cluster generation whose `gen-{g}/partitions/` namespace is swept.
    pub generation: NonZeroU64,
    /// Minimum monotonic age an object must remain continuously unreferenced across two scans.
    pub grace: Duration,
    /// Maximum objects deleted per sweep to bound object-store delete bursts.
    pub max_deletes_per_sweep: usize,
}

impl GcConfig {
    /// Creates a configuration with the default `1 h` grace period and bounded sweep deletes.
    #[must_use]
    pub const fn new(generation: NonZeroU64) -> Self {
        Self {
            generation,
            grace: DEFAULT_GC_GRACE,
            max_deletes_per_sweep: DEFAULT_GC_MAX_DELETES_PER_SWEEP,
        }
    }
}

/// Caller-supplied extra reachability roots (e.g. active `Snapshot` cursors or local
/// reclaimed journal cut manifests not yet mirrored in cloud `journal-cuts/`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcPinnedRoots {
    /// Manifest object paths that must be treated as live roots (their referenced SSTs are also marked).
    pub manifests: BTreeSet<ObjectPath>,
    /// SST object paths that must be treated as live roots.
    pub tables: BTreeSet<ObjectPath>,
}

/// Summary of one completed cluster-wide GC mark-and-sweep pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GcSweepReport {
    pub partitions_scanned: usize,
    pub reachable_manifests: usize,
    pub reachable_tables: usize,
    pub tracked_candidates: usize,
    pub deleted_manifests: usize,
    pub deleted_tables: usize,
}

/// Failure during mark-and-sweep; any error aborts the sweep with zero deletions (`I10`).
#[derive(Debug, Error)]
pub enum GcError {
    #[error("invalid GC configuration or metadata: {0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CandidateKind {
    Table,
    Manifest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TrackedCandidate {
    token: VersionToken,
    first_unreferenced_at: MonoTime,
    kind: CandidateKind,
}

/// Cluster-wide lineage-aware two-scan garbage collector (`I10`).
///
/// Traces every partition's current manifest, cut checkpoints, archived journal cuts,
/// PITR checkpoints, and caller-supplied pinned roots before classifying unreferenced
/// SSTs and superseded manifests. An object is deleted only after appearing unreferenced
/// with an unchanged [`VersionToken`] on at least two separate scans separated by at least
/// `config.grace` (`1 h` default). Any metadata read or parse error aborts the sweep with
/// zero deletions.
pub struct GarbageCollector {
    config: GcConfig,
    candidates: BTreeMap<ObjectPath, TrackedCandidate>,
}

impl GarbageCollector {
    /// Creates a new collector with an empty candidate tracking table.
    pub fn new(config: GcConfig) -> Result<Self, GcError> {
        if config.max_deletes_per_sweep == 0 {
            return Err(GcError::Invalid("max_deletes_per_sweep must be >= 1"));
        }
        Ok(Self {
            config,
            candidates: BTreeMap::new(),
        })
    }

    /// Number of currently tracked unreferenced candidate objects awaiting grace expiry.
    #[must_use]
    pub fn tracked_candidates(&self) -> usize {
        self.candidates.len()
    }

    /// Runs one deterministic cluster-wide mark-and-sweep pass.
    ///
    /// Fails closed (deleting nothing and preserving prior tracking state) if any partition
    /// listing or reachability root cannot be read and validated.
    pub async fn sweep<E: Env>(
        &mut self,
        env: &E,
        extra_pins: &GcPinnedRoots,
    ) -> Result<GcSweepReport, GcError> {
        let store = env.primary_store();
        let partitions = mark::discover_partitions(store, self.config.generation).await?;
        let reachable =
            mark::mark_cluster_reachability(store, self.config.generation, &partitions, extra_pins)
                .await?;
        let unreachable =
            sweep::inventory_unreachable(store, self.config.generation, &partitions, &reachable)
                .await?;

        let now = env.clock().now();
        let eligible = self.update_candidates(&unreachable, now);
        let (deleted_tables, deleted_manifests) = self.delete_eligible(store, &eligible).await?;

        Ok(GcSweepReport {
            partitions_scanned: partitions.len(),
            reachable_manifests: reachable.manifests.len(),
            reachable_tables: reachable.tables.len(),
            tracked_candidates: self.candidates.len(),
            deleted_manifests,
            deleted_tables,
        })
    }

    fn update_candidates(
        &mut self,
        unreachable: &BTreeMap<ObjectPath, (VersionToken, CandidateKind)>,
        now: MonoTime,
    ) -> Vec<(ObjectPath, CandidateKind)> {
        self.candidates
            .retain(|path, _| unreachable.contains_key(path));
        let grace_ns = u64::try_from(self.config.grace.as_nanos()).unwrap_or(u64::MAX);
        let mut eligible = Vec::new();
        for (path, (token, kind)) in unreachable {
            match self.candidates.get_mut(path) {
                None => {
                    // Scan 1: record candidate; never delete on first sighting.
                    self.candidates.insert(
                        path.clone(),
                        TrackedCandidate {
                            token: token.clone(),
                            first_unreferenced_at: now,
                            kind: *kind,
                        },
                    );
                }
                Some(tracked) if tracked.token != *token || tracked.kind != *kind => {
                    tracked.token = token.clone();
                    tracked.first_unreferenced_at = now;
                    tracked.kind = *kind;
                }
                Some(tracked) => {
                    if now.0.saturating_sub(tracked.first_unreferenced_at.0) >= grace_ns {
                        eligible.push((path.clone(), *kind));
                    }
                }
            }
        }
        eligible
    }

    async fn delete_eligible(
        &mut self,
        store: &impl ObjectStore,
        eligible: &[(ObjectPath, CandidateKind)],
    ) -> Result<(usize, usize), GcError> {
        let mut deleted_tables = 0usize;
        let mut deleted_manifests = 0usize;
        for (path, kind) in eligible.iter().take(self.config.max_deletes_per_sweep) {
            match store.delete(path).await {
                Ok(()) | Err(StoreError::NotFound(_)) => {
                    self.candidates.remove(path);
                    match kind {
                        CandidateKind::Table => deleted_tables += 1,
                        CandidateKind::Manifest => deleted_manifests += 1,
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }
        Ok((deleted_tables, deleted_manifests))
    }
}
