//! Mounted partition backend abstraction (`Full` replicated log vs. stateless `oblog`).

use std::sync::Arc;

use bytes::Bytes;
use strata_node::coord::PartitionState;
use strata_node::doc::PartitionDocumentStore;
use strata_node::repl::{ReplicaState, owner::OwnerProgress};
use tokio::sync::{Mutex, watch};

use crate::archive_runtime::durability::ArchiveDurability;
use crate::env::PartitionEnv;
use crate::grpc::StatelessRuntime;

/// Backend hosted by one dynamically mounted partition (`Full` replicated log or stateless `oblog`).
pub(crate) enum MountedBackend {
    Full {
        env: Arc<PartitionEnv>,
        replica: Arc<ReplicaState>,
        store: Arc<Mutex<PartitionDocumentStore>>,
        archive_durability: Arc<ArchiveDurability>,
        owner_progress: watch::Receiver<OwnerProgress>,
    },
    Stateless {
        runtime: StatelessRuntime,
    },
}

/// One dynamically mounted active partition hosted by this node.
pub struct MountedPartition {
    pub namespace: String,
    pub keyspace: String,
    pub partition_id: String,
    pub min_key: Bytes,
    pub max_key: Bytes,
    pub(crate) backend: MountedBackend,
}

/// Borrowed `(env, replica, store)` triple for a mounted `Full` partition.
pub type FullMountedRefs<'a> = (
    &'a Arc<PartitionEnv>,
    &'a Arc<ReplicaState>,
    &'a Arc<Mutex<PartitionDocumentStore>>,
);

impl MountedPartition {
    /// Returns `true` when `encoded_key` lies within `[min_key, max_key)` (`max_key` empty = ∞).
    #[must_use]
    pub fn covers_key(&self, encoded_key: &[u8]) -> bool {
        encoded_key >= self.min_key.as_ref()
            && (self.max_key.is_empty() || encoded_key < self.max_key.as_ref())
    }

    /// Returns `(env, replica, store)` when this partition runs on the `Full` tier profile.
    #[must_use]
    pub fn as_full(&self) -> Option<FullMountedRefs<'_>> {
        match &self.backend {
            MountedBackend::Full {
                env,
                replica,
                store,
                ..
            } => Some((env, replica, store)),
            MountedBackend::Stateless { .. } => None,
        }
    }

    /// Returns the per-partition [`ArchiveDurability`] tracker for a mounted `Full` partition.
    #[must_use]
    pub(crate) fn full_archive_durability(&self) -> Option<&Arc<ArchiveDurability>> {
        match &self.backend {
            MountedBackend::Full {
                archive_durability, ..
            } => Some(archive_durability),
            MountedBackend::Stateless { .. } => None,
        }
    }

    /// Returns the lock-free [`OwnerProgress`] receiver for a mounted `Full` partition (`H1`).
    #[must_use]
    pub(crate) fn full_owner_progress(&self) -> Option<&watch::Receiver<OwnerProgress>> {
        match &self.backend {
            MountedBackend::Full { owner_progress, .. } => Some(owner_progress),
            MountedBackend::Stateless { .. } => None,
        }
    }

    /// Returns the [`StatelessRuntime`] when this partition runs on `object` or `memory-object`.
    #[must_use]
    pub fn as_stateless(&self) -> Option<&StatelessRuntime> {
        match &self.backend {
            MountedBackend::Stateless { runtime, .. } => Some(runtime),
            MountedBackend::Full { .. } => None,
        }
    }

    /// Returns `true` when this partition runs on a stateless `object`/`memory-object` profile.
    #[must_use]
    pub const fn is_stateless(&self) -> bool {
        matches!(self.backend, MountedBackend::Stateless { .. })
    }

    /// Returns `true` when this partition's local owner has stepped down or been fenced.
    pub async fn is_stepped_down(&self) -> bool {
        match &self.backend {
            MountedBackend::Full { store, .. } => store.lock().await.owner().is_stepped_down(),
            MountedBackend::Stateless { runtime, .. } => {
                runtime.owner.lock().await.is_stepped_down()
            }
        }
    }

    /// Returns `true` when this partition is mounted, `Active`, and not stepped down.
    pub async fn is_live_active(&self) -> bool {
        match &self.backend {
            MountedBackend::Full { store, .. } => {
                let guard = store.lock().await;
                guard.owner().head().state == PartitionState::Active
                    && !guard.owner().is_stepped_down()
            }
            MountedBackend::Stateless { runtime, .. } => {
                let guard = runtime.owner.lock().await;
                guard.head().state == PartitionState::Active && !guard.is_stepped_down()
            }
        }
    }

    /// Steps down or fences the local partition owner.
    pub async fn step_down_and_stop(&self) {
        match &self.backend {
            MountedBackend::Full { store, .. } => {
                store.lock().await.owner_mut().step_down();
            }
            MountedBackend::Stateless { runtime } => {
                runtime.owner.lock().await.mark_fenced();
            }
        }
    }

    /// Hot-reloads schema limits (`default_ttl_s`, `max_group_bytes`) on `Full` partitions.
    /// Stateless partitions read schema limits directly from `ctx.index_schemas`.
    pub async fn update_schema_limits(
        &self,
        default_ttl_s: Option<u32>,
        max_group_bytes: Option<u64>,
    ) {
        if let MountedBackend::Full { store, .. } = &self.backend {
            let mut guard = store.lock().await;
            guard.update_schema_limits(default_ttl_s, max_group_bytes);
        }
    }

    /// Samples the latest mutation/commit log position without blocking on contended locks.
    #[must_use]
    pub fn live_tip_nonblocking(&self) -> Option<u64> {
        match &self.backend {
            MountedBackend::Full { store, .. } => store
                .try_lock()
                .ok()
                .map(|g| g.last_mutation_position().0.max(g.owner().commit_index().0)),
            MountedBackend::Stateless { runtime, .. } => {
                runtime.owner.try_lock().ok().map(|g| g.commit_index().0)
            }
        }
    }
}
