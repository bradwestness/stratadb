//! Dynamic multi-keyspace & multi-partition runtime registry (`PartitionRegistry`).
//!
//! Allows a running `strata-node` to host multiple keyspaces, consumer internal keyspaces
//! (`{ks}.leases.{c}`, `{ks}.deadletter.{c}`), and live post-split child partitions
//! (`left_child_id`, `right_child_id`) concurrently across `full`, `object`, and `memory-object`
//! tier profiles.

mod lifecycle;
mod mounted;
mod opener;
mod split_recovery;

pub use mounted::{MountedBackend, MountedPartition};

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use strata_node::catalog::{CatalogError, KeyspaceSchema, load_keyspace_schema};
use strata_node::coord::{PartitionHead, PartitionState, load_head};
use strata_node::doc::DocStoreConfig;
use strata_node::split::SplitOutcome;
use strata_substrate::{Env, VersionToken};
use tokio::sync::{Mutex, RwLock};

use crate::env::ServerEnv;
use crate::grpc::ServerContext;
use crate::runtime::oblog_runtime::sync_oblog_owned_liveness;

use self::lifecycle::doc_config_from_schema;
use self::opener::open_and_activate_partition;

#[derive(Default)]
struct RegistryInner {
    by_id: BTreeMap<String, Arc<MountedPartition>>,
    by_keyspace: BTreeMap<(String, String), Vec<String>>,
    /// Per-keyspace soft-drop cache (`(ns, ks) -> Some(purge_after_ms)` when dropped).
    dropped_keyspaces: BTreeMap<(String, String), Option<u64>>,
}

/// Thread-safe dynamic partition registry mounted inside [`ServerContext`].
#[derive(Default)]
pub struct PartitionRegistry {
    inner: RwLock<RegistryInner>,
    mount_lock: Mutex<()>,
}

impl PartitionRegistry {
    /// Returns the mounted partition with `partition_id`, if any.
    pub async fn find_by_id(&self, partition_id: &str) -> Option<Arc<MountedPartition>> {
        self.inner.read().await.by_id.get(partition_id).cloned()
    }

    /// Returns `true` when `partition_id` is still registered with the exact same mounted instance.
    pub async fn is_same_mount(&self, partition_id: &str, part: &Arc<MountedPartition>) -> bool {
        self.inner
            .read()
            .await
            .by_id
            .get(partition_id)
            .is_some_and(|cur| Arc::ptr_eq(cur, part))
    }

    /// Returns all active mounted partitions for `(namespace, keyspace)` ordered by `min_key`.
    pub async fn list_for_keyspace(
        &self,
        namespace: &str,
        keyspace: &str,
    ) -> Vec<Arc<MountedPartition>> {
        let guard = self.inner.read().await;
        let Some(ids) = guard
            .by_keyspace
            .get(&(namespace.to_owned(), keyspace.to_owned()))
        else {
            return Vec::new();
        };
        let mut out: Vec<Arc<MountedPartition>> = ids
            .iter()
            .filter_map(|id| guard.by_id.get(id).cloned())
            .collect();
        out.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        out
    }

    /// Returns all currently active mounted partitions across all dynamic keyspaces.
    pub async fn list_all_active(&self) -> Vec<Arc<MountedPartition>> {
        let guard = self.inner.read().await;
        collect_active_partitions(&guard)
    }

    /// Returns active mounted partitions without blocking when the registry lock is contended.
    #[must_use]
    pub fn list_all_active_nonblocking(&self) -> Vec<Arc<MountedPartition>> {
        self.inner
            .try_read()
            .map_or_else(|_| Vec::new(), |guard| collect_active_partitions(&guard))
    }
}

fn collect_active_partitions(guard: &RegistryInner) -> Vec<Arc<MountedPartition>> {
    let mut out = Vec::new();
    for ids in guard.by_keyspace.values() {
        for id in ids {
            if let Some(part) = guard.by_id.get(id) {
                out.push(Arc::clone(part));
            }
        }
    }
    out
}

impl PartitionRegistry {
    /// Returns `true` if this registry hosts at least one active partition for `(ns, ks)`.
    pub async fn has_keyspace(&self, namespace: &str, keyspace: &str) -> bool {
        self.inner
            .read()
            .await
            .by_keyspace
            .get(&(namespace.to_owned(), keyspace.to_owned()))
            .is_some_and(|v| !v.is_empty())
    }

    /// Finds the active mounted partition for `(namespace, keyspace)` covering `encoded_key`.
    pub async fn find_for_key(
        &self,
        namespace: &str,
        keyspace: &str,
        encoded_key: &[u8],
    ) -> Option<Arc<MountedPartition>> {
        let parts = self.list_for_keyspace(namespace, keyspace).await;
        parts.into_iter().find(|p| p.covers_key(encoded_key))
    }

    /// Removes a partition ID (e.g. a split parent) from active keyspace lookup while leaving
    /// `by_id` intact if historical feeds still read it until physical purge.
    pub async fn deactivate_in_keyspace(
        &self,
        namespace: &str,
        keyspace: &str,
        partition_id: &str,
    ) {
        let mut guard = self.inner.write().await;
        if let Some(ids) = guard
            .by_keyspace
            .get_mut(&(namespace.to_owned(), keyspace.to_owned()))
        {
            ids.retain(|id| id != partition_id);
        }
    }

    /// Unmounts all partitions belonging to `(namespace, keyspace)` (including deactivated split
    /// parents in `by_id`), serialized under `mount_lock`, stepping down every owner before
    /// removing their local journal dirs.
    pub async fn unmount_keyspace_with_env(
        &self,
        env: Option<&ServerEnv>,
        namespace: &str,
        keyspace: &str,
    ) {
        let _mount_guard = self.mount_lock.lock().await;
        self.unmount_keyspace_locked(env, namespace, keyspace).await;
    }

    /// Steps down and stops all dynamically mounted partitions during graceful node shutdown.
    pub async fn unmount_all_on_shutdown(&self) {
        let _mount_guard = self.mount_lock.lock().await;
        let parts: Vec<Arc<MountedPartition>> = {
            let mut guard = self.inner.write().await;
            guard.by_keyspace.clear();
            std::mem::take(&mut guard.by_id).into_values().collect()
        };
        for part in parts {
            part.step_down_and_stop().await;
        }
    }

    pub(super) async fn unmount_keyspace_locked(
        &self,
        env: Option<&ServerEnv>,
        namespace: &str,
        keyspace: &str,
    ) {
        let removed_parts: Vec<Arc<MountedPartition>> = {
            let mut guard = self.inner.write().await;
            let key = (namespace.to_owned(), keyspace.to_owned());
            guard.by_keyspace.remove(&key);
            guard.dropped_keyspaces.remove(&key);
            let matching_ids: Vec<String> = guard
                .by_id
                .iter()
                .filter(|(_, p)| p.namespace == namespace && p.keyspace == keyspace)
                .map(|(id, _)| id.clone())
                .collect();
            matching_ids
                .into_iter()
                .filter_map(|id| guard.by_id.remove(&id))
                .collect()
        };
        let mut full_ids = Vec::new();
        for part in &removed_parts {
            part.step_down_and_stop().await;
            if !part.is_stateless() {
                full_ids.push(part.partition_id.clone());
            }
        }
        drop(removed_parts);
        if let Some(env) = env {
            for pid in full_ids {
                env.remove_dynamic_partition_log(&pid);
            }
        }
    }

    /// Unmounts all partitions belonging to `(namespace, keyspace)` from the in-memory registry.
    pub async fn unmount_keyspace(&self, namespace: &str, keyspace: &str) {
        self.unmount_keyspace_with_env(None, namespace, keyspace)
            .await;
    }

    /// Updates the in-memory drop cache for `(namespace, keyspace)`.
    pub async fn set_keyspace_dropped(
        &self,
        namespace: &str,
        keyspace: &str,
        purge_after_ms: Option<u64>,
    ) {
        self.inner
            .write()
            .await
            .dropped_keyspaces
            .insert((namespace.to_owned(), keyspace.to_owned()), purge_after_ms);
    }

    /// Returns cached `Some(purge_after_ms)` if `(namespace, keyspace)` is known soft-dropped.
    pub async fn cached_drop_state(&self, namespace: &str, keyspace: &str) -> Option<u64> {
        self.inner
            .read()
            .await
            .dropped_keyspaces
            .get(&(namespace.to_owned(), keyspace.to_owned()))
            .copied()
            .flatten()
    }

    /// Hot-reloads `default_ttl_s` and `max_group_bytes` on every mounted partition of `(ns, ks)`.
    pub async fn update_keyspace_limits(
        &self,
        namespace: &str,
        keyspace: &str,
        default_ttl_s: Option<u32>,
        max_group_bytes: Option<u64>,
    ) {
        let parts = self.list_for_keyspace(namespace, keyspace).await;
        for part in parts {
            part.update_schema_limits(default_ttl_s, max_group_bytes)
                .await;
        }
    }

    /// Mounts and activates a single partition owned by `ctx.node_id` (idempotent by `partition_id`).
    pub async fn mount_partition(
        &self,
        ctx: &ServerContext,
        namespace: &str,
        keyspace: &str,
        head: PartitionHead,
        token: VersionToken,
        doc_cfg: DocStoreConfig,
    ) -> Result<Option<Arc<MountedPartition>>> {
        let pid = head.partition_id.clone();
        if let Some(existing) = self
            .reuse_existing_mount(&pid, namespace, keyspace, false)
            .await?
        {
            return Ok(Some(existing));
        }
        let _mount_guard = self.mount_lock.lock().await;
        if let Some(existing) = self
            .reuse_existing_mount(&pid, namespace, keyspace, true)
            .await?
        {
            return Ok(Some(existing));
        }
        let Some(mounted) =
            open_and_activate_partition(ctx, namespace, keyspace, head, token, doc_cfg).await?
        else {
            return Ok(None);
        };
        let replaced = {
            let mut guard = self.inner.write().await;
            let old = if let Some(existing) = guard.by_id.get(&pid) {
                validate_existing_owner(existing, namespace, keyspace)?;
                guard.by_id.insert(pid.clone(), Arc::clone(&mounted))
            } else {
                guard.by_id.insert(pid.clone(), Arc::clone(&mounted));
                None
            };
            let entry = guard
                .by_keyspace
                .entry((namespace.to_owned(), keyspace.to_owned()))
                .or_default();
            if !entry.contains(&pid) {
                entry.push(pid);
            }
            old
        };
        if let Some(old) = replaced {
            old.step_down_and_stop().await;
        }
        if mounted.is_stateless() {
            sync_oblog_owned_liveness(ctx).await;
        }
        Ok(Some(mounted))
    }

    /// Immediately mounts and activates both child partitions produced by `SplitPartition`
    /// (`left_child_id` and `right_child_id`) when owned by `ctx.node_id`, swapping the parent
    /// out and inserting both children atomically under a single registry write lock.
    pub async fn mount_split_children(
        &self,
        ctx: &ServerContext,
        namespace: &str,
        keyspace: &str,
        schema: Option<&KeyspaceSchema>,
        outcome: &SplitOutcome,
    ) -> Result<()> {
        let doc_cfg = resolve_split_doc_config(ctx, namespace, keyspace, schema).await?;
        let _mount_guard = self.mount_lock.lock().await;
        let mut prepared = Vec::with_capacity(2);
        for child_id in [&outcome.left_child_id, &outcome.right_child_id] {
            if let Some(part) = self
                .prepare_split_child(ctx, namespace, keyspace, child_id, &doc_cfg)
                .await?
            {
                prepared.push(part);
            }
        }
        self.commit_split_children(namespace, keyspace, &outcome.parent_partition_id, &prepared)
            .await?;
        sync_oblog_owned_liveness(ctx).await;
        Ok(())
    }

    async fn prepare_split_child(
        &self,
        ctx: &ServerContext,
        namespace: &str,
        keyspace: &str,
        child_id: &str,
        doc_cfg: &DocStoreConfig,
    ) -> Result<Option<Arc<MountedPartition>>> {
        let (head, token) = load_head(ctx.env.primary_store(), child_id)
            .await
            .with_context(|| format!("load split child head {child_id}"))?;
        if head.state != PartitionState::Active || head.owner != ctx.node_id {
            return Ok(None);
        }
        if let Some(existing) = self.find_by_id(child_id).await
            && !existing.is_stepped_down().await
        {
            validate_existing_owner(&existing, namespace, keyspace)?;
            return Ok(Some(existing));
        }
        open_and_activate_partition(ctx, namespace, keyspace, head, token, doc_cfg.clone()).await
    }

    async fn commit_split_children(
        &self,
        namespace: &str,
        keyspace: &str,
        parent_partition_id: &str,
        prepared: &[Arc<MountedPartition>],
    ) -> Result<()> {
        let mut replaced_old = Vec::new();
        {
            let mut guard = self.inner.write().await;
            for part in prepared {
                if let Some(existing) = guard.by_id.get(&part.partition_id) {
                    validate_existing_owner(existing, namespace, keyspace)?;
                    if !Arc::ptr_eq(existing, part)
                        && let Some(old) = guard
                            .by_id
                            .insert(part.partition_id.clone(), Arc::clone(part))
                    {
                        replaced_old.push(old);
                    }
                } else {
                    guard
                        .by_id
                        .insert(part.partition_id.clone(), Arc::clone(part));
                }
            }
            let entry = guard
                .by_keyspace
                .entry((namespace.to_owned(), keyspace.to_owned()))
                .or_default();
            entry.retain(|id| id != parent_partition_id);
            for part in prepared {
                if !entry.contains(&part.partition_id) {
                    entry.push(part.partition_id.clone());
                }
            }
        }
        for old in replaced_old {
            old.step_down_and_stop().await;
        }
        Ok(())
    }

    async fn reuse_existing_mount(
        &self,
        pid: &str,
        namespace: &str,
        keyspace: &str,
        ensure_active_entry: bool,
    ) -> Result<Option<Arc<MountedPartition>>> {
        let Some(existing) = self.find_by_id(pid).await else {
            return Ok(None);
        };
        validate_existing_owner(&existing, namespace, keyspace)?;
        if !existing.is_live_active().await {
            return Ok(None);
        }
        if ensure_active_entry {
            let mut guard = self.inner.write().await;
            let entry = guard
                .by_keyspace
                .entry((namespace.to_owned(), keyspace.to_owned()))
                .or_default();
            if !entry.iter().any(|id| id == pid) {
                entry.push(pid.to_owned());
            }
        }
        Ok(Some(existing))
    }

    pub(super) async fn tracked_keyspaces(&self) -> BTreeSet<(String, String)> {
        let guard = self.inner.read().await;
        let mut out = BTreeSet::new();
        for key in guard.by_keyspace.keys() {
            out.insert(key.clone());
        }
        for part in guard.by_id.values() {
            out.insert((part.namespace.clone(), part.keyspace.clone()));
        }
        for key in guard.dropped_keyspaces.keys() {
            out.insert(key.clone());
        }
        out
    }
}

pub(super) fn validate_existing_owner(
    existing: &MountedPartition,
    namespace: &str,
    keyspace: &str,
) -> Result<()> {
    ensure!(
        existing.namespace == namespace && existing.keyspace == keyspace,
        "partition_id {:?} already mounted for {}/{} (requested {namespace}/{keyspace})",
        existing.partition_id,
        existing.namespace,
        existing.keyspace
    );
    Ok(())
}

async fn resolve_split_doc_config(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    schema: Option<&KeyspaceSchema>,
) -> Result<DocStoreConfig> {
    if let Some(schema) = schema {
        return Ok(doc_config_from_schema(schema));
    }
    match load_keyspace_schema(
        ctx.env.primary_store(),
        ctx.generation(),
        namespace,
        keyspace,
    )
    .await
    {
        Ok((loaded, _)) => Ok(doc_config_from_schema(&loaded)),
        Err(CatalogError::KeyspaceNotFound { .. })
            if namespace == ctx.namespace && keyspace == ctx.keyspace =>
        {
            Ok(DocStoreConfig::default())
        }
        Err(err) => Err(err).with_context(|| {
            format!("load keyspace schema {namespace}/{keyspace} for split children")
        }),
    }
}
