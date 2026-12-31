//! Dynamic multi-keyspace & multi-partition runtime registry (`PartitionRegistry`).
//!
//! Allows a running `strata-node` to host multiple keyspaces, consumer internal keyspaces
//! (`{ks}.leases.{c}`, `{ks}.deadletter.{c}`), and live post-split child partitions
//! (`left_child_id`, `right_child_id`) concurrently alongside the primary bootstrap partition.

mod lifecycle;
mod split_recovery;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use strata_node::catalog::{CatalogError, KeyspaceSchema, load_keyspace_schema};
use strata_node::coord::{PartitionHead, PartitionState, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_node::split::SplitOutcome;
use strata_substrate::{Env, VersionToken};
use tokio::sync::{Mutex, RwLock};

use crate::env::{PartitionEnv, ServerEnv};
use crate::grpc::ServerContext;

use self::lifecycle::{decode_head_range, doc_config_from_schema};

/// One dynamically mounted active partition hosted by this node.
pub struct MountedPartition {
    pub namespace: String,
    pub keyspace: String,
    pub partition_id: String,
    pub min_key: Bytes,
    pub max_key: Bytes,
    pub env: Arc<PartitionEnv>,
    pub replica: Arc<ReplicaState>,
    pub store: Arc<Mutex<PartitionDocumentStore>>,
}

impl MountedPartition {
    /// Returns `true` when `encoded_key` lies within `[min_key, max_key)` (`max_key` empty = ∞).
    #[must_use]
    pub fn covers_key(&self, encoded_key: &[u8]) -> bool {
        encoded_key >= self.min_key.as_ref()
            && (self.max_key.is_empty() || encoded_key < self.max_key.as_ref())
    }
}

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
        let mut removed_ids = Vec::with_capacity(removed_parts.len());
        for part in &removed_parts {
            part.store.lock().await.owner_mut().step_down();
            removed_ids.push(part.partition_id.clone());
        }
        // Drop strong `MountedPartition` references before removing local disk journals.
        drop(removed_parts);
        if let Some(env) = env {
            for pid in removed_ids {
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
            let mut guard = part.store.lock().await;
            guard.update_schema_limits(default_ttl_s, max_group_bytes);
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
    ) -> Result<Arc<MountedPartition>> {
        let pid = head.partition_id.clone();
        if let Some(existing) = self
            .reuse_existing_mount(&pid, namespace, keyspace, false)
            .await?
        {
            return Ok(existing);
        }
        let _mount_guard = self.mount_lock.lock().await;
        if let Some(existing) = self
            .reuse_existing_mount(&pid, namespace, keyspace, true)
            .await?
        {
            return Ok(existing);
        }
        let mounted =
            open_and_activate_partition(ctx, namespace, keyspace, head, token, doc_cfg).await?;
        let mut guard = self.inner.write().await;
        if let Some(existing) = guard.by_id.get(&pid) {
            validate_existing_owner(existing, namespace, keyspace)?;
            return Ok(Arc::clone(existing));
        }
        guard.by_id.insert(pid.clone(), Arc::clone(&mounted));
        let entry = guard
            .by_keyspace
            .entry((namespace.to_owned(), keyspace.to_owned()))
            .or_default();
        if !entry.contains(&pid) {
            entry.push(pid);
        }
        Ok(mounted)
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
            let (head, token) = load_head(ctx.env.primary_store(), child_id)
                .await
                .with_context(|| format!("load split child head {child_id}"))?;
            if head.state == PartitionState::Active && head.owner == ctx.node_id {
                if let Some(existing) = self.find_by_id(child_id).await {
                    validate_existing_owner(&existing, namespace, keyspace)?;
                    prepared.push(existing);
                } else {
                    let mounted = open_and_activate_partition(
                        ctx,
                        namespace,
                        keyspace,
                        head,
                        token,
                        doc_cfg.clone(),
                    )
                    .await?;
                    prepared.push(mounted);
                }
            }
        }

        let mut guard = self.inner.write().await;
        for part in &prepared {
            if let Some(existing) = guard.by_id.get(&part.partition_id) {
                validate_existing_owner(existing, namespace, keyspace)?;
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
        entry.retain(|id| id != &outcome.parent_partition_id);
        for part in &prepared {
            if !entry.contains(&part.partition_id) {
                entry.push(part.partition_id.clone());
            }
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
        let is_live_active = {
            let guard = existing.store.lock().await;
            guard.owner().head().state == PartitionState::Active && !guard.owner().is_stepped_down()
        };
        if !is_live_active {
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

pub(super) async fn open_and_activate_partition(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    head: PartitionHead,
    token: VersionToken,
    doc_cfg: DocStoreConfig,
) -> Result<Arc<MountedPartition>> {
    let pid = head.partition_id.clone();
    let (min_key, max_key) = decode_head_range(head.range.as_ref())?;
    let log = ctx
        .env
        .open_dynamic_partition_log(&pid)
        .with_context(|| format!("open log for dynamic partition {pid}"))?;
    let part_env = Arc::new(PartitionEnv::new(Arc::clone(&ctx.env), pid.clone(), log));
    let log_ref = part_env.log_device().context("dynamic partition log")?;
    let replica = Arc::new(
        ReplicaState::open(&pid, log_ref)
            .await
            .with_context(|| format!("open replica state for {pid}"))?,
    );
    let mut owner = PartitionOwner::new(&ctx.node_id, head, token, Arc::clone(&replica))
        .with_context(|| format!("construct owner for {pid}"))?;
    Box::pin(owner.recover_and_activate(part_env.as_ref()))
        .await
        .with_context(|| format!("activate dynamic partition {pid}"))?;
    let store =
        PartitionDocumentStore::try_open_recovered_with_overlay(owner, part_env.as_ref(), doc_cfg)
            .await
            .map_err(|(err, _)| err)
            .with_context(|| format!("open document store for {pid}"))?;

    Ok(Arc::new(MountedPartition {
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        partition_id: pid,
        min_key,
        max_key,
        env: part_env,
        replica,
        store: Arc::new(Mutex::new(store)),
    }))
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
