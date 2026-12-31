//! Remote warm non-quorum `memory-object` follower client runtime (`PeerReplication::Follow`, `O2`).
//!
//! Stateless `memory-object` pods automatically attach as remote warm read followers for
//! `TierProfile::MemoryObject` partitions owned by peer pods, maintaining a live hot RAM cache
//! with SST-backed fallback for sub-millisecond same-zone `EVENTUAL` reads during KEDA scale-out
//! and advertising `warm_following` in their `LivenessRecord` without contending on `head.json`.

mod stream;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, KeyspaceSchema, KeyspaceState, decode_hex, is_internal_keyspace,
    list_all_keyspace_schemas, load_latest_routing,
};
use strata_node::oblog::OblogFollower;
use strata_substrate::Env;
use tokio::sync::{Mutex, RwLock, watch};
use tokio::task::JoinHandle;

use crate::grpc::ServerContext;
use crate::observability::ObjectStoreOp;
use crate::runtime::discovery_runtime;

use self::stream::{follow_remote_partition_loop, load_manifest_base_info_env};

const MAX_WARM_FOLLOWERS_PER_NODE: usize = 64;

/// One active remote warm follower mounted on this `memory-object` pod.
pub(crate) struct MountedWarmFollower {
    pub(crate) namespace: String,
    pub(crate) keyspace: String,
    pub(crate) partition_id: String,
    pub(crate) min_key: Bytes,
    pub(crate) max_key: Bytes,
    pub(crate) owner_node_id: String,
    pub(crate) owner_addr: String,
    pub(crate) generation: NonZeroU64,
    pub(crate) follower: Arc<Mutex<OblogFollower>>,
    ready: Arc<AtomicBool>,
    stop_tx: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl MountedWarmFollower {
    /// Returns `true` when this warm follower has an active connected `Follow` stream.
    #[must_use]
    pub(crate) fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Returns `true` when `encoded_key` lies within `[min_key, max_key)`.
    #[must_use]
    pub(crate) fn covers_key(&self, encoded_key: &[u8]) -> bool {
        if !self.min_key.is_empty() && encoded_key < self.min_key.as_ref() {
            return false;
        }
        if !self.max_key.is_empty() && encoded_key >= self.max_key.as_ref() {
            return false;
        }
        true
    }

    async fn stop(&self) {
        self.ready.store(false, Ordering::Release);
        let _ = self.stop_tx.send(true);
        if let Some(handle) = self.task.lock().await.take() {
            handle.abort();
            let _ = handle.await;
        }
    }

    fn abort_sync(&self) {
        self.ready.store(false, Ordering::Release);
        let _ = self.stop_tx.send(true);
        if let Ok(mut guard) = self.task.try_lock()
            && let Some(handle) = guard.take()
        {
            handle.abort();
        }
    }
}

/// Thread-safe registry of active remote warm `memory-object` followers on [`ServerContext`].
#[derive(Default)]
pub(crate) struct WarmFollowerRegistry {
    inner: RwLock<BTreeMap<String, Arc<MountedWarmFollower>>>,
    reconcile_lock: Mutex<()>,
}

impl WarmFollowerRegistry {
    /// Returns `true` if this pod warm-follows at least one partition of `(namespace, keyspace)`.
    pub(crate) async fn has_keyspace(&self, namespace: &str, keyspace: &str) -> bool {
        self.inner
            .read()
            .await
            .values()
            .any(|f| f.namespace == namespace && f.keyspace == keyspace)
    }

    /// Finds the ready warm follower covering `encoded_key` for `(namespace, keyspace)`.
    pub(crate) async fn find_for_key(
        &self,
        namespace: &str,
        keyspace: &str,
        encoded_key: &[u8],
    ) -> Option<Arc<MountedWarmFollower>> {
        self.inner
            .read()
            .await
            .values()
            .find(|f| {
                f.is_ready()
                    && f.namespace == namespace
                    && f.keyspace == keyspace
                    && f.covers_key(encoded_key)
            })
            .cloned()
    }

    /// Lists all ready warm followers for `(namespace, keyspace)` ordered by `min_key`.
    pub(crate) async fn list_for_keyspace(
        &self,
        namespace: &str,
        keyspace: &str,
    ) -> Vec<Arc<MountedWarmFollower>> {
        let mut out: Vec<Arc<MountedWarmFollower>> = self
            .inner
            .read()
            .await
            .values()
            .filter(|f| f.is_ready() && f.namespace == namespace && f.keyspace == keyspace)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.min_key.cmp(&b.min_key));
        out
    }

    /// Returns sorted partition IDs currently followed (and ready) by this pod.
    pub(crate) async fn ready_partition_ids(&self) -> Vec<String> {
        self.inner
            .read()
            .await
            .iter()
            .filter(|(_, f)| f.is_ready())
            .map(|(pid, _)| pid.clone())
            .collect()
    }

    /// Returns total mounted warm follower tasks (including still-connecting streams).
    pub(crate) async fn mounted_count(&self) -> usize {
        self.inner.read().await.len()
    }

    /// Stops and removes the warm follower for `partition_id`, if mounted.
    pub(crate) async fn stop_partition(&self, partition_id: &str) {
        let removed = self.inner.write().await.remove(partition_id);
        if let Some(entry) = removed {
            entry.stop().await;
        }
    }

    /// Stops and removes all warm followers under `reconcile_lock` during `DrainNode` or shutdown.
    pub(crate) async fn stop_all(&self) {
        let _guard = self.reconcile_lock.lock().await;
        let removed: Vec<Arc<MountedWarmFollower>> = {
            let mut guard = self.inner.write().await;
            std::mem::take(&mut *guard).into_values().collect()
        };
        for entry in removed {
            entry.stop().await;
        }
    }

    /// Non-blocking abort used from `RunningNode::drop`.
    pub(crate) fn abort_all_sync(&self) {
        if let Ok(mut guard) = self.inner.try_write() {
            for entry in std::mem::take(&mut *guard).into_values() {
                entry.abort_sync();
            }
        }
    }
}

struct DesiredFollow {
    namespace: String,
    keyspace: String,
    partition_id: String,
    min_key: Bytes,
    max_key: Bytes,
    owner_node_id: String,
    owner_addr: String,
    min_epoch: u64,
}

/// Reconciles remote `PeerReplication::Follow` streams on this pod against active cluster
/// `TierProfile::MemoryObject` partitions owned by remote live peers, and publishes ready
/// `warm_following` entries onto `ctx.liveness_renewer` only when the set changes.
pub(crate) async fn reconcile_warm_followers_once(ctx: &Arc<ServerContext>) -> Result<usize> {
    if ctx.replica.is_some() || ctx.env.log_device().is_some() {
        return Ok(0);
    }
    let _guard = ctx.warm_followers.reconcile_lock.lock().await;
    if ctx.is_draining() {
        stop_all_unlocked(ctx).await;
        sync_warm_following_liveness(ctx, Vec::new()).await;
        return Ok(0);
    }
    let _ = discovery_runtime::refresh_peers_once(ctx).await;
    let desired = collect_desired_follows(ctx).await?;
    let (to_stop, to_start) = diff_desired_follows(ctx, desired).await;

    for pid in to_stop {
        ctx.warm_followers.stop_partition(&pid).await;
    }
    let generation = ctx.generation();
    for target in to_start {
        if ctx.is_draining() {
            break;
        }
        if let Err(err) = attach_remote_follower(ctx, generation, target).await {
            tracing::debug!(error = %err, "failed to attach remote warm follower");
        }
    }

    let ready_ids = ctx.warm_followers.ready_partition_ids().await;
    sync_warm_following_liveness(ctx, ready_ids).await;
    Ok(ctx.warm_followers.mounted_count().await)
}

/// Clears `warm_following` on `ctx.liveness_renewer` (used during `DrainNode` and adoption).
pub(crate) async fn sync_warm_following_liveness_now(ctx: &ServerContext) {
    let ids = ctx.warm_followers.ready_partition_ids().await;
    sync_warm_following_liveness(ctx, ids).await;
}

async fn stop_all_unlocked(ctx: &ServerContext) {
    let removed: Vec<Arc<MountedWarmFollower>> = {
        let mut guard = ctx.warm_followers.inner.write().await;
        std::mem::take(&mut *guard).into_values().collect()
    };
    for entry in removed {
        entry.stop().await;
    }
}

async fn diff_desired_follows(
    ctx: &ServerContext,
    desired: BTreeMap<String, DesiredFollow>,
) -> (Vec<String>, Vec<DesiredFollow>) {
    let mut to_stop = Vec::new();
    let mut to_start = Vec::new();
    let current = ctx.warm_followers.inner.read().await;
    for (pid, existing) in current.iter() {
        let keep = desired.get(pid).is_some_and(|d| {
            d.owner_node_id == existing.owner_node_id && d.owner_addr == existing.owner_addr
        });
        if !keep {
            to_stop.push(pid.clone());
        }
    }
    for (pid, target) in desired {
        let already_ok = current.get(&pid).is_some_and(|existing| {
            existing.owner_node_id == target.owner_node_id
                && existing.owner_addr == target.owner_addr
        });
        if !already_ok {
            to_start.push(target);
        }
    }
    (to_stop, to_start)
}

async fn collect_desired_follows(ctx: &ServerContext) -> Result<BTreeMap<String, DesiredFollow>> {
    let peers = discovery_runtime::discover_live_peers(ctx).await?;
    let live_addrs: BTreeMap<String, String> = peers
        .into_iter()
        .filter(|p| p.live && !p.advertise_addr.is_empty() && !ctx.is_peer_cut(&p.node_id))
        .map(|p| (p.node_id, p.advertise_addr))
        .collect();
    let schemas = list_all_keyspace_schemas(ctx.env.primary_store(), ctx.generation()).await?;
    let mut desired = BTreeMap::new();
    for schema in schemas {
        if schema.state != KeyspaceState::Active
            || schema.tier_profile != TierProfile::MemoryObject
            || is_internal_keyspace(&schema.keyspace)
        {
            continue;
        }
        collect_keyspace_follows(ctx, &schema, &live_addrs, &mut desired).await?;
        if desired.len() >= MAX_WARM_FOLLOWERS_PER_NODE {
            break;
        }
    }
    Ok(desired)
}

async fn collect_keyspace_follows(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    live_addrs: &BTreeMap<String, String>,
    desired: &mut BTreeMap<String, DesiredFollow>,
) -> Result<()> {
    let routing = match load_latest_routing(
        ctx.env.primary_store(),
        ctx.generation(),
        &schema.namespace,
        &schema.keyspace,
    )
    .await
    {
        Ok((table, _)) => table,
        Err(CatalogError::RoutingNotFound { .. }) => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    let owns_primary = ctx.stateless.read().await.is_some();
    for part in routing.partitions {
        if desired.len() >= MAX_WARM_FOLLOWERS_PER_NODE {
            return Ok(());
        }
        if part.sealed
            || part.owner == ctx.node_id
            || (owns_primary && part.partition_id == ctx.partition_id)
        {
            continue;
        }
        if ctx
            .partitions
            .find_by_id(&part.partition_id)
            .await
            .is_some()
        {
            continue;
        }
        let Some(owner_addr) = live_addrs.get(&part.owner).cloned() else {
            continue;
        };
        let (Ok(min_key), Ok(max_key)) =
            (decode_hex(&part.min_key_hex), decode_hex(&part.max_key_hex))
        else {
            continue;
        };
        desired.insert(
            part.partition_id.clone(),
            DesiredFollow {
                namespace: schema.namespace.clone(),
                keyspace: schema.keyspace.clone(),
                partition_id: part.partition_id,
                min_key,
                max_key,
                owner_node_id: part.owner,
                owner_addr,
                min_epoch: part.epoch.0,
            },
        );
    }
    Ok(())
}

async fn attach_remote_follower(
    ctx: &Arc<ServerContext>,
    generation: NonZeroU64,
    target: DesiredFollow,
) -> Result<()> {
    let (base_epoch, base_pos) =
        load_manifest_base_info_env(ctx.env.as_ref(), generation, &target.partition_id).await;
    let follower = OblogFollower::new_at_base(&target.partition_id, base_epoch, base_pos)?;
    let follower_arc = Arc::new(Mutex::new(follower));
    let ready = Arc::new(AtomicBool::new(false));
    let (stop_tx, stop_rx) = watch::channel(false);
    let shutdown_rx = ctx.subscribe_shutdown();
    let ctx_bg = Arc::clone(ctx);
    let pid = target.partition_id.clone();
    let owner_node_id = target.owner_node_id.clone();
    let min_epoch = target.min_epoch;
    let follower_bg = Arc::clone(&follower_arc);
    let ready_bg = Arc::clone(&ready);
    let handle = tokio::spawn(async move {
        follow_remote_partition_loop(
            ctx_bg,
            generation,
            pid,
            owner_node_id,
            min_epoch,
            follower_bg,
            ready_bg,
            stop_rx,
            shutdown_rx,
        )
        .await;
    });
    let mounted = Arc::new(MountedWarmFollower {
        namespace: target.namespace,
        keyspace: target.keyspace,
        partition_id: target.partition_id.clone(),
        min_key: target.min_key,
        max_key: target.max_key,
        owner_node_id: target.owner_node_id,
        owner_addr: target.owner_addr,
        generation,
        follower: follower_arc,
        ready,
        stop_tx,
        task: Mutex::new(Some(handle)),
    });
    let replaced = {
        let mut guard = ctx.warm_followers.inner.write().await;
        if ctx.is_draining() {
            drop(guard);
            mounted.stop().await;
            return Ok(());
        }
        guard.insert(target.partition_id, mounted)
    };
    if let Some(old) = replaced {
        old.stop().await;
    }
    Ok(())
}

async fn sync_warm_following_liveness(ctx: &ServerContext, ids: Vec<String>) {
    let unique: BTreeSet<String> = ids.into_iter().collect();
    let Some(renewer_arc) = ctx.liveness_renewer.read().await.clone() else {
        return;
    };
    let mut renewer = renewer_arc.lock().await;
    if !renewer.set_warm_following(unique) {
        return;
    }
    let started = std::time::Instant::now();
    let ok = renewer.renew(ctx.env.as_ref()).await.is_ok();
    ctx.metrics
        .record_object_store_op(ObjectStoreOp::Put, started.elapsed(), ok);
}
