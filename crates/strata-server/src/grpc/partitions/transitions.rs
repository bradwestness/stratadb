//! Owned ↔ Passive dynamic `Full` partition transitions, split-child mounting, and catalog
//! partition-to-keyspace resolution serialized under `mount_lock` (`H2`, `C3`).
//!
//! Preserves the existing `(Arc<PartitionEnv>, Arc<ReplicaState>)` across Owned ↔ Passive
//! transitions so the OS `FormattedJournal` exclusive directory flock is never opened twice.

use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::catalog::KeyspaceSchema;
use strata_node::coord::{PartitionHead, PartitionState, load_head};
use strata_node::doc::{DocStoreConfig, ReplicaDocumentView};
use strata_node::repl::ReplicaState;
use strata_node::split::SplitOutcome;
use strata_substrate::{Env, Epoch};

use crate::env::PartitionEnv;
use crate::grpc::ServerContext;
use crate::runtime::oblog_runtime::sync_oblog_owned_liveness;

use super::lifecycle::decode_head_range;
use super::mounted::MountedPartition;
use super::opener::{open_and_activate_partition, resolve_split_doc_config};
use super::replicas::PassiveFullReplica;
use super::{PartitionRegistry, validate_existing_owner};

impl PartitionRegistry {
    /// Reconciles a dynamic partition against an authoritative `PartitionHead` whose owner is
    /// another node (`head.owner != ctx.node_id`), serialized under `mount_lock`:
    /// - If this node currently owns the partition at a lower epoch, steps it down and either
    ///   demotes it in-place to a [`PassiveFullReplica`] (reusing `PartitionEnv`/`ReplicaState`)
    ///   when still listed in `head.replicas`/`head.learners`, or removes it completely.
    /// - If this node hosts a stale passive replica for a sealed partition or one that no longer
    ///   includes `ctx.node_id`, evicts it from `passive_replicas`.
    pub(crate) async fn reconcile_dynamic_head_change(
        &self,
        ctx: &ServerContext,
        head: &PartitionHead,
    ) -> Result<()> {
        let pid = &head.partition_id;
        let should_be_passive = head.tier_profile == TierProfile::Full
            && head.state == PartitionState::Active
            && head.owner != ctx.node_id
            && (head.replicas.contains(&ctx.node_id) || head.learners.contains(&ctx.node_id))
            && ctx.env.log_device().is_some();

        let _mount_guard = self.mount_lock.lock().await;
        if let Some(current) = self.find_by_id(pid).await {
            if !mounted_epoch_lt(&current, head.epoch).await {
                return Ok(());
            }
            self.demote_or_remove_owned_locked(ctx, current, head, should_be_passive)
                .await?;
            return Ok(());
        }
        if !should_be_passive {
            self.inner.write().await.passive_replicas.remove(pid);
            return Ok(());
        }
        let resolved = resolve_catalog_keyspace_for_partition(ctx, pid).await;
        let (ns, ks) = match &resolved {
            Some((n, k)) => (Some(n.as_str()), Some(k.as_str())),
            None => (None, None),
        };
        let _ = self
            .ensure_passive_from_head_locked(ctx, ns, ks, head)
            .await?;
        Ok(())
    }

    async fn demote_or_remove_owned_locked(
        &self,
        ctx: &ServerContext,
        current: Arc<MountedPartition>,
        head: &PartitionHead,
        should_be_passive: bool,
    ) -> Result<()> {
        let pid = &head.partition_id;
        current.step_down_and_stop().await;
        let passive = if should_be_passive && let Some((env, replica, _)) = current.as_full() {
            let (min_key, max_key) = decode_head_range(head.range.as_ref())?;
            let generation = NonZeroU64::new(head.generation).unwrap_or_else(|| ctx.generation());
            let view = Arc::new(
                ReplicaDocumentView::new(generation, Arc::clone(replica))
                    .with_context(|| format!("open demoted ReplicaDocumentView for {pid}"))?,
            );
            Some(Arc::new(PassiveFullReplica {
                namespace: Some(current.namespace.clone()),
                keyspace: Some(current.keyspace.clone()),
                partition_id: pid.clone(),
                min_key,
                max_key,
                env: Arc::clone(env),
                replica: Arc::clone(replica),
                view,
            }))
        } else {
            None
        };
        let mut guard = self.inner.write().await;
        guard.by_id.remove(pid);
        if let Some(ids) = guard
            .by_keyspace
            .get_mut(&(current.namespace.clone(), current.keyspace.clone()))
        {
            ids.retain(|id| id != pid);
        }
        if let Some(p) = passive {
            guard.passive_replicas.insert(pid.clone(), p);
        } else {
            guard.passive_replicas.remove(pid);
        }
        Ok(())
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
        for part in &prepared {
            ctx.warm_followers.stop_partition(&part.partition_id).await;
        }
        crate::runtime::warm_follower_runtime::sync_warm_following_liveness_now(ctx).await;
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
        let existing_passive = self.find_passive_by_id(child_id).await;
        open_and_activate_partition(
            ctx,
            namespace,
            keyspace,
            head,
            token,
            doc_cfg.clone(),
            existing_passive,
        )
        .await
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
                guard.passive_replicas.remove(&part.partition_id);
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
}

async fn mounted_epoch_lt(part: &MountedPartition, head_epoch: Epoch) -> bool {
    if let Some((_, _, store_arc)) = part.as_full() {
        store_arc.lock().await.owner().head().epoch < head_epoch
    } else if let Some(rt) = part.as_stateless() {
        rt.owner.lock().await.head().epoch < head_epoch
    } else {
        false
    }
}

/// Opens a fresh passive `Full` replica's local journal, [`ReplicaState`], and
/// [`ReplicaDocumentView`].
#[allow(clippy::too_many_arguments)]
pub(super) async fn open_passive_replica(
    ctx: &ServerContext,
    namespace: Option<&str>,
    keyspace: Option<&str>,
    partition_id: &str,
    generation: NonZeroU64,
    min_key: Bytes,
    max_key: Bytes,
) -> Result<Arc<PassiveFullReplica>> {
    let log = ctx
        .env
        .open_dynamic_partition_log(partition_id)
        .with_context(|| format!("open log for passive replica {partition_id}"))?;
    let env = Arc::new(PartitionEnv::new(
        Arc::clone(&ctx.env),
        partition_id.to_owned(),
        log,
    ));
    let log_ref = env.log_device().context("passive replica log")?;
    let replica = Arc::new(
        ReplicaState::open(partition_id, log_ref)
            .await
            .with_context(|| format!("open passive ReplicaState for {partition_id}"))?,
    );
    let view = Arc::new(
        ReplicaDocumentView::new(generation, Arc::clone(&replica))
            .with_context(|| format!("open ReplicaDocumentView for {partition_id}"))?,
    );
    Ok(Arc::new(PassiveFullReplica {
        namespace: namespace.map(str::to_owned),
        keyspace: keyspace.map(str::to_owned),
        partition_id: partition_id.to_owned(),
        min_key,
        max_key,
        env,
        replica,
        view,
    }))
}

/// Resolves `(namespace, keyspace)` for `partition_id` from the catalog routing tables, returning
/// `None` if no routing table currently references `partition_id` (never falls back to the
/// primary keyspace, `C3`).
pub(crate) async fn resolve_catalog_keyspace_for_partition(
    ctx: &ServerContext,
    partition_id: &str,
) -> Option<(String, String)> {
    let store = ctx.env.primary_store();
    let generation = ctx.generation();
    let schemas = strata_node::catalog::list_all_keyspace_schemas(store, generation)
        .await
        .ok()?;
    for schema in schemas {
        if let Ok((routing, _)) = strata_node::catalog::load_latest_routing(
            store,
            generation,
            &schema.namespace,
            &schema.keyspace,
        )
        .await
            && routing
                .partitions
                .iter()
                .any(|p| p.partition_id == partition_id)
        {
            return Some((schema.namespace, schema.keyspace));
        }
    }
    None
}
