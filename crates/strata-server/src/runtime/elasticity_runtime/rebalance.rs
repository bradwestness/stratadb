//! Decentralized partition adoption and live ownership rebalancing across KEDA-scaled pods.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use anyhow::Result;
use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, KeyspaceSchema, KeyspaceState, list_all_keyspace_schemas, load_latest_routing,
};
use strata_node::coord::{CoordError, PartitionState, load_head};
use strata_node::oblog::{execute_stateless_handoff, update_routing_partition_owner};
use strata_node::ops::{
    DiscoveredPeer, PartitionLoad, RebalancePlan, plan_rebalance_with_replica_constraint,
};
use strata_node::repl::{DEFAULT_HANDOFF_CATCHUP_BUDGET, execute_graceful_handoff};
use strata_substrate::Env;

use crate::grpc::ServerContext;
use crate::runtime::discovery_runtime;
use crate::runtime::oblog_runtime::{activate_stateless_on_context, sync_oblog_owned_liveness};

struct ClusterPartitionInfo {
    namespace: String,
    keyspace: String,
    profile: TierProfile,
    load: PartitionLoad,
}

/// Adopts any active catalog partitions assigned to `ctx.node_id` that are not yet mounted
/// locally (e.g., right children assigned by a peer's auto-split or partitions handed off
/// during rebalance / `DrainNode`), plus re-activates the primary stateless partition when
/// still assigned to `ctx.node_id`.
pub(crate) async fn adopt_assigned_partitions_once(ctx: &ServerContext) -> Result<usize> {
    if ctx.is_draining() {
        return Ok(0);
    }
    let mut adopted = usize::from(maybe_adopt_primary_stateless(ctx).await?);
    let schemas = list_all_keyspace_schemas(ctx.env.primary_store(), ctx.generation()).await?;
    for schema in schemas {
        if schema.state != KeyspaceState::Active {
            continue;
        }
        let routing = match load_latest_routing(
            ctx.env.primary_store(),
            ctx.generation(),
            &schema.namespace,
            &schema.keyspace,
        )
        .await
        {
            Ok((table, _)) => table,
            Err(CatalogError::RoutingNotFound { .. }) => continue,
            Err(err) => return Err(err.into()),
        };
        let routing = reconcile_stale_assigned_routing(ctx, &schema, routing).await?;
        if has_unmounted_assigned_partition(ctx, &schema, &routing.partitions).await {
            ctx.partitions
                .mount_keyspace_partitions(ctx, &schema, &routing)
                .await?;
            adopted += 1;
        }
    }
    if adopted > 0 {
        sync_oblog_owned_liveness(ctx).await;
    }
    Ok(adopted)
}

async fn reconcile_stale_assigned_routing(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    routing: strata_node::catalog::RoutingTable,
) -> Result<strata_node::catalog::RoutingTable> {
    let mut updated = false;
    for part in &routing.partitions {
        if part.sealed || part.owner == ctx.node_id {
            continue;
        }
        let head = match load_head(ctx.env.primary_store(), &part.partition_id).await {
            Ok((h, _)) => h,
            Err(CoordError::HeadNotFound(_)) => continue,
            Err(err) => return Err(err.into()),
        };
        if head.state == PartitionState::Active
            && head.owner == ctx.node_id
            && head.epoch > part.epoch
        {
            let _ = update_routing_partition_owner(
                ctx.env.as_ref(),
                ctx.generation(),
                &schema.namespace,
                &schema.keyspace,
                &part.partition_id,
                &ctx.node_id,
                head.epoch,
                Some(&head),
            )
            .await?;
            updated = true;
        }
    }
    if !updated {
        return Ok(routing);
    }
    let (fresh, _) = load_latest_routing(
        ctx.env.primary_store(),
        ctx.generation(),
        &schema.namespace,
        &schema.keyspace,
    )
    .await?;
    Ok(fresh)
}

async fn maybe_adopt_primary_stateless(ctx: &ServerContext) -> Result<bool> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if ctx.is_draining() || ctx.replica.is_some() || ctx.stateless.read().await.is_some() {
        return Ok(false);
    }
    let head = match load_head(ctx.env.primary_store(), &ctx.partition_id).await {
        Ok((h, _)) => h,
        Err(CoordError::HeadNotFound(_)) => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    if head.state == PartitionState::Active
        && head.owner == ctx.node_id
        && matches!(
            head.tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        )
    {
        activate_stateless_on_context(ctx, head.tier_profile).await?;
        return Ok(true);
    }
    Ok(false)
}

async fn has_unmounted_assigned_partition(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    entries: &[strata_node::catalog::PartitionRoutingEntry],
) -> bool {
    for part in entries {
        if part.sealed || part.owner != ctx.node_id {
            continue;
        }
        if part.partition_id == ctx.partition_id
            && schema.namespace == ctx.namespace
            && schema.keyspace == ctx.keyspace
        {
            continue;
        }
        if schema.tier_profile == TierProfile::Full && ctx.env.log_device().is_none() {
            continue;
        }
        match ctx.partitions.find_by_id(&part.partition_id).await {
            Some(existing) if !existing.is_stepped_down().await => {}
            _ => return true,
        }
    }
    false
}

/// Evaluates cluster-wide partition ownership balance per exact [`TierProfile`] pool and executes
/// a graceful ownership handoff whenever the selected partition is currently owned by `ctx.node_id`.
pub(crate) async fn run_rebalance_once(
    ctx: &ServerContext,
    min_imbalance_delta: usize,
) -> Result<Option<RebalancePlan>> {
    if ctx.is_draining() {
        return Ok(None);
    }
    let peers = discovery_runtime::discover_live_peers(ctx).await?;
    let peer_map: BTreeMap<&str, &DiscoveredPeer> =
        peers.iter().map(|p| (p.node_id.as_str(), p)).collect();
    let cluster_parts = collect_cluster_partitions(ctx).await?;
    if cluster_parts.is_empty() {
        return Ok(None);
    }

    for profile in [
        TierProfile::Object,
        TierProfile::MemoryObject,
        TierProfile::Full,
    ] {
        if let Some(plan) = try_rebalance_profile(
            ctx,
            profile,
            &peers,
            &peer_map,
            &cluster_parts,
            min_imbalance_delta,
        )
        .await?
        {
            return Ok(Some(plan));
        }
    }
    Ok(None)
}

async fn try_rebalance_profile(
    ctx: &ServerContext,
    profile: TierProfile,
    peers: &[DiscoveredPeer],
    peer_map: &BTreeMap<&str, &DiscoveredPeer>,
    cluster_parts: &[ClusterPartitionInfo],
    min_imbalance_delta: usize,
) -> Result<Option<RebalancePlan>> {
    let is_full = profile == TierProfile::Full;
    let pool_peers: Vec<DiscoveredPeer> = peers
        .iter()
        .filter(|p| {
            p.capabilities.supports_profile(profile)
                && (is_full || !p.capabilities.supports_profile(TierProfile::Full))
        })
        .cloned()
        .collect();
    let pool_parts: Vec<&ClusterPartitionInfo> = cluster_parts
        .iter()
        .filter(|p| p.profile == profile)
        .collect();
    let loads: Vec<PartitionLoad> = pool_parts.iter().map(|p| p.load.clone()).collect();
    let Some(plan) =
        plan_rebalance_with_replica_constraint(&pool_peers, &loads, min_imbalance_delta, is_full)
    else {
        return Ok(None);
    };
    if plan.from_owner != ctx.node_id {
        return Ok(None);
    }
    let Some(info) = pool_parts
        .iter()
        .find(|p| p.load.partition_id == plan.partition_id)
    else {
        return Ok(None);
    };
    let target_inc = peer_map
        .get(plan.to_owner.as_str())
        .and_then(|p| NonZeroU64::new(p.incarnation));
    if execute_planned_handoff(ctx, info, &plan.to_owner, target_inc).await? {
        return Ok(Some(plan));
    }
    Ok(None)
}

async fn collect_cluster_partitions(ctx: &ServerContext) -> Result<Vec<ClusterPartitionInfo>> {
    let schemas = list_all_keyspace_schemas(ctx.env.primary_store(), ctx.generation()).await?;
    let mut out = Vec::new();
    for schema in schemas {
        if schema.state != KeyspaceState::Active {
            continue;
        }
        let routing = match load_latest_routing(
            ctx.env.primary_store(),
            ctx.generation(),
            &schema.namespace,
            &schema.keyspace,
        )
        .await
        {
            Ok((table, _)) => table,
            Err(CatalogError::RoutingNotFound { .. }) => continue,
            Err(err) => return Err(err.into()),
        };
        for part in routing.partitions {
            if part.sealed {
                continue;
            }
            let replicas: BTreeSet<String> = part.replicas.into_iter().collect();
            out.push(ClusterPartitionInfo {
                namespace: schema.namespace.clone(),
                keyspace: schema.keyspace.clone(),
                profile: schema.tier_profile,
                load: PartitionLoad {
                    partition_id: part.partition_id,
                    owner: part.owner,
                    replicas,
                    ..PartitionLoad::default()
                },
            });
        }
    }
    Ok(out)
}

async fn execute_planned_handoff(
    ctx: &ServerContext,
    info: &ClusterPartitionInfo,
    target_owner: &str,
    target_inc: Option<NonZeroU64>,
) -> Result<bool> {
    let pid = &info.load.partition_id;
    let route = Some((
        ctx.generation(),
        info.namespace.as_str(),
        info.keyspace.as_str(),
    ));
    if let Some(part) = ctx.partitions.find_by_id(pid).await {
        if let Some(stateless) = part.as_stateless() {
            let Some(inc) = target_inc else {
                return Ok(false);
            };
            let (res, stepped_down) = {
                let mut owner = stateless.owner.lock().await;
                if owner.is_stepped_down() {
                    return Ok(false);
                }
                let r = execute_stateless_handoff(
                    ctx.env.as_ref(),
                    &mut owner,
                    target_owner,
                    inc,
                    route,
                )
                .await;
                (r, owner.is_stepped_down())
            };
            if stepped_down {
                let _ = ctx.partitions.remove_partition(pid).await;
                cleanup_handed_off_local_state(ctx, pid).await;
            }
            let _ = res?;
            return Ok(true);
        }
        if let Some((env, _, store_arc)) = part.as_full() {
            return handoff_full_partition(ctx, env.as_ref(), store_arc, info, target_owner, false)
                .await;
        }
    }
    if pid == &ctx.partition_id && info.namespace == ctx.namespace && info.keyspace == ctx.keyspace
    {
        return handoff_primary_planned(ctx, info, target_owner, target_inc, route).await;
    }
    Ok(false)
}

async fn handoff_primary_planned(
    ctx: &ServerContext,
    info: &ClusterPartitionInfo,
    target_owner: &str,
    target_inc: Option<NonZeroU64>,
    route: Option<(NonZeroU64, &str, &str)>,
) -> Result<bool> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    let stateless_opt = ctx.stateless.read().await.clone();
    if let Some(stateless) = stateless_opt {
        let Some(inc) = target_inc else {
            return Ok(false);
        };
        let (res, stepped_down) = {
            let mut owner = stateless.owner.lock().await;
            if owner.is_stepped_down() {
                return Ok(false);
            }
            let r =
                execute_stateless_handoff(ctx.env.as_ref(), &mut owner, target_owner, inc, route)
                    .await;
            (r, owner.is_stepped_down())
        };
        if stepped_down {
            *ctx.stateless.write().await = None;
            cleanup_handed_off_local_state(ctx, &ctx.partition_id).await;
        }
        let _ = res?;
        return Ok(true);
    }
    if let Some(store_arc) = ctx.owner_store().await {
        return handoff_full_partition(ctx, ctx.env.as_ref(), &store_arc, info, target_owner, true)
            .await;
    }
    Ok(false)
}

async fn handoff_full_partition<E: strata_substrate::Env>(
    ctx: &ServerContext,
    env: &E,
    store_arc: &std::sync::Arc<tokio::sync::Mutex<strata_node::doc::PartitionDocumentStore>>,
    info: &ClusterPartitionInfo,
    target_owner: &str,
    is_primary: bool,
) -> Result<bool> {
    let pid = &info.load.partition_id;
    let (res, stepped_down) = {
        let mut store = store_arc.lock().await;
        if store.owner().is_stepped_down() || !store.owner().head().replicas.contains(target_owner)
        {
            return Ok(false);
        }
        let r = execute_graceful_handoff(
            env,
            store.owner_mut(),
            target_owner,
            DEFAULT_HANDOFF_CATCHUP_BUDGET,
        )
        .await;
        (r, store.owner().is_stepped_down())
    };
    if stepped_down {
        if is_primary {
            ctx.clear_owner_store().await;
        } else {
            let _ = ctx.partitions.remove_partition(pid).await;
        }
        cleanup_handed_off_local_state(ctx, pid).await;
    }
    let outcome = res?;
    let head_hint = load_head(ctx.env.primary_store(), pid)
        .await
        .ok()
        .map(|(h, _)| h);
    let _ = update_routing_partition_owner(
        ctx.env.as_ref(),
        ctx.generation(),
        &info.namespace,
        &info.keyspace,
        pid,
        target_owner,
        outcome.new_epoch,
        head_hint.as_ref(),
    )
    .await?;
    Ok(true)
}

async fn cleanup_handed_off_local_state(ctx: &ServerContext, partition_id: &str) {
    let _ = ctx.dispatchers.flush_all(ctx).await;
    ctx.dispatchers.evict_partition(partition_id).await;
    ctx.metrics.partition_writes.evict(partition_id);
    sync_oblog_owned_liveness(ctx).await;
}
