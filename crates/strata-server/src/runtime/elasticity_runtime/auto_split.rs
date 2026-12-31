//! Decentralized automatic partition splitting triggered by size, SST fan-out, or sustained
//! write-QPS (`AutoSplitPolicy`, `should_auto_split`, `plan_initial_placement`).

use std::collections::BTreeSet;

use anyhow::Result;
use rand::RngCore;
use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, KeyspaceSchema, KeyspaceState, RoutingTable, is_internal_keyspace,
    list_all_keyspace_schemas, load_latest_routing,
};
use strata_node::coord::{PartitionHead, PartitionState, load_head};
use strata_node::ops::{
    AutoSplitPolicy, DiscoveredPeer, PartitionLoad, PlacementPolicy, plan_initial_placement,
    should_auto_split,
};
use strata_node::split::{SplitRequest, execute_metadata_only_split, execute_stateless_split};
use strata_node::sst::manifest::{ManifestScope, ManifestStore};
use strata_substrate::{Clock, Env};

use crate::grpc::ServerContext;
use crate::runtime::discovery_runtime;
use crate::runtime::oblog_runtime::sync_oblog_owned_liveness;

/// Evaluates all locally owned active catalog partitions against `policy` and splits any
/// partition whose size, SST fan-out, or sustained write QPS exceeds threshold.
///
/// Returns the IDs of parent partitions that were split during this pass.
pub(crate) async fn run_auto_split_once(
    ctx: &ServerContext,
    policy: &AutoSplitPolicy,
) -> Result<Vec<String>> {
    if ctx.is_draining() {
        return Ok(Vec::new());
    }
    let schemas = list_all_keyspace_schemas(ctx.env.primary_store(), ctx.generation()).await?;
    let peers = discovery_runtime::discover_live_peers(ctx)
        .await
        .unwrap_or_default();
    let now_ms = ctx.env.clock().now().0 / 1_000_000;
    let mut split_parents = Vec::new();

    for schema in schemas {
        if schema.state != KeyspaceState::Active || is_internal_keyspace(&schema.keyspace) {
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
        if let Some(parent_id) =
            maybe_split_one_in_keyspace(ctx, &schema, &routing, &peers, policy, now_ms).await?
        {
            split_parents.push(parent_id);
        }
    }
    Ok(split_parents)
}

async fn maybe_split_one_in_keyspace(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    routing: &RoutingTable,
    peers: &[DiscoveredPeer],
    policy: &AutoSplitPolicy,
    now_ms: u64,
) -> Result<Option<String>> {
    for part in &routing.partitions {
        if part.sealed || part.owner != ctx.node_id {
            continue;
        }
        let Some(load) = build_local_partition_load(ctx, &part.partition_id, policy, now_ms).await
        else {
            continue;
        };
        let Some(trigger) = should_auto_split(&load, policy, now_ms) else {
            continue;
        };
        let right_owner = pick_right_child_owner(ctx, schema.tier_profile, peers);
        let (left_id, right_id) = allocate_child_ids(ctx, routing);
        tracing::info!(
            partition_id = %part.partition_id,
            trigger = ?trigger,
            left_child = %left_id,
            right_child = %right_id,
            right_owner = %right_owner,
            "auto-splitting hot partition"
        );
        if execute_auto_split_partition(
            ctx,
            schema,
            &part.partition_id,
            &left_id,
            &right_id,
            &right_owner,
            now_ms,
        )
        .await?
        {
            return Ok(Some(part.partition_id.clone()));
        }
    }
    Ok(None)
}

async fn build_local_partition_load(
    ctx: &ServerContext,
    partition_id: &str,
    policy: &AutoSplitPolicy,
    now_ms: u64,
) -> Option<PartitionLoad> {
    let (head, active_bytes) = sample_local_owner_bytes(ctx, partition_id).await?;
    if head.state != PartitionState::Active || !head.activated {
        return None;
    }
    let (sst_bytes, sst_count) = sample_manifest_size_and_count(ctx, &head).await;
    let (write_qps, sustained_hot_ms, last_split_at_ms) = ctx
        .metrics
        .partition_writes
        .evaluate_load(partition_id, policy.max_write_qps, now_ms);
    Some(PartitionLoad {
        partition_id: partition_id.to_owned(),
        owner: head.owner,
        replicas: head.replicas,
        live_bytes: active_bytes.saturating_add(sst_bytes),
        sst_count,
        write_qps,
        sustained_hot_ms,
        last_split_at_ms,
    })
}

async fn sample_local_owner_bytes(
    ctx: &ServerContext,
    partition_id: &str,
) -> Option<(PartitionHead, u64)> {
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await {
        if let Some((_, _, store_arc)) = part.as_full() {
            let store = store_arc.lock().await;
            if store.owner().is_stepped_down() {
                return None;
            }
            return Some((store.owner().head().clone(), store.memtable_bytes()));
        }
        if let Some(rt) = part.as_stateless() {
            let owner = rt.owner.lock().await;
            if owner.is_stepped_down() {
                return None;
            }
            return Some((owner.head().clone(), owner.overlay_bytes() as u64));
        }
    }
    if partition_id == ctx.partition_id {
        if let Some(store_arc) = ctx.owner_store().await {
            let store = store_arc.lock().await;
            if !store.owner().is_stepped_down() {
                return Some((store.owner().head().clone(), store.memtable_bytes()));
            }
        }
        if let Some(rt) = ctx.stateless.read().await.clone() {
            let owner = rt.owner.lock().await;
            if !owner.is_stepped_down() {
                return Some((owner.head().clone(), owner.overlay_bytes() as u64));
            }
        }
    }
    None
}

async fn sample_manifest_size_and_count(ctx: &ServerContext, head: &PartitionHead) -> (u64, usize) {
    let generation = std::num::NonZeroU64::new(head.generation).unwrap_or(ctx.generation());
    let Ok(scope) = ManifestScope::new(generation, &head.partition_id) else {
        return (0, 0);
    };
    let Ok(store) = ManifestStore::new(ctx.env.as_ref(), scope) else {
        return (0, 0);
    };
    let Ok(Some(snap)) = store.load().await else {
        return (0, 0);
    };
    let Some(manifest) = snap.manifest else {
        return (0, 0);
    };
    let mut bytes = 0u64;
    let mut count = 0usize;
    for level in &manifest.levels {
        for sst in level {
            bytes = bytes.saturating_add(sst.size_bytes);
            count = count.saturating_add(1);
        }
    }
    (bytes, count)
}

fn pick_right_child_owner(
    ctx: &ServerContext,
    profile: TierProfile,
    peers: &[DiscoveredPeer],
) -> String {
    if profile == TierProfile::Full {
        return ctx.node_id.clone();
    }
    let remote_pure_stateless: Vec<DiscoveredPeer> = peers
        .iter()
        .filter(|p| {
            p.node_id != ctx.node_id
                && p.live
                && !p.capabilities.draining
                && p.capabilities.supports_profile(profile)
                && !p.capabilities.supports_profile(TierProfile::Full)
        })
        .cloned()
        .collect();
    let policy = PlacementPolicy {
        target_rf: 1,
        profile,
        allow_same_zone_regrow: true,
    };
    if let Ok(decision) = plan_initial_placement(&remote_pure_stateless, &policy) {
        return decision.owner;
    }
    ctx.node_id.clone()
}

fn allocate_child_ids(ctx: &ServerContext, routing: &RoutingTable) -> (String, String) {
    let existing: BTreeSet<&str> = routing
        .partitions
        .iter()
        .map(|p| p.partition_id.as_str())
        .collect();
    let next_id = |avoid: Option<&str>| loop {
        let v = ctx.env.with_rng(RngCore::next_u64).max(1);
        let candidate = format!("{v:016x}");
        if !existing.contains(candidate.as_str()) && avoid != Some(candidate.as_str()) {
            return candidate;
        }
    };
    let left = next_id(None);
    let right = next_id(Some(&left));
    (left, right)
}

async fn execute_auto_split_partition(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    partition_id: &str,
    left_id: &str,
    right_id: &str,
    right_owner: &str,
    now_ms: u64,
) -> Result<bool> {
    let group_depth = (schema.group_depth > 0).then_some(schema.group_depth as usize);
    let req = SplitRequest {
        generation: ctx.generation(),
        namespace: schema.namespace.clone(),
        keyspace: schema.keyspace.clone(),
        left_child_id: left_id.to_owned(),
        right_child_id: right_id.to_owned(),
        group_depth,
        explicit_split_key: None,
        right_child_owner: Some(right_owner.to_owned()),
        crash_after: None,
    };

    let (outcome, split_primary) =
        match run_split_on_local_owner(ctx, schema, partition_id, req).await {
            Ok(Some((outcome, split_primary))) => (outcome, split_primary),
            Ok(None) => return Ok(false),
            Err(strata_node::split::SplitError::InvalidRequest(msg)) => {
                tracing::debug!(
                    partition_id,
                    reason = %msg,
                    "auto-split skipped (cannot split key range)"
                );
                return Ok(false);
            }
            Err(err) => {
                deactivate_if_stepped_down(ctx, &schema.namespace, &schema.keyspace, partition_id)
                    .await;
                return Err(err.into());
            }
        };

    ctx.partitions
        .mount_split_children(
            ctx,
            &schema.namespace,
            &schema.keyspace,
            Some(schema),
            &outcome,
        )
        .await?;
    if split_primary {
        let _lifecycle = ctx.owner_lifecycle.lock().await;
        ctx.clear_owner_store().await;
        *ctx.stateless.write().await = None;
    }
    ctx.dispatchers.evict_partition(partition_id).await;
    ctx.metrics.partition_writes.evict(partition_id);
    ctx.metrics.partition_writes.record_split(left_id, now_ms);
    if right_owner == ctx.node_id {
        ctx.metrics.partition_writes.record_split(right_id, now_ms);
    }
    sync_oblog_owned_liveness(ctx).await;
    Ok(true)
}

async fn deactivate_if_stepped_down(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    partition_id: &str,
) {
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await
        && part.is_stepped_down().await
    {
        ctx.partitions
            .deactivate_in_keyspace(namespace, keyspace, partition_id)
            .await;
    }
}

async fn run_split_on_local_owner(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    partition_id: &str,
    req: SplitRequest,
) -> std::result::Result<
    Option<(strata_node::split::SplitOutcome, bool)>,
    strata_node::split::SplitError,
> {
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await {
        if let Some((env, _, store_arc)) = part.as_full() {
            let mut store = store_arc.lock().await;
            let outcome = execute_metadata_only_split(env.as_ref(), &mut store, req).await?;
            return Ok(Some((outcome, false)));
        }
        if let Some(rt) = part.as_stateless() {
            let mut owner = rt.owner.lock().await;
            let outcome = execute_stateless_split(ctx.env.as_ref(), &mut owner, req).await?;
            return Ok(Some((outcome, false)));
        }
    }
    if partition_id == ctx.partition_id
        && schema.namespace == ctx.namespace
        && schema.keyspace == ctx.keyspace
    {
        let _lifecycle = ctx.owner_lifecycle.lock().await;
        if let Some(store_arc) = ctx.owner_store().await {
            let mut store = store_arc.lock().await;
            let outcome = execute_metadata_only_split(ctx.env.as_ref(), &mut store, req).await?;
            return Ok(Some((outcome, true)));
        }
        if let Some(rt) = ctx.stateless.read().await.clone() {
            let mut owner = rt.owner.lock().await;
            let outcome = execute_stateless_split(ctx.env.as_ref(), &mut owner, req).await?;
            return Ok(Some((outcome, true)));
        }
    }
    let _ = load_head(ctx.env.primary_store(), partition_id).await;
    Ok(None)
}
