//! Background stateless failover watchdog detecting dead peer liveness and taking over
//! orphaned `object` / `memory-object` partitions with `STFN` first-gap fencing (`O1`, `O2`).

use std::collections::BTreeMap;

use anyhow::Result;
use strata_node::TierProfile;
use strata_node::catalog::{
    CatalogError, KeyspaceSchema, KeyspaceState, list_all_keyspace_schemas, load_latest_routing,
};
use strata_node::coord::{CoordError, LivenessRecord, PartitionState, load_head};
use strata_node::oblog::{select_oblog_takeover_order, update_routing_partition_owner};
use strata_substrate::Env;

use crate::grpc::ServerContext;
use crate::runtime::discovery_runtime;
use crate::runtime::oblog_runtime::{activate_stateless_on_context, sync_oblog_owned_liveness};

/// Scans all active stateless (`object`/`memory-object`) partitions across the cluster catalog
/// (and the primary partition) for owners whose liveness has expired, and takes over any
/// partition where `ctx.node_id` is the highest-priority live non-draining candidate according
/// to [`select_oblog_takeover_order`].
///
/// Returns the IDs of partitions taken over during this pass.
pub(crate) async fn run_stateless_failover_once(ctx: &ServerContext) -> Result<Vec<String>> {
    if ctx.is_draining() {
        return Ok(Vec::new());
    }
    let live_all = discovery_runtime::poll_live_records(ctx).await?;
    if !live_all.contains_key(&ctx.node_id) {
        return Ok(Vec::new());
    }

    let mut taken_over = Vec::new();
    if let Some(pid) = maybe_takeover_primary_stateless(ctx, &live_all).await? {
        taken_over.push(pid);
    }

    let schemas = list_all_keyspace_schemas(ctx.env.primary_store(), ctx.generation()).await?;
    for schema in schemas {
        if schema.state != KeyspaceState::Active
            || !matches!(
                schema.tier_profile,
                TierProfile::Object | TierProfile::MemoryObject
            )
        {
            continue;
        }
        let taken = takeover_dead_partitions_in_keyspace(ctx, &schema, &live_all).await?;
        taken_over.extend(taken);
    }
    if !taken_over.is_empty() {
        sync_oblog_owned_liveness(ctx).await;
    }
    Ok(taken_over)
}

fn eligible_live_for_profile(
    live_all: &BTreeMap<String, LivenessRecord>,
    profile: TierProfile,
) -> BTreeMap<String, LivenessRecord> {
    live_all
        .iter()
        .filter(|(_, rec)| {
            !rec.capabilities.draining
                && rec.capabilities.supports_profile(profile)
                && !rec.capabilities.supports_profile(TierProfile::Full)
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

async fn maybe_takeover_primary_stateless(
    ctx: &ServerContext,
    live_all: &BTreeMap<String, LivenessRecord>,
) -> Result<Option<String>> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if ctx.is_draining() || ctx.replica.is_some() || ctx.stateless.read().await.is_some() {
        return Ok(None);
    }
    let head = match load_head(ctx.env.primary_store(), &ctx.partition_id).await {
        Ok((h, _)) => h,
        Err(CoordError::HeadNotFound(_)) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    if head.state != PartitionState::Active
        || !matches!(
            head.tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        )
        || head.owner == ctx.node_id
        || live_all.contains_key(&head.owner)
    {
        return Ok(None);
    }
    let eligible_live = eligible_live_for_profile(live_all, head.tier_profile);
    if !eligible_live.contains_key(&ctx.node_id) {
        return Ok(None);
    }
    let order = select_oblog_takeover_order(&head, &eligible_live);
    if order.first().map(String::as_str) != Some(ctx.node_id.as_str()) {
        return Ok(None);
    }
    activate_stateless_on_context(ctx, head.tier_profile).await?;
    if let Ok((new_head, _)) = load_head(ctx.env.primary_store(), &ctx.partition_id).await {
        let _ = update_routing_partition_owner(
            ctx.env.as_ref(),
            ctx.generation(),
            &ctx.namespace,
            &ctx.keyspace,
            &ctx.partition_id,
            &ctx.node_id,
            new_head.epoch,
            Some(&new_head),
        )
        .await;
    }
    Ok(Some(ctx.partition_id.clone()))
}

async fn takeover_dead_partitions_in_keyspace(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    live_all: &BTreeMap<String, LivenessRecord>,
) -> Result<Vec<String>> {
    let routing = match load_latest_routing(
        ctx.env.primary_store(),
        ctx.generation(),
        &schema.namespace,
        &schema.keyspace,
    )
    .await
    {
        Ok((table, _)) => table,
        Err(CatalogError::RoutingNotFound { .. }) => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };

    let mut taken = Vec::new();
    for part in &routing.partitions {
        if part.sealed || part.owner == ctx.node_id {
            continue;
        }
        let Some((head, head_tok)) =
            load_orphaned_stateless_head(ctx, &part.partition_id, live_all).await?
        else {
            continue;
        };
        if !is_top_takeover_candidate(ctx, &head, live_all) {
            continue;
        }
        if execute_stateless_failover_takeover(ctx, schema, head, head_tok).await? {
            taken.push(part.partition_id.clone());
        }
    }
    Ok(taken)
}

async fn load_orphaned_stateless_head(
    ctx: &ServerContext,
    partition_id: &str,
    live_all: &BTreeMap<String, LivenessRecord>,
) -> Result<
    Option<(
        strata_node::coord::PartitionHead,
        strata_substrate::VersionToken,
    )>,
> {
    let (head, head_tok) = match load_head(ctx.env.primary_store(), partition_id).await {
        Ok(loaded) => loaded,
        Err(CoordError::HeadNotFound(_)) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let is_orphaned_stateless = head.state == PartitionState::Active
        && head.owner != ctx.node_id
        && !live_all.contains_key(&head.owner)
        && matches!(
            head.tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        );
    Ok(is_orphaned_stateless.then_some((head, head_tok)))
}

fn is_top_takeover_candidate(
    ctx: &ServerContext,
    head: &strata_node::coord::PartitionHead,
    live_all: &BTreeMap<String, LivenessRecord>,
) -> bool {
    let eligible_live = eligible_live_for_profile(live_all, head.tier_profile);
    if !eligible_live.contains_key(&ctx.node_id) {
        return false;
    }
    let order = select_oblog_takeover_order(head, &eligible_live);
    order.first().map(String::as_str) == Some(ctx.node_id.as_str())
}

async fn execute_stateless_failover_takeover(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    head: strata_node::coord::PartitionHead,
    token: strata_substrate::VersionToken,
) -> Result<bool> {
    let pid = head.partition_id.clone();
    let Some(new_head) = ctx
        .partitions
        .mount_stateless_failover(ctx, schema, head, token)
        .await?
    else {
        return Ok(false);
    };
    let _ = update_routing_partition_owner(
        ctx.env.as_ref(),
        ctx.generation(),
        &schema.namespace,
        &schema.keyspace,
        &pid,
        &ctx.node_id,
        new_head.epoch,
        Some(&new_head),
    )
    .await?;
    tracing::info!(
        partition_id = %pid,
        new_epoch = new_head.epoch.0,
        "background stateless failover completed"
    );
    Ok(true)
}
