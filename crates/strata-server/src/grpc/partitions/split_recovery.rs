//! Crash-safe startup split roll-forward and unsealed split-intent abort for [`super::PartitionRegistry`].

use anyhow::{Context, Result};
use strata_node::catalog::{
    KeyspaceSchema, PartitionRoutingEntry, RoutingTable, decode_hex, load_latest_routing,
};
use strata_node::coord::{KeyRangeHex, PartitionHead, PartitionState, load_head};
use strata_node::repl::ReplicaState;
use strata_node::split::{
    RollForwardPlan, abort_unsealed_split, find_seal_record, roll_forward_split,
};
use strata_substrate::Env;

use crate::grpc::ServerContext;

const MAX_STARTUP_SPLIT_ROLLFORWARD_PASSES: usize = 8;

/// Reconciles any unsealed `split_intent` (aborting cleanly) or post-`Seal` / `Split` parent
/// whose child routing version has not yet been published (rolling forward idempotently).
pub(super) async fn reconcile_pending_splits(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    mut routing: RoutingTable,
) -> Result<RoutingTable> {
    let store = ctx.env.primary_store();
    for _ in 0..MAX_STARTUP_SPLIT_ROLLFORWARD_PASSES {
        let mut rolled_forward = false;
        for part in &routing.partitions {
            if part.sealed || part.owner != ctx.node_id {
                continue;
            }
            let head = match load_head(store, &part.partition_id).await {
                Ok((head, _)) => head,
                Err(strata_node::coord::CoordError::HeadNotFound(_)) => continue,
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("load head {} during split recovery", part.partition_id)
                    });
                }
            };
            if reconcile_one_partition_split(ctx, schema, &routing, part, &head).await? {
                rolled_forward = true;
            }
        }
        if !rolled_forward {
            return Ok(routing);
        }
        routing = load_latest_routing(store, ctx.generation(), &schema.namespace, &schema.keyspace)
            .await
            .with_context(|| {
                format!(
                    "reload routing for {}/{} after split roll-forward",
                    schema.namespace, schema.keyspace
                )
            })?
            .0;
    }
    Ok(routing)
}

async fn reconcile_one_partition_split(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    routing: &RoutingTable,
    part: &PartitionRoutingEntry,
    head: &PartitionHead,
) -> Result<bool> {
    let is_primary = part.partition_id == ctx.partition_id
        && schema.namespace == ctx.namespace
        && schema.keyspace == ctx.keyspace;
    if head.state == PartitionState::Split {
        let Some(meta) = head.split_result.as_deref() else {
            return Ok(false);
        };
        let plan = build_roll_forward_plan(
            ctx,
            schema,
            head,
            &meta.split_key_hex,
            &meta.left_child_id,
            &meta.right_child_id,
            meta.seal_position,
            meta.routing_version,
        )
        .await?;
        let _ = roll_forward_split(ctx.env.as_ref(), &plan)
            .await
            .with_context(|| format!("roll forward split parent {}", head.partition_id))?;
        sync_primary_split_head(ctx, is_primary).await;
        return Ok(true);
    }

    let Some(intent) = head.split_intent.as_deref() else {
        return Ok(false);
    };
    let seal_pos = match intent.sealed_position {
        Some(pos) => Some(pos),
        None => probe_local_seal_position(ctx, head, is_primary).await?,
    };
    let Some(seal_position) = seal_pos else {
        let _ = abort_unsealed_split(ctx.env.as_ref(), &head.partition_id)
            .await
            .with_context(|| format!("abort unsealed split on {}", head.partition_id))?;
        return Ok(false);
    };

    let target_ver = intent
        .target_routing_version
        .max(routing.version.saturating_add(1));
    let plan = build_roll_forward_plan(
        ctx,
        schema,
        head,
        &intent.split_key_hex,
        &intent.left_child_id,
        &intent.right_child_id,
        seal_position,
        target_ver,
    )
    .await?;
    let _ = roll_forward_split(ctx.env.as_ref(), &plan)
        .await
        .with_context(|| format!("roll forward sealed split parent {}", head.partition_id))?;
    sync_primary_split_head(ctx, is_primary).await;
    Ok(true)
}

async fn probe_local_seal_position(
    ctx: &ServerContext,
    head: &PartitionHead,
    is_primary: bool,
) -> Result<Option<strata_substrate::LogPosition>> {
    let partition_id = head.partition_id.as_str();
    if matches!(
        head.tier_profile,
        strata_node::TierProfile::Object | strata_node::TierProfile::MemoryObject
    ) {
        if is_primary
            && let Some(rt) = ctx.stateless.read().await.clone()
            && let Some((pos, _)) = rt.owner.lock().await.find_split_seal()
        {
            return Ok(Some(pos));
        }
        if let Some(part) = ctx.partitions.find_by_id(partition_id).await
            && let Some(rt) = part.as_stateless()
            && let Some((pos, _)) = rt.owner.lock().await.find_split_seal()
        {
            return Ok(Some(pos));
        }
        return Ok(None);
    }
    if is_primary {
        let Some(replica) = &ctx.replica else {
            return Ok(None);
        };
        return Ok(find_seal_record(replica)
            .await
            .context("scan primary replica for Seal record")?
            .map(|(pos, _)| pos));
    }
    let log = ctx
        .env
        .open_dynamic_partition_log(partition_id)
        .with_context(|| format!("open log for split recovery on {partition_id}"))?;
    let replica = ReplicaState::open(partition_id, &log)
        .await
        .with_context(|| format!("open replica for split recovery on {partition_id}"))?;
    let found = find_seal_record(&replica)
        .await
        .with_context(|| format!("scan dynamic replica {partition_id} for Seal record"))?
        .map(|(pos, _)| pos);
    Ok(found)
}

async fn sync_primary_split_head(ctx: &ServerContext, is_primary: bool) {
    if !is_primary {
        return;
    }
    if let Ok((fresh_head, _)) = load_head(ctx.env.primary_store(), &ctx.partition_id).await
        && fresh_head.state == PartitionState::Split
    {
        if ctx.owner_store().await.is_some() {
            ctx.clear_owner_store().await;
        }
        if let Some(rt) = ctx.stateless.write().await.take() {
            rt.owner.lock().await.mark_fenced();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn build_roll_forward_plan(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    head: &PartitionHead,
    split_key_hex: &str,
    left_child_id: &str,
    right_child_id: &str,
    seal_position: strata_substrate::LogPosition,
    target_routing_version: std::num::NonZeroU64,
) -> Result<RollForwardPlan> {
    let split_key = decode_hex(split_key_hex).context("decode split_key_hex")?;
    let parent_range = head.range.clone().unwrap_or(KeyRangeHex {
        min_key_hex: String::new(),
        max_key_hex: String::new(),
    });
    let right_child_owner = match load_head(ctx.env.primary_store(), right_child_id).await {
        Ok((right_head, _)) => right_head.owner,
        Err(_) => head.owner.clone(),
    };
    Ok(RollForwardPlan {
        generation: schema.generation,
        namespace: schema.namespace.clone(),
        keyspace: schema.keyspace.clone(),
        parent_partition_id: head.partition_id.clone(),
        parent_epoch: head.epoch,
        parent_range,
        parent_replicas: head.replicas.clone(),
        parent_owner: head.owner.clone(),
        right_child_owner,
        tier_profile: head.tier_profile,
        retention_class: head.retention_class,
        split_key,
        left_child_id: left_child_id.to_owned(),
        right_child_id: right_child_id.to_owned(),
        seal_position,
        target_routing_version,
    })
}
