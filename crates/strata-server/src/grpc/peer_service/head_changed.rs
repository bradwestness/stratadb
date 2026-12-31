//! Live `PeerReplication::HeadChanged` reaction handler across primary and dynamic partitions.

use strata_node::coord::{CoordError, PartitionState, load_head};
use strata_proto::peer::v1;
use strata_substrate::{Env, Epoch};

use crate::grpc::ServerContext;

/// Reacts to a peer `HeadChanged` notification:
/// - Steps down any stale local owner whose epoch is lower than the authoritative head,
///   demoting owned dynamic `Full` partitions in-place to passive replicas when this node remains
///   in `head.replicas`/`head.learners` (`H2`).
/// - Evicts stale passive replicas when sealed or no longer listed in `head.replicas`/`learners`.
/// - Adopts newly assigned partitions if `head.owner == ctx.node_id` and not yet mounted locally.
pub(super) async fn react_to_head_changed(ctx: &ServerContext, req: &v1::HeadChangedRequest) {
    let pid = &req.partition_id;
    let new_epoch = Epoch(req.epoch);
    let head = match load_head(ctx.env.primary_store(), pid).await {
        Ok((h, _)) => h,
        Err(CoordError::HeadNotFound(_)) => return,
        Err(err) => {
            tracing::debug!(partition_id = %pid, error = %err, "head_changed load_head failed");
            return;
        }
    };
    if head.epoch < new_epoch {
        return;
    }

    // 1. Primary partition: serialize step-down under owner_lifecycle.
    if pid == &ctx.partition_id {
        if head.owner != ctx.node_id {
            step_down_primary_owner(ctx, head.epoch).await;
        } else if head.state == PartitionState::Active && !ctx.is_draining() {
            adopt_owner_on_head_changed(ctx, pid).await;
        }
        return;
    }

    // 2. Dynamic partition owned by another node: demote/remove stale owner or mount/evict passive.
    if head.owner != ctx.node_id {
        if let Err(err) = ctx
            .partitions
            .reconcile_dynamic_head_change(ctx, &head)
            .await
        {
            tracing::debug!(partition_id = %pid, error = %err, "head_changed reconcile failed");
        }
        return;
    }

    // 3. Dynamic partition assigned to this node: trigger immediate adoption.
    if head.state == PartitionState::Active && !ctx.is_draining() {
        adopt_owner_on_head_changed(ctx, pid).await;
    }
}

async fn adopt_owner_on_head_changed(ctx: &ServerContext, pid: &str) {
    let already_owned = if pid == ctx.partition_id {
        ctx.owner_store().await.is_some() || ctx.stateless.read().await.is_some()
    } else {
        ctx.partitions.find_by_id(pid).await.is_some()
    };
    if !already_owned
        && let Err(err) =
            crate::runtime::elasticity_runtime::adopt_assigned_partitions_once(ctx).await
    {
        tracing::debug!(partition_id = %pid, error = %err, "head_changed adoption deferred");
    }
}

async fn step_down_primary_owner(ctx: &ServerContext, head_epoch: Epoch) {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if let Some(store_arc) = ctx.owner_store().await {
        let mut guard = store_arc.lock().await;
        if guard.owner().head().epoch < head_epoch {
            guard.owner_mut().step_down();
            drop(guard);
            ctx.clear_owner_store().await;
        }
    }
    let stateless_opt = ctx.stateless.read().await.clone();
    if let Some(rt) = stateless_opt {
        let mut owner = rt.owner.lock().await;
        if owner.head().epoch < head_epoch {
            owner.mark_fenced();
            drop(owner);
            *ctx.stateless.write().await = None;
        }
    }
}
