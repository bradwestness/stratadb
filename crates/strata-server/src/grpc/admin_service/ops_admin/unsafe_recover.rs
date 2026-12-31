//! Local owner reconciliation after `UnsafeRecover` (`Full` and stateless primary/dynamic).

use strata_node::TierProfile;
use strata_node::coord::load_head;
use strata_node::repl::PartitionOwner;
use strata_substrate::Env;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::runtime::oblog_runtime::activate_stateless_on_context;
use crate::runtime::owner_startup::attach_bootstrap;
use crate::runtime::try_install_activated_store;

/// Steps down any stale local owner (`Full` or stateless) after `UnsafeRecover` and immediately
/// re-activates the partition at `new_epoch` when `new_owner == ctx.node_id`.
pub(in crate::grpc::admin_service::ops_admin) async fn reconcile_local_after_unsafe_recover(
    ctx: &ServerContext,
    partition_id: &str,
    new_owner: &str,
) -> Result<(), Status> {
    if partition_id == ctx.partition_id {
        return reconcile_primary_after_unsafe_recover(ctx, partition_id, new_owner).await;
    }
    ctx.partitions
        .replace_after_unsafe_recover(ctx, partition_id, new_owner)
        .await
        .map_err(|e| Status::internal(format!("reconcile dynamic partition {partition_id}: {e}")))
}

async fn reconcile_primary_after_unsafe_recover(
    ctx: &ServerContext,
    partition_id: &str,
    new_owner: &str,
) -> Result<(), Status> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if let Some(stateless) = ctx.stateless.write().await.take() {
        stateless.owner.lock().await.mark_fenced();
        if new_owner == ctx.node_id {
            let (head, _) = load_head(ctx.env.primary_store(), partition_id)
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            if matches!(
                head.tier_profile,
                TierProfile::Object | TierProfile::MemoryObject
            ) {
                activate_stateless_on_context(ctx, head.tier_profile)
                    .await
                    .map_err(|e| {
                        Status::internal(format!("reactivate stateless after unsafe recover: {e}"))
                    })?;
            }
        }
        return Ok(());
    }

    if let Some(store_arc) = ctx.owner_store().await {
        store_arc.lock().await.owner_mut().step_down();
    }
    ctx.clear_owner_store().await;
    if new_owner == ctx.node_id
        && let Some(replica) = ctx.replica.clone()
    {
        let (head, token) = load_head(ctx.env.primary_store(), partition_id)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let owner = PartitionOwner::new(&ctx.node_id, head, token, replica)
            .map_err(|e| Status::internal(e.to_string()))?;
        let mut owner = attach_bootstrap(ctx, owner)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        owner
            .recover_and_activate(ctx.env.as_ref())
            .await
            .map_err(|e| Status::internal(format!("reactivate after unsafe recover: {e}")))?;
        try_install_activated_store(
            ctx,
            owner,
            ctx.configured_group_depth,
            ctx.bootstrap_archive.as_ref(),
        )
        .await
        .map_err(|(e, _)| Status::internal(e.to_string()))?;
    }
    Ok(())
}
