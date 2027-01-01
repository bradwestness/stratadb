//! Operator control-plane handlers for `StrataAdminService`: `DrainNode` (with live liveness
//! `draining` publish + graceful ownership handoff), `Scrub`, `RestoreToPoint`,
//! `RestoreCluster` (secondary -> primary), and `UnsafeRecover` (with local owner reload).

mod drain;
mod restore;
mod unsafe_recover;
mod upgrade_gate;

use std::num::NonZeroU64;

use strata_node::ops::{
    AuditActor, OpsError, restore_cluster_from_secondary, scrub_partition, unsafe_recover_head,
};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::auth::VerifiedCaller;
use crate::grpc::{ServerContext, map_coord_error, map_doc_error, wait_for_shutdown};

pub(super) use self::drain::drain_node_op;
use self::restore::execute_restore_to_point;
use self::unsafe_recover::reconcile_local_after_unsafe_recover;
pub(super) use self::upgrade_gate::{get_upgrade_gate_op, set_upgrade_gate_op};

fn actor_from_caller(caller: Option<&VerifiedCaller>) -> AuditActor {
    match caller {
        Some(c) => AuditActor::new(c.identity.sub.clone(), c.identity.client_id.clone()),
        None => AuditActor::local_operator(),
    }
}

pub(super) async fn run_or_shutdown<T>(
    shutdown_rx: &mut watch::Receiver<bool>,
    fut: impl std::future::Future<Output = T>,
) -> Result<T, Status> {
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => Err(Status::unavailable("server shutting down")),
        res = fut => Ok(res),
    }
}

pub(super) fn validate_id(field: &str, id: &str) -> Result<(), Status> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(Status::invalid_argument(format!("invalid {field}: {id:?}")));
    }
    Ok(())
}

pub(super) fn map_ops_error(err: &OpsError) -> Status {
    match err {
        OpsError::InvalidArgument(_) | OpsError::InvalidReplicationFactor(_) => {
            Status::invalid_argument(err.to_string())
        }
        OpsError::InsufficientNodes { .. } => Status::failed_precondition(err.to_string()),
        OpsError::HeadCasConflict(pid) => {
            Status::aborted(format!("concurrent head update on partition {pid}"))
        }
        OpsError::Coord(e) => map_coord_error(e),
        OpsError::Doc(e) => map_doc_error(e),
        OpsError::Codec(msg) => Status::internal(msg.clone()),
        OpsError::Manifest(e) => Status::internal(e.to_string()),
        OpsError::Store(e) => Status::unavailable(e.to_string()),
    }
}

pub(super) async fn scrub_op(
    ctx: &ServerContext,
    req: v1::ScrubRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::ScrubResponse, Status> {
    let partition_id = if req.partition_id.is_empty() {
        ctx.partition_id.clone()
    } else {
        validate_id("partition_id", &req.partition_id)?;
        req.partition_id
    };
    let generation = NonZeroU64::new(req.generation.unwrap_or(ctx.generation().get()))
        .ok_or_else(|| Status::invalid_argument("generation must be >= 1"))?;
    let report = run_or_shutdown(
        shutdown_rx,
        scrub_partition(
            ctx.env.as_ref(),
            generation,
            &partition_id,
            actor_from_caller(caller),
        ),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(v1::ScrubResponse {
        partition_id: report.partition_id,
        ssts_checked: report.ssts_checked,
        bytes_checked: report.bytes_checked,
        issues: report.issues,
        audit_record_path: report.audit_path,
    })
}

pub(super) async fn restore_to_point_op(
    ctx: &ServerContext,
    req: v1::RestoreToPointRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::RestoreToPointResponse, Status> {
    execute_restore_to_point(ctx, req, actor_from_caller(caller), shutdown_rx).await
}

pub(super) async fn restore_cluster_op(
    ctx: &ServerContext,
    req: v1::RestoreClusterRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::RestoreClusterResponse, Status> {
    let generation = req.generation.unwrap_or(ctx.generation().get());
    let now_us = ctx.env.clock().wall().0;
    let secondary = match ctx.env.secondary_store() {
        Some(sec) => sec,
        None if req.dry_run => ctx.env.primary_store(),
        None => {
            return Err(Status::failed_precondition(
                "RestoreCluster requires [substrate.secondary] object store to be configured",
            ));
        }
    };
    let report = run_or_shutdown(
        shutdown_rx,
        restore_cluster_from_secondary(
            ctx.env.primary_store(),
            secondary,
            generation,
            now_us,
            req.dry_run,
            actor_from_caller(caller),
            &req.reason,
        ),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    if !req.dry_run && report.restored_heads > 0 {
        step_down_stale_local_owner_after_restore(ctx).await;
    }
    Ok(v1::RestoreClusterResponse {
        restored_heads: report.restored_heads as u64,
        restored_schemas: report.restored_schemas as u64,
        copied_objects: report.copied_objects as u64,
        audit_record_path: report.audit_path,
    })
}

fn head_differs(
    cur: &strata_node::coord::PartitionHead,
    fresh: &strata_node::coord::PartitionHead,
) -> bool {
    cur.epoch != fresh.epoch || cur.revision != fresh.revision || cur.owner != fresh.owner
}

async fn step_down_bootstrap_owners(
    ctx: &ServerContext,
    fresh_head: &strata_node::coord::PartitionHead,
) {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if let Some(store_arc) = ctx.owner_store().await {
        let stale = {
            let mut guard = store_arc.lock().await;
            let changed = head_differs(guard.owner().head(), fresh_head);
            if changed {
                guard.owner_mut().step_down();
            }
            changed
        };
        if stale {
            ctx.clear_owner_store().await;
        }
    }
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let stale = {
            let mut guard = stateless.owner.lock().await;
            let changed = head_differs(guard.head(), fresh_head);
            if changed {
                guard.step_down();
            }
            changed
        };
        if stale {
            *ctx.stateless.write().await = None;
        }
    }
}

async fn step_down_dynamic_partition(
    part: &crate::grpc::partitions::MountedPartition,
    fresh_head: &strata_node::coord::PartitionHead,
) -> bool {
    if let Some((_, _, store_arc)) = part.as_full() {
        let mut guard = store_arc.lock().await;
        let changed = head_differs(guard.owner().head(), fresh_head);
        if changed {
            guard.owner_mut().step_down();
        }
        return changed;
    }
    if let Some(stateless) = part.as_stateless() {
        let mut guard = stateless.owner.lock().await;
        let changed = head_differs(guard.head(), fresh_head);
        if changed {
            guard.step_down();
        }
        return changed;
    }
    false
}

async fn step_down_stale_local_owner_after_restore(ctx: &ServerContext) {
    let store = ctx.env.primary_store();
    if let Ok((fresh_head, _)) = strata_node::coord::load_head(store, &ctx.partition_id).await {
        step_down_bootstrap_owners(ctx, &fresh_head).await;
    }
    for part in ctx.partitions.list_all_active().await {
        if let Ok((fresh_head, _)) = strata_node::coord::load_head(store, &part.partition_id).await
            && step_down_dynamic_partition(&part, &fresh_head).await
        {
            ctx.partitions
                .deactivate_in_keyspace(&part.namespace, &part.keyspace, &part.partition_id)
                .await;
            ctx.backpressure
                .evict_partition_upload_lag(&part.partition_id);
            ctx.dispatchers.evict_partition(&part.partition_id).await;
        }
    }
}

pub(super) async fn unsafe_recover_op(
    ctx: &ServerContext,
    req: v1::UnsafeRecoverRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::UnsafeRecoverResponse, Status> {
    let partition_id = if req.partition_id.is_empty() {
        ctx.partition_id.clone()
    } else {
        validate_id("partition_id", &req.partition_id)?;
        req.partition_id
    };
    let new_owner = if req.new_owner.is_empty() {
        ctx.node_id.clone()
    } else {
        validate_id("new_owner", &req.new_owner)?;
        req.new_owner
    };
    // Before bumping head.epoch via unsafe_recover_head, fold any locally hosted stateless
    // overlay so same-incarnation re-activation never discards unfolded writes.
    fold_local_stateless_before_unsafe_recover(ctx, &partition_id).await;

    let report = run_or_shutdown(
        shutdown_rx,
        unsafe_recover_head(
            ctx.env.as_ref(),
            ctx.generation().get(),
            &partition_id,
            &new_owner,
            &req.reason,
            actor_from_caller(caller),
        ),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;

    Box::pin(run_or_shutdown(
        shutdown_rx,
        reconcile_local_after_unsafe_recover(ctx, &report.partition_id, &report.new_owner),
    ))
    .await??;

    Ok(v1::UnsafeRecoverResponse {
        partition_id: report.partition_id,
        previous_epoch: report.previous_epoch,
        new_epoch: report.new_epoch,
        new_owner: report.new_owner,
        audit_record_path: report.audit_path,
    })
}

async fn fold_local_stateless_before_unsafe_recover(ctx: &ServerContext, partition_id: &str) {
    if partition_id == ctx.partition_id
        && let Some(stateless) = ctx.stateless.read().await.clone()
    {
        let mut owner = stateless.owner.lock().await;
        if !owner.is_stepped_down() && owner.overlay_len() > 0 {
            let _ = owner.fold_to_sst(ctx.env.as_ref()).await;
        }
        return;
    }
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await
        && let Some(stateless) = part.as_stateless()
    {
        let mut owner = stateless.owner.lock().await;
        if !owner.is_stepped_down() && owner.overlay_len() > 0 {
            let _ = owner.fold_to_sst(ctx.env.as_ref()).await;
        }
    }
}
