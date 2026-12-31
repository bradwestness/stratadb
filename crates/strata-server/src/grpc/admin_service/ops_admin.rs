//! Operator control-plane handlers for `StrataAdminService`: `DrainNode` (with live liveness
//! `draining` publish + graceful ownership handoff), `Scrub`, `RestoreToPoint`,
//! `RestoreCluster` (secondary -> primary), and `UnsafeRecover` (with local owner reload).

mod restore;
mod unsafe_recover;

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_node::ops::{
    AuditAction, AuditActor, AuditRecord, OpsError, restore_cluster_from_secondary,
    scrub_partition, unsafe_recover_head, write_audit_record,
};
use strata_node::repl::{DEFAULT_HANDOFF_CATCHUP_BUDGET, execute_graceful_handoff};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::auth::VerifiedCaller;
use crate::grpc::{ServerContext, map_coord_error, map_doc_error, wait_for_shutdown};
use crate::runtime::discovery_runtime;

use self::restore::execute_restore_to_point;
use self::unsafe_recover::reconcile_local_after_unsafe_recover;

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

pub(super) async fn drain_node_op(
    ctx: &ServerContext,
    req: v1::DrainNodeRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::DrainNodeResponse, Status> {
    let target_node = if req.node_id.is_empty() {
        ctx.node_id.clone()
    } else {
        validate_id("node_id", &req.node_id)?;
        req.node_id
    };
    if target_node != ctx.node_id {
        return Err(Status::failed_precondition(format!(
            "DrainNode target {target_node:?} does not match local node {:?}",
            ctx.node_id
        )));
    }
    run_or_shutdown(shutdown_rx, ctx.publish_draining_liveness(req.drain))
        .await?
        .map_err(|e| Status::unavailable(format!("publish draining liveness: {e}")))?;
    ctx.set_draining(req.drain);

    let handed_off = if req.drain {
        drain_dispatchers_and_handoff(ctx, shutdown_rx).await?
    } else {
        Vec::new()
    };

    let now_us = ctx.env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("draining".to_owned(), req.drain.to_string());
    if !handed_off.is_empty() {
        details.insert("handed_off_partitions".to_owned(), handed_off.join(","));
    }
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(now_us, 10),
        generation: ctx.generation().get(),
        timestamp_us: now_us,
        actor: actor_from_caller(caller),
        action: AuditAction::DrainNode,
        target: target_node.clone(),
        reason: if req.reason.trim().is_empty() {
            "operator drain_node".to_owned()
        } else {
            req.reason
        },
        outcome: if req.drain { "draining" } else { "active" }.to_owned(),
        details,
    };
    let path = run_or_shutdown(
        shutdown_rx,
        write_audit_record(ctx.env.primary_store(), &record),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(v1::DrainNodeResponse {
        node_id: target_node,
        draining: req.drain,
        audit_record_path: path.as_str().to_owned(),
    })
}

async fn drain_dispatchers_and_handoff(
    ctx: &ServerContext,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<String>, Status> {
    ctx.dispatchers.notify_all().await;
    run_or_shutdown(shutdown_rx, ctx.dispatchers.flush_all(ctx)).await??;
    let handed = run_or_shutdown(shutdown_rx, handoff_owned_partitions(ctx)).await??;
    run_or_shutdown(shutdown_rx, ctx.dispatchers.flush_all(ctx)).await??;
    Ok(handed)
}

async fn handoff_owned_partitions(ctx: &ServerContext) -> Result<Vec<String>, Status> {
    let live_peers = discovery_runtime::discover_live_peers(ctx)
        .await
        .unwrap_or_default();
    let _ = discovery_runtime::refresh_peers_once(ctx).await;
    let mut handed_off = Vec::new();

    if let Some(entry) = handoff_primary_partition(ctx, &live_peers).await? {
        handed_off.push(entry);
    }
    for part in ctx.partitions.list_all_active().await {
        if let Some(entry) = handoff_dynamic_partition(ctx, &part, &live_peers).await? {
            handed_off.push(entry);
        }
    }
    Ok(handed_off)
}

async fn handoff_primary_partition(
    ctx: &ServerContext,
    live_peers: &[strata_node::ops::DiscoveredPeer],
) -> Result<Option<String>, Status> {
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if let Some(stateless) = ctx.stateless.write().await.take() {
        stateless.owner.lock().await.mark_fenced();
        ctx.dispatchers.evict_partition(&ctx.partition_id).await;
        return Ok(Some(format!("{}=>stepped_down", ctx.partition_id)));
    }
    let Some(store_arc) = ctx.owner_store().await else {
        return Ok(None);
    };
    let maybe_target = {
        let guard = store_arc.lock().await;
        select_handoff_target(ctx, &guard.owner().head().replicas, live_peers)
    };
    let Some(target) = maybe_target else {
        return Ok(None);
    };
    let (outcome, stepped_down) = {
        let mut guard = store_arc.lock().await;
        let res = execute_graceful_handoff(
            ctx.env.as_ref(),
            guard.owner_mut(),
            &target,
            DEFAULT_HANDOFF_CATCHUP_BUDGET,
        )
        .await;
        let stepped = guard.owner().is_stepped_down();
        (res, stepped)
    };
    if stepped_down {
        ctx.clear_owner_store().await;
        ctx.dispatchers.evict_partition(&ctx.partition_id).await;
    }
    let done = outcome.map_err(|e| Status::unavailable(format!("graceful handoff failed: {e}")))?;
    Ok(Some(format!(
        "{}=>{}",
        done.partition_id, done.target_owner
    )))
}

async fn handoff_dynamic_partition(
    ctx: &ServerContext,
    part: &std::sync::Arc<crate::grpc::partitions::MountedPartition>,
    live_peers: &[strata_node::ops::DiscoveredPeer],
) -> Result<Option<String>, Status> {
    if part.is_stateless() {
        let _ = ctx.partitions.remove_partition(&part.partition_id).await;
        crate::runtime::oblog_runtime::sync_oblog_owned_liveness(ctx).await;
        ctx.dispatchers.evict_partition(&part.partition_id).await;
        return Ok(Some(format!("{}=>stepped_down", part.partition_id)));
    }
    let Some((env, _, store_arc)) = part.as_full() else {
        return Ok(None);
    };
    let maybe_target = {
        let guard = store_arc.lock().await;
        select_handoff_target(ctx, &guard.owner().head().replicas, live_peers)
    };
    let Some(target) = maybe_target else {
        return Ok(None);
    };
    let (outcome, stepped_down) = {
        let mut guard = store_arc.lock().await;
        let res = execute_graceful_handoff(
            env.as_ref(),
            guard.owner_mut(),
            &target,
            DEFAULT_HANDOFF_CATCHUP_BUDGET,
        )
        .await;
        let stepped = guard.owner().is_stepped_down();
        (res, stepped)
    };
    if stepped_down {
        let _ = ctx.partitions.remove_partition(&part.partition_id).await;
        ctx.dispatchers.evict_partition(&part.partition_id).await;
    }
    let done = outcome.map_err(|e| {
        Status::unavailable(format!(
            "graceful handoff for {} failed: {e}",
            part.partition_id
        ))
    })?;
    Ok(Some(format!(
        "{}=>{}",
        done.partition_id, done.target_owner
    )))
}

fn select_handoff_target(
    ctx: &ServerContext,
    replicas: &std::collections::BTreeSet<String>,
    live_peers: &[strata_node::ops::DiscoveredPeer],
) -> Option<String> {
    replicas
        .iter()
        .find(|peer_id| {
            peer_id.as_str() != ctx.node_id
                && live_peers
                    .iter()
                    .any(|p| p.node_id == **peer_id && p.live && !p.capabilities.draining)
        })
        .cloned()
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

async fn step_down_stale_local_owner_after_restore(ctx: &ServerContext) {
    let Ok((fresh_head, _)) =
        strata_node::coord::load_head(ctx.env.primary_store(), &ctx.partition_id).await
    else {
        return;
    };
    let _lifecycle = ctx.owner_lifecycle.lock().await;
    if let Some(store_arc) = ctx.owner_store().await {
        let stale = {
            let mut guard = store_arc.lock().await;
            let cur = guard.owner().head();
            let changed = cur.epoch != fresh_head.epoch
                || cur.revision != fresh_head.revision
                || cur.owner != fresh_head.owner;
            if changed {
                guard.owner_mut().step_down();
            }
            changed
        };
        if stale {
            ctx.clear_owner_store().await;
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
