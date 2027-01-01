//! `StrataAdmin` DR orchestration RPC handlers (`GetDrStatus`, `FreezeRegion`, `PromoteRegion`).

use std::collections::BTreeSet;

use crate::grpc::auth::VerifiedCaller;
use strata_node::dr::{
    DrError, PromoteRegionRequest, RegionState, freeze_region, load_region_dr_state, promote_region,
};
use strata_node::ops::AuditActor;
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::config::DrRole;
use crate::grpc::data_service::replica_ops::ensure_not_read_replica;
use crate::grpc::{ServerContext, wait_for_shutdown};

/// Returns this node's DR role, generation, freeze status, mirror backlog, and replica lag.
pub(super) async fn get_dr_status_op(
    ctx: &ServerContext,
) -> Result<v1::GetDrStatusResponse, Status> {
    let snap = ctx.metrics.dr.snapshot();
    let (role, generation, lag_ms, applied_pos, applied_epoch, active_ep) =
        if let Some(status) = ctx.read_replica_status().await {
            (
                "read-replica",
                status.generation,
                status.replication_lag_us / 1_000,
                status.applied_position.0,
                status.applied_epoch.0,
                status.active_region_hint,
            )
        } else {
            let role = match ctx.dr_config.role {
                DrRole::Active => "active",
                DrRole::ReadReplica => "read-replica",
            };
            (
                role,
                ctx.dr_config.generation.get(),
                0,
                0,
                0,
                ctx.dr_config.active_region_endpoint.clone(),
            )
        };
    Ok(v1::GetDrStatusResponse {
        role: role.to_owned(),
        generation,
        frozen: snap.frozen,
        mirror_pending_items: ctx.metrics.dr_mirror_pending(),
        replica_lag_ms: lag_ms,
        replica_applied_position: applied_pos,
        replica_applied_epoch: applied_epoch,
        active_region_endpoint: active_ep,
    })
}

/// Fences the active region against writes (`dr/state.json` -> `Frozen`), sets the in-process
/// freeze gate immediately, and optionally flushes all pending DR mirrors for RPO-0 switchover.
pub(super) async fn freeze_region_op(
    ctx: &ServerContext,
    req: v1::FreezeRegionRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::FreezeRegionResponse, Status> {
    if ctx.is_read_replica() {
        return Err(ensure_not_read_replica(ctx).unwrap_err());
    }
    let actor = caller_to_actor(caller);
    let now_us = ctx.env.clock().wall().0;
    let region_id = if req.region_id.trim().is_empty() {
        ctx.zone.clone()
    } else {
        req.region_id
    };

    let was_frozen = ctx.metrics.dr.is_frozen();
    ctx.metrics.dr.set_frozen(true);
    let freeze_fut = freeze_region(
        ctx.env.primary_store(),
        &region_id,
        ctx.dr_config.generation,
        now_us,
        actor,
        &req.reason,
    );
    let report = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            ctx.metrics.dr.set_frozen(was_frozen);
            return Err(Status::unavailable("server shutting down"));
        }
        res = freeze_fut => match res {
            Ok(report) => report,
            Err(err) => {
                ctx.metrics.dr.set_frozen(was_frozen);
                return Err(map_dr_admin_error(err));
            }
        },
    };

    let flushed = if req.flush_mirror {
        flush_dr_mirror_for_freeze(ctx, shutdown_rx).await?
    } else {
        0
    };

    Ok(v1::FreezeRegionResponse {
        region_id: report.region_id,
        generation: report.generation,
        frozen_at_micros: i64::try_from(report.frozen_at_us).unwrap_or(i64::MAX),
        already_frozen: report.already_frozen,
        flushed_mirror_objects: flushed,
        audit_record_path: report.audit_path,
    })
}

async fn flush_dr_mirror_for_freeze(
    ctx: &ServerContext,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<u64, Status> {
    let mut flushed = 0_u64;
    for _ in 0..2 {
        let flush_fut = ctx.run_dr_mirror_once();
        let flush_res = tokio::select! {
            biased;
            () = wait_for_shutdown(shutdown_rx) => {
                return Err(Status::unavailable("server shutting down"));
            }
            res = flush_fut => res.map_err(|e| Status::internal(e.to_string()))?,
        };
        let Some(mirror_report) = flush_res else {
            break;
        };
        flushed = flushed.saturating_add(mirror_report.uploaded as u64);
        if mirror_report.failed > 0 {
            return Err(Status::unavailable(format!(
                "DR mirror flush incomplete: {} failed, {} pending",
                mirror_report.failed,
                ctx.metrics.dr_mirror_pending()
            )));
        }
        if ctx.metrics.dr_mirror_pending() == 0 {
            break;
        }
    }
    if ctx.metrics.dr_mirror_pending() > 0 {
        return Err(Status::unavailable(format!(
            "DR mirror flush incomplete: {} pending",
            ctx.metrics.dr_mirror_pending()
        )));
    }
    Ok(flushed)
}

/// Promotes a standby region bucket from `gen-{g}` to `gen-{g+1}`, materializing promoted heads,
/// schemas, bootstrap `STSG` segments, and `SstManifest` bases.
pub(super) async fn promote_region_op(
    ctx: &ServerContext,
    req: v1::PromoteRegionRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::PromoteRegionResponse, Status> {
    if !ctx.is_read_replica() {
        return Err(Status::failed_precondition(
            "PromoteRegion may only be invoked on a read-replica standby node",
        ));
    }
    let actor = caller_to_actor(caller);
    let region_id = if req.region_id.trim().is_empty() {
        ctx.zone.clone()
    } else {
        req.region_id
    };
    let target_owner = if req.target_owner_node_id.trim().is_empty() {
        ctx.node_id.clone()
    } else {
        req.target_owner_node_id
    };
    let mut replicas: BTreeSet<String> = req.new_replicas.into_iter().collect();
    if replicas.is_empty() {
        replicas.insert(target_owner.clone());
    }
    let domain_req = PromoteRegionRequest {
        region_id,
        current_generation: ctx.dr_config.generation,
        target_owner_node_id: target_owner,
        new_replicas: replicas,
        active_region_endpoint: req.active_region_endpoint,
        reason: req.reason,
        dry_run: req.dry_run,
    };

    let promo_fut = promote_region(ctx.env.primary_store(), &domain_req, ctx.env.clock(), actor);
    let report = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = promo_fut => res.map_err(map_dr_admin_error)?,
    };

    Ok(v1::PromoteRegionResponse {
        region_id: report.region_id,
        previous_generation: report.previous_generation,
        new_generation: report.new_generation,
        promoted_partitions: report.promoted_partitions as u64,
        promoted_schemas: report.promoted_schemas as u64,
        materialized_documents: report.materialized_documents as u64,
        applied_position: report.applied_position.0,
        dry_run: report.dry_run,
        audit_record_path: report.audit_path,
    })
}

/// Checks `dr/state.json` on an active node and updates `ctx.metrics.dr.set_frozen(...)`
/// if the region has been frozen or demoted to a newer generation.
pub(crate) async fn refresh_region_freeze_gate(ctx: &ServerContext) {
    if ctx.is_read_replica() {
        return;
    }
    if let Ok(Some((state, _))) = load_region_dr_state(ctx.env.primary_store()).await {
        let should_freeze =
            state.role != RegionState::Active || state.generation > ctx.dr_config.generation.get();
        ctx.metrics.dr.set_frozen(should_freeze);
    }
}

fn caller_to_actor(caller: Option<&VerifiedCaller>) -> AuditActor {
    match caller {
        Some(c) => AuditActor::new(c.identity.sub.clone(), c.identity.client_id.clone()),
        None => AuditActor::local_operator(),
    }
}

fn map_dr_admin_error(err: DrError) -> Status {
    match err {
        DrError::InvalidOrchestration(msg) | DrError::InvalidPath(msg) => {
            Status::invalid_argument(msg)
        }
        DrError::GenerationConflict { .. } | DrError::HeadCasConflict(_) => {
            Status::failed_precondition(err.to_string())
        }
        DrError::MirrorDrainIncomplete { .. } => Status::unavailable(err.to_string()),
        other => Status::internal(other.to_string()),
    }
}
