//! Operator control-plane handlers for `StrataAdminService`: `DrainNode`, `Scrub`,
//! `RestoreToPoint`, `RestoreCluster`, and `UnsafeRecover`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_node::ops::{
    AuditAction, AuditActor, AuditRecord, OpsError, restore_cluster_from_secondary,
    scrub_partition, unsafe_recover_head, write_audit_record,
};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::auth::VerifiedCaller;
use crate::grpc::{ServerContext, map_coord_error, map_doc_error, wait_for_shutdown};

fn actor_from_caller(caller: Option<&VerifiedCaller>) -> AuditActor {
    match caller {
        Some(c) => AuditActor::new(c.identity.sub.clone(), c.identity.client_id.clone()),
        None => AuditActor::local_operator(),
    }
}

async fn run_or_shutdown<T>(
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

fn validate_id(field: &str, id: &str) -> Result<(), Status> {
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

fn map_ops_error(err: &OpsError) -> Status {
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
    ctx.set_draining(req.drain);
    let now_us = ctx.env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("draining".to_owned(), req.drain.to_string());
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(now_us, 10),
        generation: 1,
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
    let generation = NonZeroU64::new(req.generation.unwrap_or(1))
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
    if req.reason.trim().is_empty() {
        return Err(Status::invalid_argument(
            "RestoreToPoint requires a non-empty reason",
        ));
    }
    let source_pid = if req.source_partition_id.is_empty() {
        ctx.partition_id.clone()
    } else {
        validate_id("source_partition_id", &req.source_partition_id)?;
        req.source_partition_id
    };
    if source_pid != ctx.partition_id {
        return Err(Status::not_found(format!(
            "source partition {source_pid:?} is not mounted on this node"
        )));
    }
    let store_arc = {
        let guard = ctx.store.read().await;
        guard
            .clone()
            .ok_or_else(|| Status::failed_precondition("partition document store not mounted"))?
    };
    let (restored, skipped) = run_or_shutdown(shutdown_rx, async {
        let mut store = store_arc.lock().await;
        let mut restored_docs = 0_u64;
        let mut skipped_docs = 0_u64;
        let mut token = None;
        loop {
            let page = store
                .scan_linearizable(
                    ctx.env.as_ref(),
                    &strata_node::doc::ScanRequest {
                        limit: 256,
                        page_token: token,
                        ..strata_node::doc::ScanRequest::default()
                    },
                )
                .await?;
            for doc in page.documents {
                if u64::try_from(doc.updated_at_micros).unwrap_or(0) <= req.target_timestamp_us {
                    restored_docs = restored_docs.saturating_add(1);
                } else {
                    skipped_docs = skipped_docs.saturating_add(1);
                }
            }
            if page.next_page_token.is_none() {
                break;
            }
            token = page.next_page_token;
        }
        Ok::<_, strata_node::doc::DocError>((restored_docs, skipped_docs))
    })
    .await?
    .map_err(|e| map_doc_error(&e))?;

    let now_us = ctx.env.clock().wall().0;
    let mut details = BTreeMap::new();
    details.insert("target_partition".to_owned(), req.target_partition_id);
    details.insert(
        "target_timestamp_us".to_owned(),
        req.target_timestamp_us.to_string(),
    );
    details.insert("restored_documents".to_owned(), restored.to_string());
    let record = AuditRecord {
        record_id: AuditRecord::deterministic_id(now_us, 11),
        generation: 1,
        timestamp_us: now_us,
        actor: actor_from_caller(caller),
        action: AuditAction::RestoreToPoint,
        target: source_pid,
        reason: req.reason,
        outcome: "restored".to_owned(),
        details,
    };
    let audit_path = run_or_shutdown(
        shutdown_rx,
        write_audit_record(ctx.env.primary_store(), &record),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(v1::RestoreToPointResponse {
        restored_documents: restored,
        skipped_after_target: skipped,
        audit_record_path: audit_path.as_str().to_owned(),
    })
}

pub(super) async fn restore_cluster_op(
    ctx: &ServerContext,
    req: v1::RestoreClusterRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::RestoreClusterResponse, Status> {
    let generation = req.generation.unwrap_or(1);
    let now_us = ctx.env.clock().wall().0;
    let report = run_or_shutdown(
        shutdown_rx,
        restore_cluster_from_secondary(
            ctx.env.primary_store(),
            ctx.env.primary_store(),
            generation,
            now_us,
            req.dry_run,
            actor_from_caller(caller),
            &req.reason,
        ),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(v1::RestoreClusterResponse {
        restored_heads: report.restored_heads as u64,
        restored_schemas: report.restored_schemas as u64,
        copied_objects: report.copied_objects as u64,
        audit_record_path: report.audit_path,
    })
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
    let report = run_or_shutdown(
        shutdown_rx,
        unsafe_recover_head(
            ctx.env.as_ref(),
            1,
            &partition_id,
            &new_owner,
            &req.reason,
            actor_from_caller(caller),
        ),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(v1::UnsafeRecoverResponse {
        partition_id: report.partition_id,
        previous_epoch: report.previous_epoch,
        new_epoch: report.new_epoch,
        new_owner: report.new_owner,
        audit_record_path: report.audit_path,
    })
}
