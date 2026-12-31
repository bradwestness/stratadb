//! `StrataData` handlers for strictly read-only cross-region standby replicas (`[dr].role = "read-replica"`).
//!
//! Serves local `EVENTUAL` (and `UNSPECIFIED`) `Get`, `GetMany`, and `Scan` queries from the
//! node's [`strata_node::dr::StandbyReadReplica`] while rejecting all mutations and
//! `LINEARIZABLE` reads with `FAILED_PRECONDITION` (`READ_ONLY_REPLICA`) carrying the optional
//! `active_region_endpoint` routing hint.

use std::collections::HashMap;

use bytes::Bytes;
use strata_node::doc::{GetManyRequest, ScanRequest};
use strata_node::dr::DrError;
use strata_proto::validate::{validate_get_many_request, validate_scan_request};
use strata_proto::{encode_error_detail, v1};
use strata_substrate::{Clock, Env};
use tonic::{Code, Response, Status};

use crate::grpc::convert::{
    ensure_hosted_keyspace, stored_doc_to_proto, tuple_key_to_encoded_bytes,
};
use crate::grpc::{ERROR_DOMAIN, ServerContext, map_doc_error, map_proto_error};

use super::get_many::{GetManyStream, build_get_many_response};
use super::scan::{build_scan_response, proto_pattern_to_domain};

/// Rejects write RPCs (`Put`, `Patch`, `Delete`, `Batch`) and mutating admin RPCs when running
/// as a read-only cross-region replica or when the active region has been frozen for DR switchover.
pub(crate) fn ensure_not_read_replica(ctx: &ServerContext) -> Result<(), Status> {
    if ctx.is_read_replica() {
        return Err(read_only_replica_status(ctx));
    }
    if ctx.metrics.dr.is_frozen() {
        return Err(region_frozen_status(ctx));
    }
    Ok(())
}

/// Builds a canonical `FAILED_PRECONDITION` (`REGION_FROZEN`) status when the active region has
/// been fenced for planned DR switchover or demotion.
#[must_use]
pub(crate) fn region_frozen_status(ctx: &ServerContext) -> Status {
    let mut metadata = HashMap::new();
    let msg = match ctx.dr_config.active_region_endpoint.as_deref() {
        Some(ep) => {
            metadata.insert("active_region_endpoint".to_owned(), ep.to_owned());
            format!("REGION_FROZEN: region is frozen for DR switchover; route writes to {ep}")
        }
        None => "REGION_FROZEN: region is frozen for DR switchover; writes are rejected".to_owned(),
    };
    status_with_metadata(Code::FailedPrecondition, msg, "REGION_FROZEN", metadata)
}

/// Builds a canonical `FAILED_PRECONDITION` (`READ_ONLY_REPLICA`) status carrying the
/// configured `active_region_endpoint` hint in both message and structured `ErrorInfo.metadata`.
#[must_use]
pub(super) fn read_only_replica_status(ctx: &ServerContext) -> Status {
    let hint = ctx.dr_config.active_region_endpoint.as_deref();
    build_read_only_status(hint)
}

fn build_read_only_status(active_region_endpoint: Option<&str>) -> Status {
    let mut metadata = HashMap::new();
    let msg = match active_region_endpoint {
        Some(ep) => {
            metadata.insert("active_region_endpoint".to_owned(), ep.to_owned());
            format!(
                "READ_ONLY_REPLICA: node is a read-only cross-region replica; route writes and linearizable reads to {ep}"
            )
        }
        None => {
            "READ_ONLY_REPLICA: node is a read-only cross-region replica; writes and linearizable reads are rejected"
                .to_owned()
        }
    };
    status_with_metadata(Code::FailedPrecondition, msg, "READ_ONLY_REPLICA", metadata)
}

fn map_replica_error(err: &DrError) -> Status {
    match err {
        DrError::ReplicaStale {
            lag_ms,
            max_staleness_ms,
        } => {
            let mut metadata = HashMap::new();
            metadata.insert("lag_ms".to_owned(), lag_ms.to_string());
            metadata.insert("max_staleness_ms".to_owned(), max_staleness_ms.to_string());
            status_with_metadata(
                Code::FailedPrecondition,
                err.to_string(),
                "REPLICA_STALE",
                metadata,
            )
        }
        DrError::ReadOnlyReplica { active_region_hint } => {
            build_read_only_status(active_region_hint.as_deref())
        }
        DrError::Doc(doc_err) => map_doc_error(doc_err),
        other => Status::internal(other.to_string()),
    }
}

fn status_with_metadata(
    code: Code,
    message: String,
    reason: &str,
    metadata: HashMap<String, String>,
) -> Status {
    let envelope = v1::ErrorDetail {
        info: Some(v1::ErrorInfo {
            reason: reason.to_owned(),
            domain: ERROR_DOMAIN.to_owned(),
            metadata,
        }),
        detail: None,
    };
    Status::with_details(code, message, encode_error_detail(&envelope))
}

fn check_replica_consistency(ctx: &ServerContext, consistency: i32) -> Result<(), Status> {
    if consistency == v1::ReadConsistency::Linearizable as i32 {
        return Err(read_only_replica_status(ctx));
    }
    Ok(())
}

/// Executes a local `Get` against the node's [`strata_node::dr::StandbyReadReplica`].
pub(super) async fn handle_replica_get(
    ctx: &ServerContext,
    keyspace: Option<&v1::KeyspaceRef>,
    encoded_key: Bytes,
    as_of_micros: Option<i64>,
    consistency: i32,
) -> Result<Response<v1::GetResponse>, Status> {
    ensure_hosted_keyspace(keyspace, &ctx.namespace, &ctx.keyspace)?;
    if as_of_micros.is_some() {
        return Err(read_only_replica_status(ctx));
    }
    check_replica_consistency(ctx, consistency)?;
    let Some(replica_lock) = ctx.read_replica.as_ref() else {
        return Err(Status::unavailable("read replica not initialized"));
    };
    let now_us = ctx.env.clock().wall().0;
    let replica = replica_lock.read().await;
    let doc = replica
        .get(&encoded_key, now_us, None)
        .map_err(|e| map_replica_error(&e))?;
    let read_position = replica.status(now_us).applied_position.0;
    let proto_doc = doc.map(stored_doc_to_proto).transpose()?;
    Ok(Response::new(v1::GetResponse {
        document: proto_doc,
        read_position,
    }))
}

/// Executes a local `GetMany` against the node's [`strata_node::dr::StandbyReadReplica`].
pub(super) async fn handle_replica_get_many(
    ctx: &ServerContext,
    req: v1::GetManyRequest,
) -> Result<Response<GetManyStream>, Status> {
    validate_get_many_request(&req).map_err(|e| map_proto_error(&e))?;
    ensure_hosted_keyspace(req.keyspace.as_ref(), &ctx.namespace, &ctx.keyspace)?;
    check_replica_consistency(ctx, req.consistency)?;
    let mut keys = Vec::with_capacity(req.keys.len());
    for key in &req.keys {
        keys.push(tuple_key_to_encoded_bytes(Some(key))?);
    }
    let domain_req = GetManyRequest {
        keys,
        filter_cel: req.filter_cel,
    };
    let Some(replica_lock) = ctx.read_replica.as_ref() else {
        return Err(Status::unavailable("read replica not initialized"));
    };
    let now_us = ctx.env.clock().wall().0;
    let replica = replica_lock.read().await;
    let result = replica
        .get_many_request(&domain_req, now_us, None)
        .map_err(|e| map_replica_error(&e))?;
    let epoch = replica.status(now_us).applied_epoch;
    drop(replica);
    build_get_many_response(result, epoch)
}

/// Executes a local `Scan` against the node's [`strata_node::dr::StandbyReadReplica`].
pub(super) async fn handle_replica_scan(
    ctx: &ServerContext,
    req: v1::ScanRequest,
) -> Result<Response<v1::ScanResponse>, Status> {
    validate_scan_request(&req).map_err(|e| map_proto_error(&e))?;
    ensure_hosted_keyspace(req.keyspace.as_ref(), &ctx.namespace, &ctx.keyspace)?;
    if req.index_hint.is_some() {
        return Err(read_only_replica_status(ctx));
    }
    check_replica_consistency(ctx, req.consistency)?;
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;
    let Some(replica_lock) = ctx.read_replica.as_ref() else {
        return Err(Status::unavailable("read replica not initialized"));
    };
    let now_us = ctx.env.clock().wall().0;
    let replica = replica_lock.read().await;
    let total_levels = replica
        .schema(&ctx.namespace, &ctx.keyspace)
        .map_or(0, |s| s.key_levels.len());
    let domain_req = ScanRequest {
        pattern,
        total_levels,
        limit: req.limit as usize,
        page_token: (!req.page_token.is_empty()).then_some(req.page_token),
        reverse: req.reverse,
        include_metrics: req.include_metrics,
        filter_cel: req.filter_cel,
    };
    let page = replica
        .scan(&domain_req, now_us, None)
        .map_err(|e| map_replica_error(&e))?;
    drop(replica);
    build_scan_response(page, req.include_metrics)
}
