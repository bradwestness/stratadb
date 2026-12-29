//! Operator and schema-management Connect/HTTP-JSON RPC handlers (`CreateKeyspace`,
//! `ApplySchema`, `SplitPartition`, `DrainNode`, `Scrub`, `RestoreToPoint`, `RestoreCluster`,
//! `UnsafeRecover`) with strict enum and numeric validation.

mod schema_parse;

use std::sync::Arc;

use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::admin_service::StrataAdminService;

use self::schema_parse::{
    opt_bool_field, opt_str_field, opt_u64_field, parse_expected_schema_versions,
    parse_keyspace_spec, parse_keyspace_specs_list, parse_string_list, str_field,
};
use super::HttpAuth;
use super::codec::{encode_hex, parse_ks_ref, request_with_auth};

pub(super) async fn dispatch_admin_ops(
    ctx: &Arc<ServerContext>,
    path: &str,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Option<Result<Value, Status>> {
    let res = match path {
        "/strata.v1.StrataAdmin/CreateKeyspace" => handle_create_keyspace(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/ApplySchema" => handle_apply_schema(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/SplitPartition" => handle_split_partition(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/DrainNode" => handle_drain_node(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/Scrub" => handle_scrub(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/RestoreToPoint" => handle_restore_to_point(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/RestoreCluster" => handle_restore_cluster(ctx, auth, body).await,
        "/strata.v1.StrataAdmin/UnsafeRecover" => handle_unsafe_recover(ctx, auth, body).await,
        _ => return None,
    };
    Some(res)
}

async fn handle_create_keyspace(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let spec_val = body.get("spec").unwrap_or(body);
    let spec = parse_keyspace_spec(spec_val)?;
    let req = v1::CreateKeyspaceRequest {
        spec: Some(spec),
        if_not_exists: opt_bool_field(body, "if_not_exists")?.unwrap_or(false),
    };
    let resp = svc
        .create_keyspace(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "created": resp.created,
        "routing_version": resp.routing_version,
    }))
}

async fn handle_apply_schema(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let namespace = opt_str_field(body, "namespace")?
        .filter(|s| !s.is_empty())
        .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE)
        .to_owned();
    let req = v1::ApplySchemaRequest {
        namespace,
        keyspaces: parse_keyspace_specs_list(body.get("keyspaces"))?,
        drop_keyspaces: parse_string_list(body.get("drop_keyspaces"), "drop_keyspaces")?,
        expected_schema_versions: parse_expected_schema_versions(
            body.get("expected_schema_versions"),
        )?,
        drop_grace_seconds: opt_u64_field(body, "drop_grace_seconds")?,
        dry_run: opt_bool_field(body, "dry_run")?.unwrap_or(false),
    };
    let resp = svc
        .apply_schema(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let changes: Vec<Value> = resp
        .changes
        .into_iter()
        .map(|c| json!({ "target": c.target, "action": c.action, "detail": c.detail }))
        .collect();
    Ok(json!({ "applied": resp.applied, "changes": changes }))
}

async fn handle_split_partition(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let split_key = opt_str_field(body, "split_key_hex")?
        .filter(|s| !s.is_empty())
        .map(strata_node::catalog::decode_hex)
        .transpose()
        .map_err(|e| Status::invalid_argument(format!("invalid split_key_hex: {e}")))?;
    let req = v1::SplitPartitionRequest {
        keyspace: Some(parse_ks_ref(body)),
        partition_id: str_field(body, "partition_id")?,
        split_key,
        left_child_id: str_field(body, "left_child_id")?,
        right_child_id: str_field(body, "right_child_id")?,
    };
    let resp = svc
        .split_partition(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "parent_partition_id": resp.parent_partition_id,
        "left_child_id": resp.left_child_id,
        "right_child_id": resp.right_child_id,
        "split_key_hex": encode_hex(&resp.split_key),
        "seal_position": resp.seal_position,
        "routing_version": resp.routing_version,
    }))
}

async fn handle_drain_node(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::DrainNodeRequest {
        node_id: str_field(body, "node_id")?,
        drain: opt_bool_field(body, "drain")?.unwrap_or(true),
        reason: str_field(body, "reason")?,
    };
    let resp = svc
        .drain_node(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "node_id": resp.node_id,
        "draining": resp.draining,
        "audit_record_path": resp.audit_record_path,
    }))
}

async fn handle_scrub(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::ScrubRequest {
        partition_id: str_field(body, "partition_id")?,
        generation: opt_u64_field(body, "generation")?,
    };
    let resp = svc.scrub(request_with_auth(req, auth)?).await?.into_inner();
    Ok(json!({
        "partition_id": resp.partition_id,
        "ssts_checked": resp.ssts_checked,
        "bytes_checked": resp.bytes_checked,
        "issues": resp.issues,
        "audit_record_path": resp.audit_record_path,
    }))
}

async fn handle_restore_to_point(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::RestoreToPointRequest {
        source_partition_id: str_field(body, "source_partition_id")?,
        target_partition_id: str_field(body, "target_partition_id")?,
        target_timestamp_us: opt_u64_field(body, "target_timestamp_us")?.unwrap_or(0),
        reason: str_field(body, "reason")?,
    };
    let resp = svc
        .restore_to_point(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "restored_documents": resp.restored_documents,
        "skipped_after_target": resp.skipped_after_target,
        "audit_record_path": resp.audit_record_path,
    }))
}

async fn handle_restore_cluster(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::RestoreClusterRequest {
        generation: opt_u64_field(body, "generation")?,
        dry_run: opt_bool_field(body, "dry_run")?.unwrap_or(false),
        reason: str_field(body, "reason")?,
    };
    let resp = svc
        .restore_cluster(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "restored_heads": resp.restored_heads,
        "restored_schemas": resp.restored_schemas,
        "copied_objects": resp.copied_objects,
        "audit_record_path": resp.audit_record_path,
    }))
}

async fn handle_unsafe_recover(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::UnsafeRecoverRequest {
        partition_id: str_field(body, "partition_id")?,
        new_owner: str_field(body, "new_owner")?,
        reason: str_field(body, "reason")?,
    };
    let resp = svc
        .unsafe_recover(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "partition_id": resp.partition_id,
        "previous_epoch": resp.previous_epoch,
        "new_epoch": resp.new_epoch,
        "new_owner": resp.new_owner,
        "audit_record_path": resp.audit_record_path,
    }))
}
