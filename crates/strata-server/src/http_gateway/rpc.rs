//! Connect / HTTP-JSON RPC dispatcher invoking live `StrataDataService` and
//! `StrataAdminService` handlers in-process.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::v1::strata_data_server::StrataData;
use tonic::{Request, Status};

use crate::grpc::ServerContext;
use crate::grpc::admin_service::StrataAdminService;
use crate::grpc::data_service::StrataDataService;

use super::HttpResponse;
use super::codec::{
    doc_to_json, parse_consistency, parse_ks_ref, parse_patch_op, parse_pattern, parse_tuple_key,
    parse_version, status_to_http,
};

pub(super) fn handle_healthz(ctx: &Arc<ServerContext>) -> HttpResponse {
    HttpResponse::json(
        200,
        "OK",
        &json!({
            "node_id": ctx.node_id,
            "zone": ctx.zone,
            "ready": ctx.is_ready(),
            "version": env!("CARGO_PKG_VERSION"),
        }),
    )
}

pub(super) async fn dispatch_connect_json(
    ctx: &Arc<ServerContext>,
    path: &str,
    _auth_header: Option<&str>,
    body: &[u8],
) -> HttpResponse {
    let req_json: Value = if body.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice(body) {
            Ok(v) => v,
            Err(e) => {
                return HttpResponse::json(
                    400,
                    "Bad Request",
                    &json!({
                        "code": "INVALID_ARGUMENT",
                        "reason": "BAD_JSON",
                        "message": format!("invalid JSON request body: {e}")
                    }),
                );
            }
        }
    };

    let result = match path {
        "/strata.v1.StrataAdmin/Health" => Ok(json!({
            "node_id": ctx.node_id,
            "zone": ctx.zone,
            "ready": ctx.is_ready(),
            "version": env!("CARGO_PKG_VERSION"),
        })),
        "/strata.v1.StrataAdmin/GetRouting" => handle_get_routing(ctx, &req_json).await,
        "/strata.v1.StrataAdmin/ListKeyspaces" => handle_list_keyspaces(ctx, &req_json).await,
        "/strata.v1.StrataData/Get" => handle_get(ctx, &req_json).await,
        "/strata.v1.StrataData/GetMany" => handle_get_many(ctx, &req_json).await,
        "/strata.v1.StrataData/Put" => handle_put(ctx, &req_json).await,
        "/strata.v1.StrataData/Patch" => handle_patch(ctx, &req_json).await,
        "/strata.v1.StrataData/Delete" => handle_delete(ctx, &req_json).await,
        "/strata.v1.StrataData/Scan" => handle_scan(ctx, &req_json).await,
        "/strata.v1.StrataData/Explain" => handle_explain(ctx, &req_json).await,
        _ => Err(Status::unimplemented(format!("unknown RPC path {path}"))),
    };

    match result {
        Ok(val) => HttpResponse::json(200, "OK", &val),
        Err(status) => status_to_http(&status),
    }
}

async fn handle_get_routing(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let req = v1::GetRoutingRequest {
        keyspace: Some(parse_ks_ref(body)),
        known_version: body.get("known_version").and_then(Value::as_u64),
        min_version: body.get("min_version").and_then(Value::as_u64),
        version: body.get("version").and_then(Value::as_u64),
    };
    let resp = svc.get_routing(Request::new(req)).await?.into_inner();
    let partitions: Vec<Value> = resp
        .partitions
        .into_iter()
        .map(|p| {
            json!({
                "partition_id": p.partition_id,
                "epoch": p.epoch,
                "owner_node_id": p.owner_node_id,
                "owner_addr": p.owner_addr,
                "replica_addrs": p.replica_addrs,
                "sealed": p.sealed,
            })
        })
        .collect();
    Ok(json!({
        "routing_version": resp.routing_version,
        "unchanged": resp.unchanged,
        "partitions": partitions,
    }))
}

async fn handle_list_keyspaces(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataAdminService::new(Arc::downgrade(ctx));
    let ns = body
        .get("namespace")
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_owned();
    let resp = svc
        .list_keyspaces(Request::new(v1::ListKeyspacesRequest { namespace: ns }))
        .await?
        .into_inner();
    let list: Vec<Value> = resp
        .keyspaces
        .into_iter()
        .map(|ks| {
            json!({
                "namespace": ks.keyspace.as_ref().map_or("default", |r| r.namespace.as_str()),
                "keyspace": ks.keyspace.as_ref().map_or("", |r| r.keyspace.as_str()),
                "group_depth": ks.group_depth,
            })
        })
        .collect();
    Ok(json!({ "keyspaces": list }))
}

async fn handle_get(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::GetRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        consistency: parse_consistency(body.get("consistency")),
    };
    let resp = svc.get(Request::new(req)).await?.into_inner();
    Ok(json!({
        "document": resp.document.as_ref().map(doc_to_json),
        "read_position": resp.read_position,
    }))
}

async fn handle_get_many(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let keys_arr = body
        .get("keys")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("missing keys array"))?;
    let mut keys = Vec::with_capacity(keys_arr.len());
    for k in keys_arr {
        keys.push(parse_tuple_key(Some(k))?);
    }
    let req = v1::GetManyRequest {
        keyspace: Some(parse_ks_ref(body)),
        keys,
        filter_cel: body
            .get("filter_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        consistency: parse_consistency(body.get("consistency")),
    };
    let mut stream = svc.get_many(Request::new(req)).await?.into_inner();
    let mut items = Vec::new();
    while let Some(res) = stream.next().await {
        let item = res?;
        items.push(json!({
            "request_index": item.request_index,
            "document": item.document.as_ref().map(doc_to_json),
            "filter_error": item.filter_error,
        }));
    }
    Ok(json!({ "items": items }))
}

async fn handle_put(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let doc_bytes = match body.get("json") {
        Some(Value::String(s)) => Bytes::from(s.clone().into_bytes()),
        Some(other) => Bytes::from(
            serde_json::to_vec(other).map_err(|e| Status::invalid_argument(e.to_string()))?,
        ),
        None => return Err(Status::invalid_argument("missing json field")),
    };
    let req = v1::PutRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        json: doc_bytes,
        if_version: parse_version(body.get("if_version")),
        if_not_exists: body
            .get("if_not_exists")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        idempotency_key: body
            .get("idempotency_key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        ttl_seconds: body.get("ttl_seconds").and_then(Value::as_u64),
        return_previous: body
            .get("return_previous")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        durability: 0,
        never_expire: body
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc.put(Request::new(req)).await?.into_inner();
    Ok(json!({
        "version": resp.version.map(|v| json!({"epoch": v.epoch, "position": v.position})),
        "previous": resp.previous.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
    }))
}

async fn handle_patch(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let ops_arr = body
        .get("ops")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("missing ops array"))?;
    let mut ops = Vec::with_capacity(ops_arr.len());
    for raw in ops_arr {
        ops.push(parse_patch_op(raw)?);
    }
    let req = v1::PatchRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        ops,
        precondition_cel: body
            .get("precondition_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        if_version: parse_version(body.get("if_version")),
        idempotency_key: body
            .get("idempotency_key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        ttl_seconds: body.get("ttl_seconds").and_then(Value::as_u64),
        return_document: body
            .get("return_document")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        durability: 0,
        never_expire: body
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc.patch(Request::new(req)).await?.into_inner();
    Ok(json!({
        "version": resp.version.map(|v| json!({"epoch": v.epoch, "position": v.position})),
        "document": resp.document.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
    }))
}

async fn handle_delete(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::DeleteRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        if_version: parse_version(body.get("if_version")),
        idempotency_key: body
            .get("idempotency_key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        durability: 0,
    };
    let resp = svc.delete(Request::new(req)).await?.into_inner();
    Ok(json!({
        "deleted": resp.deleted,
        "version": resp.version.map(|v| json!({"epoch": v.epoch, "position": v.position})),
        "previous": resp.previous.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
    }))
}

async fn handle_scan(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::ScanRequest {
        keyspace: Some(parse_ks_ref(body)),
        pattern: Some(parse_pattern(body.get("pattern"))?),
        filter_cel: body
            .get("filter_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        limit: body
            .get("limit")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(100),
        page_token: Bytes::new(),
        consistency: parse_consistency(body.get("consistency")),
        include_metrics: body
            .get("include_metrics")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        index_hint: body
            .get("index_hint")
            .and_then(Value::as_str)
            .map(str::to_owned),
        reverse: body
            .get("reverse")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let full = svc.scan(Request::new(req)).await?;
    let filter_errors = full
        .metadata()
        .get("strata-filter-errors")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let resp = full.into_inner();
    let docs: Vec<Value> = resp.documents.iter().map(doc_to_json).collect();
    Ok(json!({
        "documents": docs,
        "filter_errors": filter_errors,
        "metrics": resp.metrics.map(|m| json!({
            "keys_examined": m.keys_examined,
            "docs_returned": m.docs_returned,
            "seeks": m.seeks,
        })),
    }))
}

async fn handle_explain(ctx: &Arc<ServerContext>, body: &Value) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::ExplainRequest {
        keyspace: Some(parse_ks_ref(body)),
        pattern: Some(parse_pattern(body.get("pattern"))?),
        filter_cel: body
            .get("filter_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        index_hint: None,
        reverse: body
            .get("reverse")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc.explain(Request::new(req)).await?.into_inner();
    Ok(json!({
        "mode": resp.mode,
        "routing_version": resp.routing_version,
        "pruned_partition_ids": resp.pruned_partition_ids,
        "reverse": resp.reverse,
    }))
}
