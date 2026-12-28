//! Connect / HTTP-JSON RPC dispatcher invoking live `StrataDataService`, `StrataAdminService`,
//! and `StrataFeedService` handlers in-process with full `Authorization` header forwarding.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_data_server::StrataData;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::data_service::StrataDataService;

use super::HttpResponse;
use super::codec::{
    decode_hex, doc_to_json, encode_hex, parse_batch_op, parse_consistency, parse_durability,
    parse_json_bytes, parse_ks_ref, parse_patch_op, parse_pattern, parse_tuple_key, parse_version,
    request_with_auth, status_to_http, version_to_json,
};
use super::rpc_admin::dispatch_admin_or_feed;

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
    auth_header: Option<&str>,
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

    if path == "/strata.v1.StrataData/Scan" {
        return match handle_scan(ctx, auth_header, &req_json).await {
            Ok((val, filter_errors)) => {
                let headers = if filter_errors > 0 {
                    vec![("Strata-Filter-Errors".to_owned(), filter_errors.to_string())]
                } else {
                    Vec::new()
                };
                HttpResponse::json_with_headers(200, "OK", &val, headers)
            }
            Err(status) => status_to_http(&status),
        };
    }

    let result = match path {
        "/strata.v1.StrataData/Get" => handle_get(ctx, auth_header, &req_json).await,
        "/strata.v1.StrataData/GetMany" => handle_get_many(ctx, auth_header, &req_json).await,
        "/strata.v1.StrataData/Put" => handle_put(ctx, auth_header, &req_json).await,
        "/strata.v1.StrataData/Patch" => handle_patch(ctx, auth_header, &req_json).await,
        "/strata.v1.StrataData/Delete" => handle_delete(ctx, auth_header, &req_json).await,
        "/strata.v1.StrataData/Batch" => handle_batch(ctx, auth_header, &req_json).await,
        "/strata.v1.StrataData/Explain" => handle_explain(ctx, auth_header, &req_json).await,
        "/strata.v1.StrataData/Snapshot" => handle_snapshot(ctx, auth_header, &req_json).await,
        _ => dispatch_admin_or_feed(ctx, path, auth_header, &req_json).await,
    };

    match result {
        Ok(val) => HttpResponse::json(200, "OK", &val),
        Err(status) => status_to_http(&status),
    }
}

async fn handle_get(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::GetRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        consistency: parse_consistency(body.get("consistency")),
    };
    let resp = svc
        .get(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
    Ok(json!({
        "document": resp.document.as_ref().map(doc_to_json),
        "read_position": resp.read_position,
    }))
}

async fn handle_get_many(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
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
    let mut stream = svc
        .get_many(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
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

async fn handle_put(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::PutRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        json: parse_json_bytes(body.get("json"))?,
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
        durability: parse_durability(body.get("durability")),
        never_expire: body
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc
        .put(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
    Ok(json!({
        "version": resp.version.map(version_to_json),
        "previous": resp.previous.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
        "achieved_durability": resp.achieved_durability,
    }))
}

async fn handle_patch(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let ops_arr = body
        .get("ops")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("missing ops array"))?;
    let ops = ops_arr
        .iter()
        .map(parse_patch_op)
        .collect::<Result<Vec<_>, _>>()?;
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
        durability: parse_durability(body.get("durability")),
        never_expire: body
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc
        .patch(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
    Ok(json!({
        "version": resp.version.map(version_to_json),
        "document": resp.document.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
        "achieved_durability": resp.achieved_durability,
    }))
}

async fn handle_delete(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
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
        durability: parse_durability(body.get("durability")),
    };
    let resp = svc
        .delete(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
    Ok(json!({
        "deleted": resp.deleted,
        "version": resp.version.map(version_to_json),
        "previous": resp.previous.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
        "achieved_durability": resp.achieved_durability,
    }))
}

async fn handle_batch(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let ks = parse_ks_ref(body);
    let ops_arr = body
        .get("ops")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("missing ops array"))?;
    let ops = ops_arr
        .iter()
        .map(|raw| parse_batch_op(raw, &ks))
        .collect::<Result<Vec<_>, _>>()?;
    let req = v1::BatchRequest {
        keyspace: Some(ks),
        ops,
        idempotency_key: body
            .get("idempotency_key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        durability: parse_durability(body.get("durability")),
    };
    let resp = svc
        .batch(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
    let results: Vec<Value> = resp
        .results
        .into_iter()
        .map(|r| match r.result {
            Some(v1::batch_op_result::Result::Put(p)) => json!({
                "op": "put",
                "version": p.version.map(version_to_json),
                "previous": p.previous.as_ref().map(doc_to_json),
            }),
            Some(v1::batch_op_result::Result::Patch(p)) => json!({
                "op": "patch",
                "version": p.version.map(version_to_json),
                "document": p.document.as_ref().map(doc_to_json),
            }),
            Some(v1::batch_op_result::Result::Delete(d)) => json!({
                "op": "delete",
                "deleted": d.deleted,
                "version": d.version.map(version_to_json),
                "previous": d.previous.as_ref().map(doc_to_json),
            }),
            None => Value::Null,
        })
        .collect();
    Ok(json!({
        "version": resp.version.map(version_to_json),
        "results": results,
        "deduplicated": resp.deduplicated,
        "achieved_durability": resp.achieved_durability,
    }))
}

async fn handle_scan(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<(Value, u64), Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let page_token = match body.get("page_token").and_then(Value::as_str) {
        Some(hex) if !hex.is_empty() => Bytes::from(decode_hex(hex)?),
        _ => Bytes::new(),
    };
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
        page_token,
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
    let full = svc.scan(request_with_auth(req, auth_header)?).await?;
    let filter_errors = full
        .metadata()
        .get("strata-filter-errors")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let resp = full.into_inner();
    let docs: Vec<Value> = resp.documents.iter().map(doc_to_json).collect();
    let next_page_token =
        (!resp.next_page_token.is_empty()).then(|| encode_hex(&resp.next_page_token));
    Ok((
        json!({
            "documents": docs,
            "next_page_token": next_page_token,
            "filter_errors": filter_errors,
            "metrics": resp.metrics.map(|m| json!({
                "keys_examined": m.keys_examined,
                "docs_returned": m.docs_returned,
                "seeks": m.seeks,
                "sst_blocks_read": m.sst_blocks_read,
                "cache_hits": m.cache_hits,
                "execution_micros": m.execution_micros,
                "used_index": m.used_index,
                "index_name": m.index_name,
            })),
        }),
        filter_errors,
    ))
}

async fn handle_explain(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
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
    let resp = svc
        .explain(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
    Ok(json!({
        "mode": resp.mode,
        "routing_version": resp.routing_version,
        "pruned_partition_ids": resp.pruned_partition_ids,
        "reverse": resp.reverse,
    }))
}

async fn handle_snapshot(
    ctx: &Arc<ServerContext>,
    auth_header: Option<&str>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let partition_id = body
        .get("partition_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&ctx.partition_id)
        .to_owned();
    let resume_after = match body.get("resume_after").and_then(Value::as_str) {
        Some(hex) if !hex.is_empty() => Bytes::from(decode_hex(hex)?),
        _ => Bytes::new(),
    };
    let batch_size = body
        .get("batch_size")
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .unwrap_or(100);
    let max_batches = body
        .get("max_batches")
        .and_then(Value::as_u64)
        .unwrap_or(64)
        .clamp(1, 1024);
    let req = v1::SnapshotRequest {
        keyspace: Some(parse_ks_ref(body)),
        partition_id,
        resume_after,
        batch_size,
    };
    let mut stream = svc
        .snapshot(request_with_auth(req, auth_header)?)
        .await?
        .into_inner();
    let mut documents = Vec::new();
    let mut snapshot_position = None;
    let mut next_resume = String::new();
    let mut done = true;
    for _ in 0..max_batches {
        let Some(res) = stream.next().await else {
            break;
        };
        let batch = res?;
        snapshot_position = batch.snapshot_position.map(version_to_json);
        for d in &batch.documents {
            documents.push(doc_to_json(d));
        }
        next_resume = encode_hex(&batch.resume_after);
        done = batch.done;
        if done {
            break;
        }
    }
    Ok(json!({
        "documents": documents,
        "snapshot_position": snapshot_position,
        "resume_after": (!next_resume.is_empty()).then_some(next_resume),
        "done": done,
    }))
}
