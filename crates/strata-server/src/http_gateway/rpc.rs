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

use super::codec::{
    decode_hex, doc_to_json, encode_hex, parse_batch_op, parse_consistency, parse_durability,
    parse_json_bytes, parse_ks_ref, parse_patch_op, parse_pattern, parse_tuple_key, parse_version,
    request_with_auth, status_to_http, version_to_json,
};
use super::rpc_admin::dispatch_admin_or_feed;
use super::rpc_query_ext::{handle_aggregate, handle_history};
use super::rpc_range::{handle_delete_range, handle_explain};
use super::rpc_snapshot::handle_snapshot;
use super::{HttpAuth, HttpResponse, MAX_HTTP_RESPONSE_BYTES};

pub(super) fn handle_healthz(ctx: &Arc<ServerContext>) -> HttpResponse {
    let draining = ctx.is_draining();
    HttpResponse::json(
        200,
        "OK",
        &json!({
            "node_id": ctx.node_id,
            "zone": ctx.zone,
            "ready": ctx.is_ready() && !draining,
            "draining": draining,
            "version": env!("CARGO_PKG_VERSION"),
        }),
    )
}

pub(super) async fn dispatch_connect_json(
    ctx: &Arc<ServerContext>,
    path: &str,
    auth: HttpAuth<'_>,
    body: &[u8],
) -> HttpResponse {
    let req_json: Value = if body.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice(body) {
            Ok(v @ Value::Object(_)) => v,
            Ok(_) => {
                return HttpResponse::json(
                    400,
                    "Bad Request",
                    &json!({
                        "code": "InvalidArgument",
                        "reason": "BAD_JSON",
                        "message": "request body must be a JSON object"
                    }),
                );
            }
            Err(e) => {
                return HttpResponse::json(
                    400,
                    "Bad Request",
                    &json!({
                        "code": "InvalidArgument",
                        "reason": "BAD_JSON",
                        "message": format!("invalid JSON request body: {e}")
                    }),
                );
            }
        }
    };

    if path == "/strata.v1.StrataData/Scan" || path == "/strata.v1.StrataData/GetMany" {
        let res = if path == "/strata.v1.StrataData/Scan" {
            handle_scan(ctx, auth, &req_json).await
        } else {
            handle_get_many(ctx, auth, &req_json).await
        };
        return match res {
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

    let result = dispatch_non_scan_rpc(ctx, path, auth, &req_json).await;

    match result {
        Ok(val) => HttpResponse::json(200, "OK", &val),
        Err(status) => status_to_http(&status),
    }
}

async fn dispatch_non_scan_rpc(
    ctx: &Arc<ServerContext>,
    path: &str,
    auth: HttpAuth<'_>,
    req_json: &Value,
) -> Result<Value, Status> {
    match path {
        "/strata.v1.StrataData/Get" => handle_get(ctx, auth, req_json).await,
        "/strata.v1.StrataData/Put" => handle_put(ctx, auth, req_json).await,
        "/strata.v1.StrataData/Patch" => handle_patch(ctx, auth, req_json).await,
        "/strata.v1.StrataData/Delete" => handle_delete(ctx, auth, req_json).await,
        "/strata.v1.StrataData/DeleteRange" => handle_delete_range(ctx, auth, req_json).await,
        "/strata.v1.StrataData/Batch" => handle_batch(ctx, auth, req_json).await,
        "/strata.v1.StrataData/Explain" => handle_explain(ctx, auth, req_json).await,
        "/strata.v1.StrataData/Snapshot" => handle_snapshot(ctx, auth, req_json).await,
        "/strata.v1.StrataData/History" => handle_history(ctx, auth, req_json).await,
        "/strata.v1.StrataData/Aggregate" => handle_aggregate(ctx, auth, req_json).await,
        _ => dispatch_admin_or_feed(ctx, path, auth, req_json).await,
    }
}

async fn handle_get(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::GetRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        consistency: parse_consistency(body.get("consistency"))?,
        as_of_micros: body.get("as_of_micros").and_then(Value::as_i64),
    };
    let resp = svc.get(request_with_auth(req, auth)?).await?.into_inner();
    Ok(json!({
        "document": resp.document.as_ref().map(doc_to_json),
        "read_position": resp.read_position,
    }))
}

async fn handle_get_many(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<(Value, u64), Status> {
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
        consistency: parse_consistency(body.get("consistency"))?,
    };
    let full = svc.get_many(request_with_auth(req, auth)?).await?;
    let filter_errors = full
        .metadata()
        .get("strata-filter-errors")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let mut stream = full.into_inner();
    let mut items = Vec::new();
    let mut counted_errors = 0_u64;
    let mut approx_bytes = 0_usize;
    while let Some(res) = stream.next().await {
        let item = res?;
        if item.filter_error {
            counted_errors = counted_errors.saturating_add(1);
        }
        let est = item
            .document
            .as_ref()
            .map_or(0, |d| d.json.len().saturating_add(d.encoded_key.len() * 2))
            .saturating_add(128);
        approx_bytes = approx_bytes.saturating_add(est);
        if approx_bytes > MAX_HTTP_RESPONSE_BYTES {
            return Err(Status::resource_exhausted(format!(
                "GetMany HTTP response exceeds {MAX_HTTP_RESPONSE_BYTES} byte limit"
            )));
        }
        items.push(json!({
            "request_index": item.request_index,
            "document": item.document.as_ref().map(doc_to_json),
            "read_position": item.read_position.map(version_to_json),
            "filter_error": item.filter_error,
        }));
    }
    let total_errors = filter_errors.max(counted_errors);
    Ok((
        json!({ "items": items, "filter_errors": total_errors }),
        total_errors,
    ))
}

async fn handle_put(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::PutRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        json: parse_json_bytes(body.get("json"))?,
        if_version: parse_version(body.get("if_version"))?,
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
        durability: parse_durability(body.get("durability"))?,
        never_expire: body
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc.put(request_with_auth(req, auth)?).await?.into_inner();
    Ok(json!({
        "version": resp.version.map(version_to_json),
        "previous": resp.previous.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
        "achieved_durability": resp.achieved_durability,
    }))
}

async fn handle_patch(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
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
        if_version: parse_version(body.get("if_version"))?,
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
        durability: parse_durability(body.get("durability"))?,
        never_expire: body
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc.patch(request_with_auth(req, auth)?).await?.into_inner();
    Ok(json!({
        "version": resp.version.map(version_to_json),
        "document": resp.document.as_ref().map(doc_to_json),
        "deduplicated": resp.deduplicated,
        "achieved_durability": resp.achieved_durability,
    }))
}

async fn handle_delete(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let req = v1::DeleteRequest {
        keyspace: Some(parse_ks_ref(body)),
        key: Some(parse_tuple_key(body.get("key"))?),
        if_version: parse_version(body.get("if_version"))?,
        idempotency_key: body
            .get("idempotency_key")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        durability: parse_durability(body.get("durability"))?,
    };
    let resp = svc
        .delete(request_with_auth(req, auth)?)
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
    auth: HttpAuth<'_>,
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
        durability: parse_durability(body.get("durability"))?,
    };
    let resp = svc.batch(request_with_auth(req, auth)?).await?.into_inner();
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
    auth: HttpAuth<'_>,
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
        consistency: parse_consistency(body.get("consistency"))?,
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
    let full = svc.scan(request_with_auth(req, auth)?).await?;
    let filter_errors = full
        .metadata()
        .get("strata-filter-errors")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let resp = full.into_inner();
    let mut docs: Vec<Value> = Vec::with_capacity(resp.documents.len());
    let mut approx_bytes = 0_usize;
    let mut truncated_cursor: Option<&[u8]> = None;
    let mut last_encoded_key: Option<&[u8]> = None;
    for d in &resp.documents {
        let est = d
            .json
            .len()
            .saturating_add(d.encoded_key.len() * 2)
            .saturating_add(128);
        if !docs.is_empty() && approx_bytes.saturating_add(est) > MAX_HTTP_RESPONSE_BYTES {
            truncated_cursor = last_encoded_key;
            break;
        }
        approx_bytes = approx_bytes.saturating_add(est);
        last_encoded_key = Some(d.encoded_key.as_ref());
        docs.push(doc_to_json(d));
    }
    let next_page_token = if let Some(cursor) = truncated_cursor {
        Some(encode_hex(cursor))
    } else {
        (!resp.next_page_token.is_empty()).then(|| encode_hex(&resp.next_page_token))
    };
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
