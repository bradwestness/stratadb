//! HTTP-JSON gateway handlers for `StrataData::DeleteRange` and `StrataData::Explain`.

use std::sync::Arc;

use serde_json::{Value, json};
use strata_proto::v1;
use strata_proto::v1::strata_data_server::StrataData;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::convert::encoded_bytes_to_tuple_key;
use crate::grpc::data_service::StrataDataService;

use super::HttpAuth;
use super::codec::{
    decode_hex, encode_hex, parse_durability, parse_ks_ref, parse_pattern, parse_tuple_key,
    request_with_auth, version_to_json,
};

fn parse_range_bound(val: &Value) -> Result<v1::TupleKey, Status> {
    if let Some(hex) = val.as_str() {
        let raw = decode_hex(hex)?;
        return encoded_bytes_to_tuple_key(&raw).map_err(|e| {
            Status::invalid_argument(format!("invalid encoded range key: {}", e.message()))
        });
    }
    parse_tuple_key(Some(val))
}

fn parse_max_deletes(val: Option<&Value>) -> Result<u32, Status> {
    match val {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(n)) => n
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| {
                Status::invalid_argument("max_deletes must be an unsigned 32-bit integer")
            }),
        Some(_) => Err(Status::invalid_argument(
            "max_deletes must be an unsigned 32-bit integer",
        )),
    }
}

pub(super) async fn handle_delete_range(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
    body: &Value,
) -> Result<Value, Status> {
    let svc = StrataDataService::new(Arc::downgrade(ctx));
    let start_key = body
        .get("start_key")
        .filter(|v| !v.is_null())
        .map(parse_range_bound)
        .transpose()?;
    let end_key = body
        .get("end_key")
        .filter(|v| !v.is_null())
        .map(parse_range_bound)
        .transpose()?;
    let req = v1::DeleteRangeRequest {
        keyspace: Some(parse_ks_ref(body)),
        start_key,
        end_key,
        max_deletes: parse_max_deletes(body.get("max_deletes"))?,
        durability: parse_durability(body.get("durability"))?,
    };
    let resp = svc
        .delete_range(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    let next_start_key =
        (!resp.next_start_key.is_empty()).then(|| encode_hex(&resp.next_start_key));
    let committed_versions: Vec<Value> = resp
        .committed_versions
        .into_iter()
        .map(version_to_json)
        .collect();
    Ok(json!({
        "deleted_count": resp.deleted_count,
        "has_more": resp.has_more,
        "next_start_key": next_start_key,
        "committed_versions": committed_versions,
        "achieved_durability": resp.achieved_durability,
    }))
}

pub(super) async fn handle_explain(
    ctx: &Arc<ServerContext>,
    auth: HttpAuth<'_>,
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
        index_hint: body
            .get("index_hint")
            .and_then(Value::as_str)
            .map(str::to_owned),
        reverse: body
            .get("reverse")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let resp = svc
        .explain(request_with_auth(req, auth)?)
        .await?
        .into_inner();
    Ok(json!({
        "mode": resp.mode,
        "start_key": encode_hex(&resp.start_key),
        "end_key": encode_hex(&resp.end_key),
        "skip_levels": resp.skip_levels,
        "routing_version": resp.routing_version,
        "pruned_partition_ids": resp.pruned_partition_ids,
        "skip_scan_fallback_threshold": resp.skip_scan_fallback_threshold,
        "reverse": resp.reverse,
    }))
}
