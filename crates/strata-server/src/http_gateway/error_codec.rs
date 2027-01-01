//! gRPC `tonic::Status` -> HTTP JSON error envelope conversion for the HTTP-JSON gateway.

use serde_json::{Map, Value, json};
use strata_proto::{decode_error_detail, v1};
use tonic::{Code, Status};

use super::HttpResponse;
use super::codec::{encode_hex, route_to_json, version_to_json};

pub(super) fn status_to_http(status: &Status) -> HttpResponse {
    let (http_code, http_reason) = match status.code() {
        Code::InvalidArgument => (400, "Bad Request"),
        Code::Unauthenticated => (401, "Unauthorized"),
        Code::PermissionDenied => (403, "Forbidden"),
        Code::NotFound => (404, "Not Found"),
        Code::AlreadyExists | Code::Aborted => (409, "Conflict"),
        Code::OutOfRange => (410, "Gone"),
        Code::FailedPrecondition => (412, "Precondition Failed"),
        Code::ResourceExhausted => (429, "Too Many Requests"),
        Code::Unimplemented => (501, "Not Implemented"),
        Code::Unavailable => (503, "Service Unavailable"),
        Code::DeadlineExceeded => (504, "Gateway Timeout"),
        _ => (500, "Internal Server Error"),
    };
    let detail = decode_error_detail(status.details()).ok();
    let info = detail.as_ref().and_then(|d| d.info.as_ref());
    let mut obj = Map::new();
    obj.insert("code".to_owned(), json!(format!("{:?}", status.code())));
    obj.insert(
        "reason".to_owned(),
        json!(info.map_or("", |i| i.reason.as_str())),
    );
    obj.insert("message".to_owned(), json!(status.message()));
    obj.insert("metadata".to_owned(), json!(info.map(|i| &i.metadata)));
    if let Some(d) = detail.as_ref().and_then(|env| env.detail.as_ref()) {
        attach_error_detail(&mut obj, d);
    }
    HttpResponse::json(http_code, http_reason, &Value::Object(obj))
}

fn attach_error_detail(obj: &mut Map<String, Value>, detail: &v1::error_detail::Detail) {
    match detail {
        v1::error_detail::Detail::Moved(m) => {
            let parts: Vec<Value> = m.partitions.iter().map(route_to_json).collect();
            obj.insert(
                "moved".to_owned(),
                json!({ "routing_version": m.routing_version, "partitions": parts }),
            );
        }
        v1::error_detail::Detail::NotOwner(n) => {
            obj.insert(
                "not_owner".to_owned(),
                json!({ "owner_node": n.owner_node, "replica_hints": n.replica_hints }),
            );
        }
        v1::error_detail::Detail::VersionConflict(vc) => {
            obj.insert(
                "version_conflict".to_owned(),
                json!({
                    "key": encode_hex(&vc.key),
                    "expected": vc.expected.map(version_to_json),
                    "actual": vc.actual.map(version_to_json),
                    "exists": vc.exists,
                    "op_index": vc.op_index,
                }),
            );
        }
        v1::error_detail::Detail::ConditionFailed(cf) => {
            obj.insert(
                "condition_failed".to_owned(),
                json!({ "op_index": cf.op_index, "expression": cf.expression }),
            );
        }
        v1::error_detail::Detail::PatchFailed(pf) => {
            obj.insert(
                "patch_failed".to_owned(),
                json!({ "op_index": pf.op_index, "path": pf.path, "reason": pf.reason }),
            );
        }
        v1::error_detail::Detail::Unavailable(u) => {
            obj.insert("retry_after_ms".to_owned(), json!(u.retry_after_ms));
            obj.insert(
                "unavailable".to_owned(),
                json!({ "reason": u.reason, "retry_after_ms": u.retry_after_ms }),
            );
        }
        v1::error_detail::Detail::RetryAfter(r) => {
            obj.insert("retry_after_ms".to_owned(), json!(r.delay_ms));
            obj.insert(
                "retry_after".to_owned(),
                json!({ "delay_ms": r.delay_ms, "signal": r.signal }),
            );
        }
        v1::error_detail::Detail::LimitExceeded(le) => {
            obj.insert(
                "limit_exceeded".to_owned(),
                json!({ "limit": le.limit, "max": le.max, "actual": le.actual }),
            );
        }
        v1::error_detail::Detail::PositionExpired(pe) => {
            obj.insert(
                "position_expired".to_owned(),
                json!({ "earliest_available": pe.earliest_available }),
            );
        }
        v1::error_detail::Detail::SplitInProgress(sp) => {
            obj.insert("retry_after_ms".to_owned(), json!(sp.retry_after_ms));
            obj.insert(
                "split_in_progress".to_owned(),
                json!({ "partition_id": sp.partition_id, "retry_after_ms": sp.retry_after_ms }),
            );
        }
    }
}
