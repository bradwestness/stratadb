//! JSON <-> `strata_proto::v1` and gRPC `Status` <-> HTTP error codecs for the HTTP-JSON gateway.

use bytes::Bytes;
use serde_json::{Value, json};
use strata_proto::{decode_error_detail, v1};
use tonic::{Code, Status};

use super::HttpResponse;

pub(super) fn parse_ks_ref(body: &Value) -> v1::KeyspaceRef {
    let obj = body.get("keyspace");
    let ns = obj
        .and_then(|v| v.get("namespace"))
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_owned();
    let ks = obj
        .and_then(|v| v.get("keyspace"))
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_owned();
    v1::KeyspaceRef {
        namespace: ns,
        keyspace: ks,
    }
}

pub(super) fn parse_tuple_key(val: Option<&Value>) -> Result<v1::TupleKey, Status> {
    let arr = val
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("key must be a JSON array of components"))?;
    let mut components = Vec::with_capacity(arr.len());
    for elem in arr {
        components.push(json_to_key_val(elem)?);
    }
    Ok(v1::TupleKey { components })
}

pub(super) fn parse_pattern(val: Option<&Value>) -> Result<v1::KeyPattern, Status> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Ok(v1::KeyPattern::default());
    };
    let mut components = Vec::with_capacity(arr.len());
    for elem in arr {
        let matcher = if elem.as_str() == Some("*") {
            v1::key_component_matcher::Matcher::Any(true)
        } else {
            v1::key_component_matcher::Matcher::Exact(json_to_key_val(elem)?)
        };
        components.push(v1::KeyComponentMatcher {
            matcher: Some(matcher),
        });
    }
    Ok(v1::KeyPattern { components })
}

fn json_to_key_val(v: &Value) -> Result<v1::KeyValue, Status> {
    let inner = match v {
        Value::String(s) => v1::key_value::Value::StringValue(s.clone()),
        Value::Bool(b) => v1::key_value::Value::BoolValue(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                v1::key_value::Value::Int64Value(i)
            } else if let Some(u) = n.as_u64() {
                v1::key_value::Value::Uint64Value(u)
            } else if let Some(f) = n.as_f64() {
                v1::key_value::Value::Float64Value(f)
            } else {
                return Err(Status::invalid_argument(
                    "unsupported numeric key component",
                ));
            }
        }
        _ => return Err(Status::invalid_argument("unsupported key component type")),
    };
    Ok(v1::KeyValue { value: Some(inner) })
}

pub(super) fn parse_version(val: Option<&Value>) -> Option<v1::DocumentVersion> {
    let obj = val?.as_object()?;
    Some(v1::DocumentVersion {
        epoch: obj.get("epoch")?.as_u64()?,
        position: obj.get("position")?.as_u64()?,
    })
}

pub(super) fn parse_consistency(val: Option<&Value>) -> i32 {
    match val.and_then(Value::as_str) {
        Some("linearizable" | "LINEARIZABLE") => v1::ReadConsistency::Linearizable as i32,
        Some("eventual" | "EVENTUAL") => v1::ReadConsistency::Eventual as i32,
        _ => v1::ReadConsistency::Unspecified as i32,
    }
}

pub(super) fn parse_patch_op(raw: &Value) -> Result<v1::PatchOp, Status> {
    let kind = raw
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| Status::invalid_argument("patch op missing 'op' field"))?;
    let path = raw
        .get("path")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let val_bytes = || -> Result<Bytes, Status> {
        let v = raw
            .get("value")
            .ok_or_else(|| Status::invalid_argument("patch op missing 'value'"))?;
        serde_json::to_vec(v)
            .map(Bytes::from)
            .map_err(|e| Status::invalid_argument(e.to_string()))
    };
    let op = match kind {
        "set" => v1::patch_op::Op::Set(v1::PatchSetOp {
            path,
            json_value: val_bytes()?,
        }),
        "add" => v1::patch_op::Op::Add(v1::PatchAddOp {
            path,
            json_value: val_bytes()?,
        }),
        "remove" => v1::patch_op::Op::Remove(v1::PatchRemoveOp { path }),
        "replace" => v1::patch_op::Op::Replace(v1::PatchReplaceOp {
            path,
            json_value: val_bytes()?,
        }),
        "increment" => {
            let delta = raw
                .get("delta")
                .and_then(Value::as_i64)
                .map(v1::patch_increment_op::Delta::IntDelta)
                .or_else(|| {
                    raw.get("delta")
                        .and_then(Value::as_f64)
                        .map(v1::patch_increment_op::Delta::FloatDelta)
                })
                .ok_or_else(|| Status::invalid_argument("increment op missing numeric 'delta'"))?;
            v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                path,
                delta: Some(delta),
            })
        }
        "move" => v1::patch_op::Op::Move(v1::PatchMoveOp {
            from_path: raw
                .get("from_path")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
            to_path: path,
        }),
        other => {
            return Err(Status::invalid_argument(format!(
                "unknown patch op {other:?}"
            )));
        }
    };
    Ok(v1::PatchOp { op: Some(op) })
}

pub(super) fn doc_to_json(doc: &v1::Document) -> Value {
    let key: Vec<Value> = doc.key.as_ref().map_or_default(|tk| {
        tk.components
            .iter()
            .map(|c| match &c.value {
                Some(v1::key_value::Value::StringValue(s)) => json!(s),
                Some(v1::key_value::Value::Int64Value(i)) => json!(i),
                Some(v1::key_value::Value::Uint64Value(u)) => json!(u),
                Some(v1::key_value::Value::Float64Value(f)) => json!(f),
                Some(v1::key_value::Value::BoolValue(b)) => json!(b),
                _ => Value::Null,
            })
            .collect()
    });
    let body: Value = serde_json::from_slice(&doc.json).unwrap_or(Value::Null);
    json!({
        "key": key,
        "json": body,
        "version": doc.version.map(|v| json!({"epoch": v.epoch, "position": v.position})),
        "updated_at_micros": doc.updated_at_micros,
        "expires_at_micros": doc.expires_at_micros,
    })
}

pub(super) fn status_to_http(status: &Status) -> HttpResponse {
    let (http_code, http_reason) = match status.code() {
        Code::InvalidArgument => (400, "Bad Request"),
        Code::Unauthenticated => (401, "Unauthorized"),
        Code::PermissionDenied => (403, "Forbidden"),
        Code::NotFound => (404, "Not Found"),
        Code::AlreadyExists | Code::Aborted => (409, "Conflict"),
        Code::FailedPrecondition => (412, "Precondition Failed"),
        Code::ResourceExhausted => (429, "Too Many Requests"),
        Code::Unavailable => (503, "Service Unavailable"),
        Code::Unimplemented => (501, "Not Implemented"),
        _ => (500, "Internal Server Error"),
    };
    let detail = decode_error_detail(status.details()).ok();
    let info = detail.as_ref().and_then(|d| d.info.as_ref());
    HttpResponse::json(
        http_code,
        http_reason,
        &json!({
            "code": format!("{:?}", status.code()),
            "reason": info.map_or("", |i| i.reason.as_str()),
            "message": status.message(),
            "metadata": info.map(|i| &i.metadata),
        }),
    )
}
