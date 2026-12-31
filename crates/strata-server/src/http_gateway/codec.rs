//! JSON <-> `strata_proto::v1` and gRPC `Status` <-> HTTP error codecs for the HTTP-JSON gateway.

use bytes::Bytes;
use serde_json::{Map, Value, json};
use strata_proto::{decode_error_detail, v1};
use tonic::metadata::MetadataValue;
use tonic::{Code, Request, Status};
use uuid::Uuid;

use crate::grpc::auth::VerifiedPeerCert;

use super::{HttpAuth, HttpResponse};

pub(super) fn request_with_auth<T>(inner: T, auth: HttpAuth<'_>) -> Result<Request<T>, Status> {
    let mut req = Request::new(inner);
    if let Some(raw) = auth.auth_header.map(str::trim).filter(|s| !s.is_empty()) {
        let val = MetadataValue::try_from(raw)
            .map_err(|_| Status::unauthenticated("authorization header contains invalid ASCII"))?;
        req.metadata_mut().insert("authorization", val);
    }
    if let Some(subject) = auth.peer_cert {
        req.extensions_mut()
            .insert(VerifiedPeerCert(subject.to_owned()));
    }
    Ok(req)
}

pub(super) fn parse_ks_ref(body: &Value) -> v1::KeyspaceRef {
    let obj = body.get("keyspace");
    let ns = obj
        .and_then(|v| v.get("namespace"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE)
        .to_owned();
    let ks = obj
        .and_then(|v| v.get("keyspace"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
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
        Value::Number(n) => number_to_key_val(n)?,
        Value::Object(obj) => object_to_key_val(obj)?,
        _ => return Err(Status::invalid_argument("unsupported key component type")),
    };
    Ok(v1::KeyValue { value: Some(inner) })
}

fn number_to_key_val(n: &serde_json::Number) -> Result<v1::key_value::Value, Status> {
    if let Some(i) = n.as_i64() {
        Ok(v1::key_value::Value::Int64Value(i))
    } else if let Some(u) = n.as_u64() {
        Ok(v1::key_value::Value::Uint64Value(u))
    } else if let Some(f) = n.as_f64() {
        Ok(v1::key_value::Value::Float64Value(f))
    } else {
        Err(Status::invalid_argument(
            "unsupported numeric key component",
        ))
    }
}

fn object_to_key_val(obj: &Map<String, Value>) -> Result<v1::key_value::Value, Status> {
    if let Some(hex) = obj.get("$bytes").and_then(Value::as_str) {
        return Ok(v1::key_value::Value::BytesValue(Bytes::from(decode_hex(
            hex,
        )?)));
    }
    if let Some(u) = obj.get("$uuid").and_then(Value::as_str) {
        let parsed = Uuid::parse_str(u)
            .map_err(|e| Status::invalid_argument(format!("invalid $uuid: {e}")))?;
        return Ok(v1::key_value::Value::UuidValue(Bytes::copy_from_slice(
            parsed.as_bytes(),
        )));
    }
    if let Some(ts) = obj.get("$ts").and_then(Value::as_i64) {
        return Ok(v1::key_value::Value::TimestampMicros(ts));
    }
    Err(Status::invalid_argument("unsupported object key component"))
}

fn parse_version_u64(val: Option<&Value>, field: &str) -> Result<u64, Status> {
    match val {
        Some(Value::Number(n)) => n
            .as_u64()
            .ok_or_else(|| Status::invalid_argument(format!("if_version.{field} must be u64"))),
        Some(Value::String(s)) => s
            .parse::<u64>()
            .map_err(|_| Status::invalid_argument(format!("if_version.{field} must be u64"))),
        _ => Err(Status::invalid_argument(format!(
            "if_version missing valid u64 '{field}'"
        ))),
    }
}

pub(super) fn parse_version(val: Option<&Value>) -> Result<Option<v1::DocumentVersion>, Status> {
    let Some(val) = val.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let obj = val
        .as_object()
        .ok_or_else(|| Status::invalid_argument("if_version must be a JSON object"))?;
    Ok(Some(v1::DocumentVersion {
        epoch: parse_version_u64(obj.get("epoch"), "epoch")?,
        position: parse_version_u64(obj.get("position"), "position")?,
    }))
}

pub(super) fn parse_consistency(val: Option<&Value>) -> i32 {
    match val.and_then(Value::as_str) {
        Some("linearizable" | "LINEARIZABLE" | "owner" | "OWNER") => {
            v1::ReadConsistency::Linearizable as i32
        }
        Some("eventual" | "EVENTUAL") => v1::ReadConsistency::Eventual as i32,
        _ => v1::ReadConsistency::Unspecified as i32,
    }
}

pub(super) fn parse_durability(val: Option<&Value>) -> i32 {
    match val.and_then(Value::as_str) {
        Some("replicated" | "REPLICATED") => v1::Durability::Replicated as i32,
        Some("archived" | "ARCHIVED") => v1::Durability::Archived as i32,
        _ => v1::Durability::Unspecified as i32,
    }
}

pub(super) fn parse_json_bytes(val: Option<&Value>) -> Result<Bytes, Status> {
    match val {
        Some(Value::String(s)) => Ok(Bytes::from(s.clone().into_bytes())),
        Some(other) => serde_json::to_vec(other)
            .map(Bytes::from)
            .map_err(|e| Status::invalid_argument(e.to_string())),
        None => Err(Status::invalid_argument("missing json field")),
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
        "increment" => v1::patch_op::Op::Increment(parse_increment_op(raw, path)?),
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

fn parse_increment_op(raw: &Value, path: String) -> Result<v1::PatchIncrementOp, Status> {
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
    Ok(v1::PatchIncrementOp {
        path,
        delta: Some(delta),
    })
}

pub(super) fn parse_batch_op(raw: &Value, ks: &v1::KeyspaceRef) -> Result<v1::BatchOp, Status> {
    let op_kind = raw
        .get("op")
        .and_then(Value::as_str)
        .ok_or_else(|| Status::invalid_argument("batch op missing 'op' field"))?;
    let op = match op_kind {
        "put" => parse_batch_put(raw, ks)?,
        "patch" => parse_batch_patch(raw, ks)?,
        "delete" => v1::batch_op::Op::Delete(v1::DeleteRequest {
            keyspace: Some(ks.clone()),
            key: Some(parse_tuple_key(raw.get("key"))?),
            if_version: parse_version(raw.get("if_version"))?,
            idempotency_key: String::new(),
            durability: 0,
        }),
        other => {
            return Err(Status::invalid_argument(format!(
                "unknown batch op {other:?}"
            )));
        }
    };
    Ok(v1::BatchOp { op: Some(op) })
}

fn parse_batch_put(raw: &Value, ks: &v1::KeyspaceRef) -> Result<v1::batch_op::Op, Status> {
    Ok(v1::batch_op::Op::Put(v1::PutRequest {
        keyspace: Some(ks.clone()),
        key: Some(parse_tuple_key(raw.get("key"))?),
        json: parse_json_bytes(raw.get("json"))?,
        if_version: parse_version(raw.get("if_version"))?,
        if_not_exists: raw
            .get("if_not_exists")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        idempotency_key: String::new(),
        ttl_seconds: raw.get("ttl_seconds").and_then(Value::as_u64),
        return_previous: raw
            .get("return_previous")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        durability: 0,
        never_expire: raw
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    }))
}

fn parse_batch_patch(raw: &Value, ks: &v1::KeyspaceRef) -> Result<v1::batch_op::Op, Status> {
    let ops_arr = raw
        .get("ops")
        .and_then(Value::as_array)
        .ok_or_else(|| Status::invalid_argument("batch patch missing 'ops' array"))?;
    let ops = ops_arr
        .iter()
        .map(parse_patch_op)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(v1::batch_op::Op::Patch(v1::PatchRequest {
        keyspace: Some(ks.clone()),
        key: Some(parse_tuple_key(raw.get("key"))?),
        ops,
        precondition_cel: raw
            .get("precondition_cel")
            .and_then(Value::as_str)
            .map(str::to_owned),
        if_version: parse_version(raw.get("if_version"))?,
        idempotency_key: String::new(),
        ttl_seconds: raw.get("ttl_seconds").and_then(Value::as_u64),
        return_document: raw
            .get("return_document")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        durability: 0,
        never_expire: raw
            .get("never_expire")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    }))
}

pub(super) fn doc_to_json(doc: &v1::Document) -> Value {
    let key: Vec<Value> = doc.key.as_ref().map_or_default(tuple_key_to_json);
    let body: Value = serde_json::from_slice(&doc.json).unwrap_or(Value::Null);
    json!({
        "key": key,
        "encoded_key": encode_hex(&doc.encoded_key),
        "json": body,
        "version": doc.version.map(version_to_json),
        "updated_at_micros": doc.updated_at_micros,
        "expires_at_micros": doc.expires_at_micros,
    })
}

pub(super) fn tuple_key_to_json(tk: &v1::TupleKey) -> Vec<Value> {
    tk.components
        .iter()
        .map(|c| match &c.value {
            Some(v1::key_value::Value::StringValue(s)) => json!(s),
            Some(v1::key_value::Value::Int64Value(i)) => json!(i),
            Some(v1::key_value::Value::Uint64Value(u)) => json!(u),
            Some(v1::key_value::Value::Float64Value(f)) => json!(f),
            Some(v1::key_value::Value::BoolValue(b)) => json!(b),
            Some(v1::key_value::Value::BytesValue(b)) => json!(format!("0x{}", encode_hex(b))),
            Some(v1::key_value::Value::UuidValue(b)) => Uuid::from_slice(b).map_or_else(
                |_| json!(format!("0x{}", encode_hex(b))),
                |u| json!(u.to_string()),
            ),
            Some(v1::key_value::Value::TimestampMicros(t)) => json!(t),
            None => Value::Null,
        })
        .collect()
}

pub(super) fn version_to_json(v: v1::DocumentVersion) -> Value {
    json!({ "epoch": v.epoch, "position": v.position })
}

pub(super) fn route_to_json(p: &v1::PartitionRoute) -> Value {
    json!({
        "partition_id": p.partition_id,
        "start_key": encode_hex(&p.start_key),
        "end_key": encode_hex(&p.end_key),
        "epoch": p.epoch,
        "owner_node_id": p.owner_node_id,
        "owner_addr": p.owner_addr,
        "owner_zone": p.owner_zone,
        "replica_addrs": p.replica_addrs,
        "replica_zones": p.replica_zones,
        "sealed": p.sealed,
        "child_partition_ids": p.child_partition_ids,
    })
}

pub(super) fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub(super) fn decode_hex(raw: &str) -> Result<Vec<u8>, Status> {
    let s = raw
        .strip_prefix("0x")
        .or_else(|| raw.strip_prefix("0X"))
        .unwrap_or(raw);
    if !s.len().is_multiple_of(2) {
        return Err(Status::invalid_argument("hex string must have even length"));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for idx in (0..s.len()).step_by(2) {
        let byte = u8::from_str_radix(&s[idx..idx + 2], 16)
            .map_err(|_| Status::invalid_argument("invalid hex byte"))?;
        out.push(byte);
    }
    Ok(out)
}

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
        Code::Unavailable => (503, "Service Unavailable"),
        Code::Unimplemented => (501, "Not Implemented"),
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
        }
        v1::error_detail::Detail::RetryAfter(r) => {
            obj.insert("retry_after_ms".to_owned(), json!(r.delay_ms));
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
