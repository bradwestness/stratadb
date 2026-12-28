//! Pure bounded conversions between `strata.v1` protobuf wire types and
//! `strata-keys` / `strata-node::doc` domain types.

use bytes::Bytes;
use strata_keys::{KeyElement, KeyTuple, decode_tuple, encode_tuple};
use strata_node::doc::{
    BatchMutation, BatchOpOutcome, BatchRequest, BatchResult, DeleteRequest, DeleteResult,
    DocumentVersion, IncrementDelta, PatchOp, PatchRequest, PatchResult, PutRequest, PutResult,
    StoredDocument, WriteExpiry,
};
use strata_proto::v1;
use strata_proto::validate::validate_keyspace_ref;
use strata_substrate::{Epoch, LogPosition};
use tonic::Status;
use uuid::Uuid;

use super::map_proto_error;

/// Validates `req_keyspace` and ensures it matches this node's hosted `(namespace, keyspace)`.
pub fn ensure_hosted_keyspace(
    req_keyspace: Option<&v1::KeyspaceRef>,
    hosted_namespace: &str,
    hosted_keyspace: &str,
) -> Result<(), Status> {
    let (ns, ks) = validate_keyspace_ref(req_keyspace).map_err(|e| map_proto_error(&e))?;
    if ns != hosted_namespace || ks != hosted_keyspace {
        return Err(Status::not_found(format!(
            "keyspace {ns}/{ks} is not hosted on this node (hosted: {hosted_namespace}/{hosted_keyspace})"
        )));
    }
    Ok(())
}

/// Converts and order-preserving encodes a protobuf [`v1::TupleKey`] into binary key bytes.
pub fn tuple_key_to_encoded_bytes(key: Option<&v1::TupleKey>) -> Result<Bytes, Status> {
    let proto_key = key.ok_or_else(|| Status::invalid_argument("missing key"))?;
    let mut elements = Vec::with_capacity(proto_key.components.len());
    for comp in &proto_key.components {
        elements.push(key_value_to_element(comp)?);
    }
    encode_tuple(&elements).map_err(|e| Status::invalid_argument(format!("invalid tuple key: {e}")))
}

/// Decodes order-preserving binary key bytes into a protobuf [`v1::TupleKey`].
pub fn encoded_bytes_to_tuple_key(encoded: &[u8]) -> Result<v1::TupleKey, Status> {
    let KeyTuple(elements) = decode_tuple(encoded)
        .map_err(|e| Status::internal(format!("decode stored tuple key: {e}")))?;
    let mut components = Vec::with_capacity(elements.len());
    for elem in elements {
        components.push(element_to_key_value(elem)?);
    }
    Ok(v1::TupleKey { components })
}

/// Converts a domain [`DocumentVersion`] into a protobuf [`v1::DocumentVersion`].
#[must_use]
pub const fn version_to_proto(ver: DocumentVersion) -> v1::DocumentVersion {
    v1::DocumentVersion {
        epoch: ver.epoch.0,
        position: ver.position.0,
    }
}

/// Converts an optional protobuf [`v1::DocumentVersion`] into a domain [`DocumentVersion`].
#[must_use]
pub const fn version_from_proto(ver: Option<v1::DocumentVersion>) -> Option<DocumentVersion> {
    match ver {
        Some(v) => Some(DocumentVersion {
            epoch: Epoch(v.epoch),
            position: LogPosition(v.position),
        }),
        None => None,
    }
}

/// Converts a domain [`StoredDocument`] into a protobuf [`v1::Document`].
pub fn stored_doc_to_proto(doc: StoredDocument) -> Result<v1::Document, Status> {
    let key = encoded_bytes_to_tuple_key(&doc.key)?;
    let expires_at_micros = doc.expires_at_micros();
    Ok(v1::Document {
        key: Some(key),
        encoded_key: doc.key,
        json: doc.json,
        version: Some(version_to_proto(doc.version)),
        updated_at_micros: doc.updated_at_micros,
        expires_at_micros,
    })
}

fn expiry_from_proto(
    ttl_seconds: Option<u64>,
    never_expire: bool,
) -> Result<Option<WriteExpiry>, Status> {
    if never_expire {
        if ttl_seconds.is_some() {
            return Err(Status::invalid_argument(
                "never_expire and ttl_seconds are mutually exclusive",
            ));
        }
        return Ok(Some(WriteExpiry::NeverExpire));
    }
    match ttl_seconds {
        None => Ok(None),
        Some(0) => Ok(Some(WriteExpiry::Default)),
        Some(secs) => {
            let secs = u32::try_from(secs)
                .map_err(|_| Status::invalid_argument("ttl_seconds exceeds u32::MAX"))?;
            Ok(Some(WriteExpiry::TtlSeconds(secs)))
        }
    }
}

/// Converts a validated [`v1::PutRequest`] into `(domain PutRequest, return_previous)`.
pub fn put_request_from_proto(
    req: v1::PutRequest,
    allow_idempotency_key: bool,
) -> Result<(PutRequest, bool), Status> {
    let expiry = expiry_from_proto(req.ttl_seconds, req.never_expire)?;
    if !allow_idempotency_key && !req.idempotency_key.is_empty() {
        return Err(Status::invalid_argument(
            "inner batch put must not set idempotency_key; set BatchRequest.idempotency_key instead",
        ));
    }
    let key = tuple_key_to_encoded_bytes(req.key.as_ref())?;
    let idempotency_key = non_empty_string(req.idempotency_key);
    let return_previous = req.return_previous;
    Ok((
        PutRequest {
            key,
            json: req.json,
            if_version: version_from_proto(req.if_version),
            if_not_exists: req.if_not_exists,
            idempotency_key,
            expiry,
        },
        return_previous,
    ))
}

/// Converts a validated [`v1::PatchRequest`] into a domain [`PatchRequest`].
pub fn patch_request_from_proto(
    req: v1::PatchRequest,
    allow_idempotency_key: bool,
) -> Result<PatchRequest, Status> {
    if req.precondition_cel.is_some() {
        return Err(Status::unimplemented(
            "CEL precondition_cel is not yet supported",
        ));
    }
    let expiry = expiry_from_proto(req.ttl_seconds, req.never_expire)?;
    if !allow_idempotency_key && !req.idempotency_key.is_empty() {
        return Err(Status::invalid_argument(
            "inner batch patch must not set idempotency_key; set BatchRequest.idempotency_key instead",
        ));
    }
    let key = tuple_key_to_encoded_bytes(req.key.as_ref())?;
    let ops = req
        .ops
        .into_iter()
        .map(patch_op_from_proto)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PatchRequest {
        key,
        ops,
        if_version: version_from_proto(req.if_version),
        idempotency_key: non_empty_string(req.idempotency_key),
        return_document: req.return_document,
        expiry,
    })
}

/// Converts a validated [`v1::DeleteRequest`] into a domain [`DeleteRequest`].
pub fn delete_request_from_proto(
    req: v1::DeleteRequest,
    allow_idempotency_key: bool,
) -> Result<DeleteRequest, Status> {
    if !allow_idempotency_key && !req.idempotency_key.is_empty() {
        return Err(Status::invalid_argument(
            "inner batch delete must not set idempotency_key; set BatchRequest.idempotency_key instead",
        ));
    }
    let key = tuple_key_to_encoded_bytes(req.key.as_ref())?;
    Ok(DeleteRequest {
        key,
        if_version: version_from_proto(req.if_version),
        idempotency_key: non_empty_string(req.idempotency_key),
    })
}

/// Converts a validated [`v1::BatchRequest`] into `(domain BatchRequest, per-op return_previous flags)`.
pub fn batch_request_from_proto(
    req: v1::BatchRequest,
) -> Result<(BatchRequest, Vec<bool>), Status> {
    let mut ops = Vec::with_capacity(req.ops.len());
    let mut return_previous_flags = Vec::with_capacity(req.ops.len());
    for op in req.ops {
        match op.op {
            None => return Err(Status::invalid_argument("missing batch op")),
            Some(v1::batch_op::Op::Put(put)) => {
                let (domain_put, ret_prev) = put_request_from_proto(put, false)?;
                ops.push(BatchMutation::Put(domain_put));
                return_previous_flags.push(ret_prev);
            }
            Some(v1::batch_op::Op::Patch(patch)) => {
                let domain_patch = patch_request_from_proto(patch, false)?;
                ops.push(BatchMutation::Patch(domain_patch));
                return_previous_flags.push(false);
            }
            Some(v1::batch_op::Op::Delete(del)) => {
                let domain_del = delete_request_from_proto(del, false)?;
                ops.push(BatchMutation::Delete(domain_del));
                return_previous_flags.push(false);
            }
        }
    }
    Ok((
        BatchRequest {
            ops,
            idempotency_key: non_empty_string(req.idempotency_key),
        },
        return_previous_flags,
    ))
}

/// Converts a domain [`PutResult`] into a protobuf [`v1::PutResponse`].
pub fn put_result_to_proto(
    res: PutResult,
    return_previous: bool,
) -> Result<v1::PutResponse, Status> {
    let previous = if return_previous {
        res.previous.map(stored_doc_to_proto).transpose()?
    } else {
        None
    };
    Ok(v1::PutResponse {
        version: Some(version_to_proto(res.version)),
        previous,
        deduplicated: res.deduplicated,
        achieved_durability: v1::Durability::Unspecified as i32,
    })
}

/// Converts a domain [`PatchResult`] into a protobuf [`v1::PatchResponse`].
pub fn patch_result_to_proto(res: PatchResult) -> Result<v1::PatchResponse, Status> {
    let document = res.document.map(stored_doc_to_proto).transpose()?;
    Ok(v1::PatchResponse {
        version: Some(version_to_proto(res.version)),
        document,
        deduplicated: res.deduplicated,
        achieved_durability: v1::Durability::Unspecified as i32,
    })
}

/// Converts a domain [`DeleteResult`] into a protobuf [`v1::DeleteResponse`].
pub fn delete_result_to_proto(res: DeleteResult) -> Result<v1::DeleteResponse, Status> {
    let previous = res.previous.map(stored_doc_to_proto).transpose()?;
    Ok(v1::DeleteResponse {
        deleted: res.deleted,
        version: res.version.map(version_to_proto),
        previous,
        deduplicated: res.deduplicated,
        achieved_durability: v1::Durability::Unspecified as i32,
    })
}

/// Converts a domain [`BatchResult`] into a protobuf [`v1::BatchResponse`].
pub fn batch_result_to_proto(
    res: BatchResult,
    return_previous_flags: &[bool],
) -> Result<v1::BatchResponse, Status> {
    let mut results = Vec::with_capacity(res.results.len());
    for (idx, outcome) in res.results.into_iter().enumerate() {
        let ret_prev = return_previous_flags.get(idx).copied().unwrap_or(false);
        let op_result = match outcome {
            BatchOpOutcome::Put(r) => {
                v1::batch_op_result::Result::Put(put_result_to_proto(r, ret_prev)?)
            }
            BatchOpOutcome::Patch(r) => {
                v1::batch_op_result::Result::Patch(patch_result_to_proto(r)?)
            }
            BatchOpOutcome::Delete(r) => {
                v1::batch_op_result::Result::Delete(delete_result_to_proto(r)?)
            }
        };
        results.push(v1::BatchOpResult {
            result: Some(op_result),
        });
    }
    Ok(v1::BatchResponse {
        version: Some(version_to_proto(res.version)),
        results,
        deduplicated: res.deduplicated,
        achieved_durability: v1::Durability::Unspecified as i32,
    })
}

fn patch_op_from_proto(op: v1::PatchOp) -> Result<PatchOp, Status> {
    match op.op {
        None => Err(Status::invalid_argument("missing patch op")),
        Some(v1::patch_op::Op::Set(s)) => Ok(PatchOp::Set {
            path: s.path,
            value: s.json_value,
        }),
        Some(v1::patch_op::Op::Add(a)) => Ok(PatchOp::Add {
            path: a.path,
            value: a.json_value,
        }),
        Some(v1::patch_op::Op::Remove(r)) => Ok(PatchOp::Remove { path: r.path }),
        Some(v1::patch_op::Op::Replace(r)) => Ok(PatchOp::Replace {
            path: r.path,
            value: r.json_value,
        }),
        Some(v1::patch_op::Op::Increment(inc)) => {
            let delta = match inc.delta {
                None => return Err(Status::invalid_argument("missing increment delta")),
                Some(v1::patch_increment_op::Delta::IntDelta(v)) => IncrementDelta::Int(v),
                Some(v1::patch_increment_op::Delta::FloatDelta(v)) => IncrementDelta::Float(v),
            };
            Ok(PatchOp::Increment {
                path: inc.path,
                delta,
            })
        }
        Some(v1::patch_op::Op::Move(m)) => Ok(PatchOp::Move {
            from_path: m.from_path,
            to_path: m.to_path,
        }),
    }
}

pub(super) fn key_value_to_element(kv: &v1::KeyValue) -> Result<KeyElement, Status> {
    match kv.value.as_ref() {
        None => Err(Status::invalid_argument("missing KeyValue oneof")),
        Some(v1::key_value::Value::StringValue(s)) => Ok(KeyElement::String(s.clone())),
        Some(v1::key_value::Value::Int64Value(v)) => Ok(KeyElement::Int64(*v)),
        Some(v1::key_value::Value::Uint64Value(v)) => Ok(KeyElement::Uint64(*v)),
        Some(v1::key_value::Value::Float64Value(v)) => Ok(KeyElement::Float64(*v)),
        Some(v1::key_value::Value::BoolValue(v)) => Ok(KeyElement::Bool(*v)),
        Some(v1::key_value::Value::BytesValue(b)) => Ok(KeyElement::Bytes(b.clone())),
        Some(v1::key_value::Value::UuidValue(b)) => {
            let uuid = Uuid::from_slice(b)
                .map_err(|e| Status::invalid_argument(format!("invalid 16-byte UUID: {e}")))?;
            Ok(KeyElement::Uuid(uuid))
        }
        Some(v1::key_value::Value::TimestampMicros(v)) => Ok(KeyElement::Timestamp(*v)),
    }
}

fn element_to_key_value(elem: KeyElement) -> Result<v1::KeyValue, Status> {
    let value = match elem {
        KeyElement::Null => {
            return Err(Status::internal(
                "stored Null key element cannot be represented in strata.v1.KeyValue",
            ));
        }
        KeyElement::String(s) => v1::key_value::Value::StringValue(s),
        KeyElement::Int64(v) => v1::key_value::Value::Int64Value(v),
        KeyElement::Uint64(v) => v1::key_value::Value::Uint64Value(v),
        KeyElement::Float64(v) => v1::key_value::Value::Float64Value(v),
        KeyElement::Bool(v) => v1::key_value::Value::BoolValue(v),
        KeyElement::Bytes(b) => v1::key_value::Value::BytesValue(b),
        KeyElement::Uuid(u) => {
            v1::key_value::Value::UuidValue(Bytes::copy_from_slice(u.as_bytes()))
        }
        KeyElement::Timestamp(v) => v1::key_value::Value::TimestampMicros(v),
    };
    Ok(v1::KeyValue { value: Some(value) })
}

fn non_empty_string(s: String) -> Option<String> {
    if s.is_empty() { None } else { Some(s) }
}
