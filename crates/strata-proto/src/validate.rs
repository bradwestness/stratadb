//! Strict wire-boundary validators for `strata.v1` client data, feed, and admin requests.

use prost::Message;

use crate::error::ProtoError;
use crate::peer_codec::validate_identifier;
use crate::v1;
use crate::validate_types::{validate_idempotency_key, validate_read_consistency};

pub use crate::validate_admin::{
    validate_apply_schema_request, validate_checkpoint_request, validate_drop_consumer_request,
    validate_ensure_consumer_request, validate_keyspace_spec, validate_list_consumers_request,
    validate_split_partition_request, validate_subscribe_request,
};
pub use crate::validate_types::{
    normalize_namespace, validate_document_version, validate_json_pointer, validate_key_pattern,
    validate_key_value, validate_keyspace_ref, validate_tuple_key, validate_utf8_json_bytes,
};

/// Default namespace assumed when [`v1::KeyspaceRef::namespace`] is empty.
pub const DEFAULT_NAMESPACE: &str = "default";

/// Default maximum UTF-8 JSON document size (2 MiB, per `docs/design.md`).
pub const MAX_DOCUMENT_BYTES: usize = 2 * 1024 * 1024;

/// Maximum cumulative JSON value payload bytes across all operations in one `PatchRequest` (2 MiB).
pub const MAX_PATCH_PAYLOAD_BYTES: usize = MAX_DOCUMENT_BYTES;

/// Maximum serialized wire size of one atomic `BatchRequest` (4 MiB, safely below the 8 MiB
/// `LogRecord` ceiling after batch framing overhead).
pub const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Maximum tuple key byte budget (1 KiB, per `docs/design.md`).
pub const MAX_KEY_BYTES: usize = 1024;

/// Maximum hierarchical key levels per keyspace or tuple key.
pub const MAX_KEY_COMPONENTS: usize = 32;

/// Maximum operations in one atomic transaction-group `BatchRequest`.
pub const MAX_BATCH_OPS: usize = 256;

/// Maximum patch operations in one `PatchRequest`.
pub const MAX_PATCH_OPS: usize = 128;

/// Maximum page size permitted in a single `ScanRequest`.
pub const MAX_SCAN_LIMIT: u32 = 10_000;

/// Maximum opaque `page_token` byte length permitted in a `ScanRequest` (4 KiB).
pub const MAX_PAGE_TOKEN_BYTES: usize = 4096;

/// Maximum idempotency key length in bytes.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 128;

/// Maximum CEL precondition or filter expression length in bytes.
pub const MAX_CEL_EXPR_BYTES: usize = 4096;

/// Maximum RFC 6901 JSON pointer length in bytes.
pub const MAX_JSON_POINTER_BYTES: usize = 1024;

/// Maximum secondary indexes declared on a single keyspace.
pub const MAX_KEYSPACE_INDEXES: usize = 32;

/// Maximum keyspace specs accepted in a single `ApplySchemaRequest`.
pub const MAX_SCHEMA_KEYSPACES: usize = 256;

/// Maximum partition cursors accepted in a single `CheckpointRequest`.
pub const MAX_CHECKPOINT_CURSORS: usize = 1024;

/// Maximum event batch size permitted in a single `SubscribeRequest`.
pub const MAX_SUBSCRIBE_BATCH_SIZE: u32 = 4096;

/// Maximum documents per streamed batch permitted in a `SnapshotRequest`.
pub const MAX_SNAPSHOT_BATCH_SIZE: u32 = 1000;

/// Maximum keys permitted in a single-partition `GetManyRequest` (`specs/proto.md` §3).
pub const MAX_GET_MANY_KEYS: usize = 100;

/// Validates a client [`v1::GetRequest`] at the gRPC boundary.
pub fn validate_get_request(req: &v1::GetRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_tuple_key(req.key.as_ref())?;
    let _ = validate_read_consistency(req.consistency)?;
    Ok(())
}

/// Validates a client [`v1::GetManyRequest`] at the gRPC boundary.
pub fn validate_get_many_request(req: &v1::GetManyRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    if req.keys.is_empty() || req.keys.len() > MAX_GET_MANY_KEYS {
        return Err(ProtoError::CountOutOfBounds {
            field: "keys",
            count: req.keys.len(),
            limit: MAX_GET_MANY_KEYS,
        });
    }
    for key in &req.keys {
        validate_tuple_key(Some(key))?;
    }
    if let Some(cel) = &req.filter_cel
        && cel.len() > MAX_CEL_EXPR_BYTES
    {
        return Err(ProtoError::PayloadTooLarge {
            field: "filter_cel",
            size: cel.len(),
            limit: MAX_CEL_EXPR_BYTES,
        });
    }
    let _ = validate_read_consistency(req.consistency)?;
    Ok(())
}

/// Validates a client [`v1::PutRequest`] at the gRPC boundary.
pub fn validate_put_request(req: &v1::PutRequest) -> Result<(), ProtoError> {
    validate_durability(req.durability)?;
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_tuple_key(req.key.as_ref())?;
    validate_utf8_json_bytes("json", &req.json, MAX_DOCUMENT_BYTES)?;
    if req.if_not_exists && req.if_version.is_some() {
        return Err(ProtoError::InvalidField {
            field: "if_not_exists",
            reason: "if_not_exists and if_version are mutually exclusive".to_owned(),
        });
    }
    if let Some(ver) = &req.if_version {
        validate_document_version(ver, "if_version")?;
    }
    validate_ttl_options(req.ttl_seconds, req.never_expire)?;
    validate_idempotency_key(&req.idempotency_key)
}

/// Validates a client [`v1::PatchRequest`] at the gRPC boundary.
pub fn validate_patch_request(req: &v1::PatchRequest) -> Result<(), ProtoError> {
    validate_durability(req.durability)?;
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_tuple_key(req.key.as_ref())?;
    if req.ops.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "ops",
            reason: "patch request requires at least one operation".to_owned(),
        });
    }
    if req.ops.len() > MAX_PATCH_OPS {
        return Err(ProtoError::CountOutOfBounds {
            field: "ops",
            count: req.ops.len(),
            limit: MAX_PATCH_OPS,
        });
    }
    let mut total_json_bytes = 0_usize;
    for op in &req.ops {
        let op_bytes = validate_patch_op(op)?;
        total_json_bytes = total_json_bytes.saturating_add(op_bytes);
        if total_json_bytes > MAX_PATCH_PAYLOAD_BYTES {
            return Err(ProtoError::PayloadTooLarge {
                field: "ops",
                size: total_json_bytes,
                limit: MAX_PATCH_PAYLOAD_BYTES,
            });
        }
    }
    if let Some(cel) = &req.precondition_cel
        && cel.len() > MAX_CEL_EXPR_BYTES
    {
        return Err(ProtoError::PayloadTooLarge {
            field: "precondition_cel",
            size: cel.len(),
            limit: MAX_CEL_EXPR_BYTES,
        });
    }
    if let Some(ver) = &req.if_version {
        validate_document_version(ver, "if_version")?;
    }
    validate_ttl_options(req.ttl_seconds, req.never_expire)?;
    validate_idempotency_key(&req.idempotency_key)
}

fn validate_ttl_options(ttl_seconds: Option<u64>, never_expire: bool) -> Result<(), ProtoError> {
    if never_expire && ttl_seconds.is_some() {
        return Err(ProtoError::InvalidField {
            field: "never_expire",
            reason: "never_expire and ttl_seconds are mutually exclusive".to_owned(),
        });
    }
    if let Some(secs) = ttl_seconds
        && secs > u64::from(u32::MAX)
    {
        return Err(ProtoError::InvalidField {
            field: "ttl_seconds",
            reason: format!("ttl_seconds {secs} exceeds u32::MAX"),
        });
    }
    Ok(())
}

/// Validates a client [`v1::DeleteRequest`] at the gRPC boundary.
pub fn validate_delete_request(req: &v1::DeleteRequest) -> Result<(), ProtoError> {
    validate_durability(req.durability)?;
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_tuple_key(req.key.as_ref())?;
    if let Some(ver) = &req.if_version {
        validate_document_version(ver, "if_version")?;
    }
    validate_idempotency_key(&req.idempotency_key)
}

/// Validates an atomic transaction-group [`v1::BatchRequest`] at the gRPC boundary.
pub fn validate_batch_request(req: &v1::BatchRequest) -> Result<(), ProtoError> {
    validate_durability(req.durability)?;
    let outer_ks = validate_keyspace_ref(req.keyspace.as_ref())?;
    if req.ops.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "ops",
            reason: "batch request requires at least one operation".to_owned(),
        });
    }
    if req.ops.len() > MAX_BATCH_OPS {
        return Err(ProtoError::CountOutOfBounds {
            field: "ops",
            count: req.ops.len(),
            limit: MAX_BATCH_OPS,
        });
    }
    let encoded_len = req.encoded_len();
    if encoded_len > MAX_BATCH_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "ops",
            size: encoded_len,
            limit: MAX_BATCH_BYTES,
        });
    }
    validate_idempotency_key(&req.idempotency_key)?;
    for batch_op in &req.ops {
        validate_batch_op(outer_ks, batch_op)?;
    }
    Ok(())
}

fn validate_batch_op(outer: (&str, &str), op: &v1::BatchOp) -> Result<(), ProtoError> {
    let (keyspace, durability) = match op.op.as_ref() {
        None => return Err(ProtoError::MissingField { field: "ops.op" }),
        Some(v1::batch_op::Op::Put(put)) => {
            validate_put_request(put)?;
            (put.keyspace.as_ref(), put.durability)
        }
        Some(v1::batch_op::Op::Patch(patch)) => {
            validate_patch_request(patch)?;
            (patch.keyspace.as_ref(), patch.durability)
        }
        Some(v1::batch_op::Op::Delete(del)) => {
            validate_delete_request(del)?;
            (del.keyspace.as_ref(), del.durability)
        }
    };
    validate_batch_op_durability(durability)?;
    check_inner_keyspace(outer, keyspace)
}

fn validate_durability(raw: i32) -> Result<(), ProtoError> {
    v1::Durability::try_from(raw)
        .map(|_| ())
        .map_err(|_| ProtoError::InvalidField {
            field: "durability",
            reason: format!("unknown durability value {raw}"),
        })
}

fn validate_batch_op_durability(raw: i32) -> Result<(), ProtoError> {
    if raw == v1::Durability::Unspecified as i32 {
        return Ok(());
    }
    Err(ProtoError::InvalidField {
        field: "ops.durability",
        reason: "set durability on the enclosing batch".to_owned(),
    })
}

/// Validates a client [`v1::ScanRequest`] at the gRPC boundary.
pub fn validate_scan_request(req: &v1::ScanRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_key_pattern(req.pattern.as_ref())?;
    let _ = validate_read_consistency(req.consistency)?;
    if req.limit > MAX_SCAN_LIMIT {
        return Err(ProtoError::CountOutOfBounds {
            field: "limit",
            count: req.limit as usize,
            limit: MAX_SCAN_LIMIT as usize,
        });
    }
    if req.page_token.len() > MAX_PAGE_TOKEN_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "page_token",
            size: req.page_token.len(),
            limit: MAX_PAGE_TOKEN_BYTES,
        });
    }
    if let Some(cel) = &req.filter_cel
        && cel.len() > MAX_CEL_EXPR_BYTES
    {
        return Err(ProtoError::PayloadTooLarge {
            field: "filter_cel",
            size: cel.len(),
            limit: MAX_CEL_EXPR_BYTES,
        });
    }
    if let Some(hint) = &req.index_hint {
        validate_identifier("index_hint", hint)?;
    }
    Ok(())
}

/// Validates a client [`v1::ExplainRequest`] at the gRPC boundary.
pub fn validate_explain_request(req: &v1::ExplainRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_key_pattern(req.pattern.as_ref())?;
    if let Some(cel) = &req.filter_cel
        && cel.len() > MAX_CEL_EXPR_BYTES
    {
        return Err(ProtoError::PayloadTooLarge {
            field: "filter_cel",
            size: cel.len(),
            limit: MAX_CEL_EXPR_BYTES,
        });
    }
    if let Some(hint) = &req.index_hint {
        validate_identifier("index_hint", hint)?;
    }
    Ok(())
}

/// Validates a client [`v1::SnapshotRequest`] at the gRPC boundary.
pub fn validate_snapshot_request(req: &v1::SnapshotRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_identifier("partition_id", &req.partition_id)?;
    if req.resume_after.len() > MAX_PAGE_TOKEN_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "resume_after",
            size: req.resume_after.len(),
            limit: MAX_PAGE_TOKEN_BYTES,
        });
    }
    if req.batch_size > MAX_SNAPSHOT_BATCH_SIZE {
        return Err(ProtoError::CountOutOfBounds {
            field: "batch_size",
            count: req.batch_size as usize,
            limit: MAX_SNAPSHOT_BATCH_SIZE as usize,
        });
    }
    Ok(())
}

fn validate_patch_op(op: &v1::PatchOp) -> Result<usize, ProtoError> {
    match op.op.as_ref() {
        None => Err(ProtoError::MissingField { field: "ops.op" }),
        Some(v1::patch_op::Op::Set(s)) => {
            validate_json_pointer("set.path", &s.path)?;
            validate_utf8_json_bytes("set.json_value", &s.json_value, MAX_DOCUMENT_BYTES)?;
            Ok(s.json_value.len())
        }
        Some(v1::patch_op::Op::Add(a)) => {
            validate_json_pointer("add.path", &a.path)?;
            validate_utf8_json_bytes("add.json_value", &a.json_value, MAX_DOCUMENT_BYTES)?;
            Ok(a.json_value.len())
        }
        Some(v1::patch_op::Op::Remove(r)) => {
            validate_json_pointer("remove.path", &r.path)?;
            Ok(0)
        }
        Some(v1::patch_op::Op::Replace(r)) => {
            validate_json_pointer("replace.path", &r.path)?;
            validate_utf8_json_bytes("replace.json_value", &r.json_value, MAX_DOCUMENT_BYTES)?;
            Ok(r.json_value.len())
        }
        Some(v1::patch_op::Op::Increment(inc)) => {
            validate_json_pointer("increment.path", &inc.path)?;
            match inc.delta {
                None => Err(ProtoError::MissingField {
                    field: "increment.delta",
                }),
                Some(v1::patch_increment_op::Delta::IntDelta(_)) => Ok(0),
                Some(v1::patch_increment_op::Delta::FloatDelta(f)) => {
                    if !f.is_finite() {
                        return Err(ProtoError::InvalidField {
                            field: "increment.float_delta",
                            reason: "increment float_delta must be finite".to_owned(),
                        });
                    }
                    Ok(0)
                }
            }
        }
        Some(v1::patch_op::Op::Move(m)) => {
            validate_json_pointer("move.from_path", &m.from_path)?;
            validate_json_pointer("move.to_path", &m.to_path)?;
            Ok(0)
        }
    }
}

fn check_inner_keyspace(
    outer: (&str, &str),
    inner: Option<&v1::KeyspaceRef>,
) -> Result<(), ProtoError> {
    let inner_ks = validate_keyspace_ref(inner)?;
    if inner_ks != outer {
        return Err(ProtoError::InvalidField {
            field: "ops.keyspace",
            reason: format!(
                "batch operation keyspace ({}/{}) mismatches outer batch keyspace ({}/{})",
                inner_ks.0, inner_ks.1, outer.0, outer.1
            ),
        });
    }
    Ok(())
}
