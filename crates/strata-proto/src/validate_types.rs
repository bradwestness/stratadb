//! Primitive value, key, pointer, and enum validators shared across `strata.v1` RPCs.

use crate::error::ProtoError;
use crate::peer_codec::validate_identifier;
use crate::v1;
use crate::validate::{
    DEFAULT_NAMESPACE, MAX_IDEMPOTENCY_KEY_BYTES, MAX_JSON_POINTER_BYTES, MAX_KEY_BYTES,
    MAX_KEY_COMPONENTS,
};

/// Normalizes an optional namespace string (empty -> `"default"`) and validates its syntax.
pub fn normalize_namespace(raw: &str) -> Result<&str, ProtoError> {
    if raw.is_empty() {
        return Ok(DEFAULT_NAMESPACE);
    }
    validate_identifier("namespace", raw)?;
    Ok(raw)
}

/// Validates a [`v1::KeyspaceRef`] and returns `(normalized_namespace, keyspace_name)`.
pub fn validate_keyspace_ref(ks: Option<&v1::KeyspaceRef>) -> Result<(&str, &str), ProtoError> {
    let ks = ks.ok_or(ProtoError::MissingField { field: "keyspace" })?;
    let ns = normalize_namespace(&ks.namespace)?;
    validate_identifier("keyspace.keyspace", &ks.keyspace)?;
    Ok((ns, ks.keyspace.as_str()))
}

/// Reserved internal prefix used for local secondary index keys inside a transaction group.
const LOCAL_INDEX_MARKER_PREFIX: &str = "\x01idx:";

/// Validates one [`v1::KeyValue`] component, returning its approximate payload size in bytes.
pub fn validate_key_value(kv: &v1::KeyValue) -> Result<usize, ProtoError> {
    match kv.value.as_ref() {
        None => Err(ProtoError::MissingField {
            field: "key_value.value",
        }),
        Some(v1::key_value::Value::StringValue(s)) => {
            if s.starts_with(LOCAL_INDEX_MARKER_PREFIX) {
                return Err(ProtoError::InvalidField {
                    field: "key_value.string_value",
                    reason: "reserved internal local index prefix is forbidden in client keys"
                        .to_owned(),
                });
            }
            if s.len() > MAX_KEY_BYTES {
                return Err(ProtoError::PayloadTooLarge {
                    field: "key_value.string_value",
                    size: s.len(),
                    limit: MAX_KEY_BYTES,
                });
            }
            Ok(s.len())
        }
        Some(v1::key_value::Value::BytesValue(b)) => {
            if b.len() > MAX_KEY_BYTES {
                return Err(ProtoError::PayloadTooLarge {
                    field: "key_value.bytes_value",
                    size: b.len(),
                    limit: MAX_KEY_BYTES,
                });
            }
            Ok(b.len())
        }
        Some(v1::key_value::Value::Float64Value(f)) => {
            if f.is_nan() {
                return Err(ProtoError::InvalidField {
                    field: "key_value.float64_value",
                    reason: "NaN is not a valid order-preserving tuple key component".to_owned(),
                });
            }
            Ok(8)
        }
        Some(v1::key_value::Value::UuidValue(u)) => {
            if u.len() != 16 {
                return Err(ProtoError::InvalidField {
                    field: "key_value.uuid_value",
                    reason: format!("UUID must be exactly 16 bytes, got {}", u.len()),
                });
            }
            Ok(16)
        }
        Some(
            v1::key_value::Value::Int64Value(_)
            | v1::key_value::Value::Uint64Value(_)
            | v1::key_value::Value::TimestampMicros(_),
        ) => Ok(8),
        Some(v1::key_value::Value::BoolValue(_)) => Ok(1),
    }
}

/// Validates a full [`v1::TupleKey`] against component count and byte bounds.
pub fn validate_tuple_key(key: Option<&v1::TupleKey>) -> Result<(), ProtoError> {
    let key = key.ok_or(ProtoError::MissingField { field: "key" })?;
    if key.components.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "key.components",
            reason: "tuple key must contain at least one component".to_owned(),
        });
    }
    if key.components.len() > MAX_KEY_COMPONENTS {
        return Err(ProtoError::CountOutOfBounds {
            field: "key.components",
            count: key.components.len(),
            limit: MAX_KEY_COMPONENTS,
        });
    }
    let mut total_bytes = 0_usize;
    for comp in &key.components {
        total_bytes = total_bytes.saturating_add(validate_key_value(comp)?);
        if total_bytes > MAX_KEY_BYTES {
            return Err(ProtoError::PayloadTooLarge {
                field: "key",
                size: total_bytes,
                limit: MAX_KEY_BYTES,
            });
        }
    }
    Ok(())
}

/// Validates a [`v1::KeyPattern`] used for prefix and skip-scan queries.
pub fn validate_key_pattern(pattern: Option<&v1::KeyPattern>) -> Result<(), ProtoError> {
    let pattern = pattern.ok_or(ProtoError::MissingField { field: "pattern" })?;
    if pattern.components.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "pattern.components",
            reason: "key pattern must contain at least one matcher".to_owned(),
        });
    }
    if pattern.components.len() > MAX_KEY_COMPONENTS {
        return Err(ProtoError::CountOutOfBounds {
            field: "pattern.components",
            count: pattern.components.len(),
            limit: MAX_KEY_COMPONENTS,
        });
    }
    for comp in &pattern.components {
        match comp.matcher.as_ref() {
            None => {
                return Err(ProtoError::MissingField {
                    field: "pattern.components.matcher",
                });
            }
            Some(v1::key_component_matcher::Matcher::Exact(kv)) => {
                let _ = validate_key_value(kv)?;
            }
            Some(v1::key_component_matcher::Matcher::Any(any)) => {
                if !any {
                    return Err(ProtoError::InvalidField {
                        field: "pattern.components.any",
                        reason: "wildcard matcher must set any = true".to_owned(),
                    });
                }
            }
            Some(v1::key_component_matcher::Matcher::Range(range)) => {
                if let Some(start) = &range.start {
                    let _ = validate_key_value(start)?;
                }
                if let Some(end) = &range.end {
                    let _ = validate_key_value(end)?;
                }
            }
        }
    }
    Ok(())
}

/// Validates a [`v1::DocumentVersion`] (`epoch >= 1`, `position >= 1`).
pub fn validate_document_version(
    version: &v1::DocumentVersion,
    field: &'static str,
) -> Result<(), ProtoError> {
    if version.epoch == 0 || version.position == 0 {
        return Err(ProtoError::InvalidField {
            field,
            reason: "document version epoch and position must both be >= 1".to_owned(),
        });
    }
    Ok(())
}

/// Validates that `bytes` is non-empty, within `max_bytes`, and valid UTF-8.
pub fn validate_utf8_json_bytes(
    field: &'static str,
    bytes: &[u8],
    max_bytes: usize,
) -> Result<(), ProtoError> {
    if bytes.is_empty() {
        return Err(ProtoError::MissingField { field });
    }
    if bytes.len() > max_bytes {
        return Err(ProtoError::PayloadTooLarge {
            field,
            size: bytes.len(),
            limit: max_bytes,
        });
    }
    std::str::from_utf8(bytes).map_err(|e| ProtoError::InvalidField {
        field,
        reason: format!("invalid UTF-8 JSON bytes: {e}"),
    })?;
    Ok(())
}

/// Validates an RFC 6901 JSON Pointer (`""` or leading `'/'` with valid `~0`/`~1` escapes).
pub fn validate_json_pointer(field: &'static str, ptr: &str) -> Result<(), ProtoError> {
    if ptr.len() > MAX_JSON_POINTER_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field,
            size: ptr.len(),
            limit: MAX_JSON_POINTER_BYTES,
        });
    }
    if ptr.is_empty() {
        return Ok(());
    }
    if !ptr.starts_with('/') {
        return Err(ProtoError::InvalidField {
            field,
            reason: "non-empty RFC 6901 JSON pointer must start with '/'".to_owned(),
        });
    }
    let bytes = ptr.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'~' {
            match bytes.get(i + 1) {
                Some(b'0' | b'1') => i += 2,
                _ => {
                    return Err(ProtoError::InvalidField {
                        field,
                        reason: "invalid '~' escape in RFC 6901 JSON pointer (expected ~0 or ~1)"
                            .to_owned(),
                    });
                }
            }
        } else {
            i += 1;
        }
    }
    Ok(())
}

pub(crate) fn validate_idempotency_key(key: &str) -> Result<(), ProtoError> {
    if key.is_empty() {
        return Ok(());
    }
    if key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "idempotency_key",
            size: key.len(),
            limit: MAX_IDEMPOTENCY_KEY_BYTES,
        });
    }
    if key.chars().any(char::is_control) {
        return Err(ProtoError::InvalidField {
            field: "idempotency_key",
            reason: "idempotency_key must not contain control characters".to_owned(),
        });
    }
    Ok(())
}

pub(crate) fn validate_read_consistency(raw: i32) -> Result<v1::ReadConsistency, ProtoError> {
    v1::ReadConsistency::try_from(raw).map_err(|_| ProtoError::InvalidField {
        field: "consistency",
        reason: format!("unknown ReadConsistency enum value {raw}"),
    })
}
