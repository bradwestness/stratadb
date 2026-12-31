//! JSON <-> `strata_keys` / `stratadb_client` value codecs for the Rust conformance runner.

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use serde_json::{Value, json};
use strata_conformance::protocol::RunnerResponse;
use strata_keys::{KeyElement, KeyPattern, PatternElem};
use stratadb_client::{
    AesGcmFieldEncryptor, ClientError, ClientFeedImageMode, ClientKeyLevelKind, ClientTierProfile,
    DocVersion, Document, EncryptedFieldEnvelope, KeyLevelSpec, KeyspaceRef, KeyspaceSpec, PatchOp,
};
use uuid::Uuid;

pub(crate) fn parse_keyspace_override(args: &Value, default_ks: &KeyspaceRef) -> KeyspaceRef {
    let Some(obj) = args.get("keyspace").and_then(Value::as_object) else {
        return default_ks.clone();
    };
    let ns = obj
        .get("namespace")
        .and_then(Value::as_str)
        .unwrap_or(&default_ks.namespace);
    let ks = obj
        .get("keyspace")
        .and_then(Value::as_str)
        .unwrap_or(&default_ks.keyspace);
    KeyspaceRef::new(ns, ks)
}

pub(crate) fn parse_keyspace_spec(args: &Value, default_ks: &KeyspaceRef) -> Result<KeyspaceSpec> {
    let spec = args.get("spec").context("missing spec object")?;
    let ks = parse_keyspace_override(spec, default_ks);
    let tier_profile = match spec
        .get("tier_profile")
        .and_then(Value::as_str)
        .unwrap_or("full")
    {
        "object" | "OBJECT" => ClientTierProfile::Object,
        "memory_object" | "memory-object" | "MEMORY_OBJECT" => ClientTierProfile::MemoryObject,
        _ => ClientTierProfile::Full,
    };
    let key_levels = spec
        .get("key_levels")
        .and_then(Value::as_array)
        .map_or_default(|arr| {
            arr.iter()
                .map(|lvl| KeyLevelSpec {
                    name: lvl
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    level_type: parse_level_kind(
                        lvl.get("level_type")
                            .and_then(Value::as_str)
                            .unwrap_or("string"),
                    ),
                })
                .collect()
        });
    let group_depth =
        u32::try_from(spec.get("group_depth").and_then(Value::as_u64).unwrap_or(1)).unwrap_or(1);
    let feed_images = match spec.get("feed_images").and_then(Value::as_str) {
        Some("new_only" | "NEW_ONLY") => ClientFeedImageMode::NewOnly,
        _ => ClientFeedImageMode::NewAndOld,
    };
    Ok(KeyspaceSpec {
        keyspace: ks,
        tier_profile,
        key_levels,
        group_depth,
        feed_images,
        default_ttl_seconds: spec.get("default_ttl_seconds").and_then(Value::as_u64),
        indexes: Vec::new(),
        max_group_bytes: spec.get("max_group_bytes").and_then(Value::as_u64),
    })
}

fn parse_level_kind(raw: &str) -> ClientKeyLevelKind {
    match raw.to_ascii_lowercase().as_str() {
        "int64" | "int" => ClientKeyLevelKind::Int64,
        "uint64" => ClientKeyLevelKind::Uint64,
        "float64" => ClientKeyLevelKind::Float64,
        "bool" => ClientKeyLevelKind::Bool,
        "bytes" => ClientKeyLevelKind::Bytes,
        "uuid" => ClientKeyLevelKind::Uuid,
        "timestamp" => ClientKeyLevelKind::Timestamp,
        _ => ClientKeyLevelKind::String,
    }
}

pub(crate) fn doc_to_json(doc: &Document) -> Value {
    json!({
        "key": key_elems_to_json(&doc.key),
        "json": serde_json::from_slice::<Value>(&doc.json).unwrap_or(Value::Null),
        "version": { "epoch": doc.version.epoch, "position": doc.version.position }
    })
}

pub(crate) fn key_elems_to_json(elems: &[KeyElement]) -> Value {
    Value::Array(
        elems
            .iter()
            .map(|el| match el {
                KeyElement::Null => Value::Null,
                KeyElement::Bool(b) => Value::Bool(*b),
                KeyElement::Int64(i) | KeyElement::Timestamp(i) => json!(i),
                KeyElement::Uint64(u) => json!(u),
                KeyElement::Float64(f) => json!(f),
                KeyElement::String(s) => Value::String(s.clone()),
                KeyElement::Uuid(u) => Value::String(u.to_string()),
                KeyElement::Bytes(b) => Value::String(strata_conformance::parity::hex_encode(b)),
            })
            .collect(),
    )
}

pub(crate) fn parse_typed_element(item: &Value) -> Result<KeyElement> {
    let ty = item
        .get("type")
        .and_then(Value::as_str)
        .context("missing type")?;
    let val = item.get("value");
    match ty {
        "null" => Ok(KeyElement::Null),
        "bool" => Ok(KeyElement::Bool(
            val.and_then(Value::as_bool).context("missing bool value")?,
        )),
        "string" => Ok(KeyElement::String(
            val.and_then(Value::as_str)
                .context("missing string value")?
                .to_owned(),
        )),
        "bytes" => {
            let hex = val
                .and_then(Value::as_str)
                .context("missing hex bytes value")?;
            Ok(KeyElement::Bytes(Bytes::from(hex_decode(hex)?)))
        }
        "int64" | "timestamp" | "uint64" | "float64" => parse_numeric_element(ty, val),
        "uuid" => {
            let s = val.and_then(Value::as_str).context("missing uuid string")?;
            Ok(KeyElement::Uuid(Uuid::parse_str(s)?))
        }
        other => bail!("unknown key element type '{other}'"),
    }
}

fn parse_numeric_element(ty: &str, val: Option<&Value>) -> Result<KeyElement> {
    match ty {
        "int64" => Ok(KeyElement::Int64(parse_i64_value(val)?)),
        "timestamp" => Ok(KeyElement::Timestamp(parse_i64_value(val)?)),
        "uint64" => Ok(KeyElement::Uint64(parse_u64_value(val)?)),
        _ => match val {
            Some(Value::String(s)) if s.eq_ignore_ascii_case("NaN") => {
                Ok(KeyElement::Float64(f64::NAN))
            }
            Some(Value::Number(n)) => Ok(KeyElement::Float64(n.as_f64().context("bad f64")?)),
            _ => bail!("invalid f64 value"),
        },
    }
}

fn parse_i64_value(val: Option<&Value>) -> Result<i64> {
    match val {
        Some(Value::Number(n)) => n.as_i64().context("out-of-range i64"),
        Some(Value::String(s)) => Ok(s.parse::<i64>()?),
        _ => bail!("invalid i64 value"),
    }
}

fn parse_u64_value(val: Option<&Value>) -> Result<u64> {
    match val {
        Some(Value::Number(n)) => n.as_u64().context("out-of-range u64"),
        Some(Value::String(s)) => Ok(s.parse::<u64>()?),
        _ => bail!("invalid u64 value"),
    }
}

pub(crate) fn parse_simple_key(val: Option<&Value>) -> Result<Vec<KeyElement>> {
    let arr = val.and_then(Value::as_array).context("key must be array")?;
    let mut out = Vec::with_capacity(arr.len());
    for v in arr {
        match v {
            Value::String(s) => out.push(KeyElement::String(s.clone())),
            Value::Bool(b) => out.push(KeyElement::Bool(*b)),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    out.push(KeyElement::Int64(i));
                } else if let Some(f) = n.as_f64() {
                    out.push(KeyElement::Float64(f));
                }
            }
            _ => bail!("unsupported key element"),
        }
    }
    Ok(out)
}

pub(crate) fn parse_simple_pattern(val: Option<&Value>) -> KeyPattern {
    let Some(arr) = val.and_then(Value::as_array) else {
        return KeyPattern::default();
    };
    let elems = arr
        .iter()
        .map(|v| match v {
            Value::String(s) if s == "*" => PatternElem::Any,
            Value::String(s) => PatternElem::Eq(KeyElement::String(s.clone())),
            Value::Number(n) => PatternElem::Eq(KeyElement::Int64(n.as_i64().unwrap_or(0))),
            _ => PatternElem::Any,
        })
        .collect();
    KeyPattern(elems)
}

pub(crate) fn parse_opt_version(val: Option<&Value>) -> Option<DocVersion> {
    let obj = val?.as_object()?;
    Some(DocVersion {
        epoch: obj.get("epoch")?.as_u64()?,
        position: obj.get("position")?.as_u64()?,
    })
}

pub(crate) fn parse_patch_ops(val: Option<&Value>) -> Result<Vec<PatchOp>> {
    let arr = val.and_then(Value::as_array).context("ops must be array")?;
    let mut out = Vec::with_capacity(arr.len());
    for raw in arr {
        let op = raw.get("op").and_then(Value::as_str).unwrap_or("");
        let path = raw
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        match op {
            "set" => out.push(PatchOp::Set {
                path,
                json_value: Bytes::from(serde_json::to_vec(
                    raw.get("value").unwrap_or(&Value::Null),
                )?),
            }),
            "increment" => out.push(PatchOp::IncrementInt {
                path,
                delta: raw.get("delta").and_then(Value::as_i64).unwrap_or(0),
            }),
            "remove" => out.push(PatchOp::Remove { path }),
            other => bail!("unsupported patch op '{other}'"),
        }
    }
    Ok(out)
}

pub(crate) fn map_client_error(err: &ClientError, attempts: u32) -> RunnerResponse {
    let (kind, unknown) = match err {
        ClientError::DocumentNotFound { .. } => ("NotFound", false),
        ClientError::KeyspaceNotFound { .. } => ("KeyspaceNotFound", false),
        ClientError::KeyspaceDropped { .. } => ("KeyspaceDropped", false),
        ClientError::PositionExpired { .. } => ("PositionExpired", false),
        ClientError::VersionConflict { .. } => ("VersionConflict", false),
        ClientError::ConditionFailed { .. } => ("ConditionFailed", false),
        ClientError::PatchFailed { .. } => ("PatchFailed", false),
        ClientError::IdempotencyConflict { .. } => ("IdempotencyConflict", false),
        ClientError::LimitExceeded { .. } => ("LimitExceeded", false),
        ClientError::InvalidRequest { .. } | ClientError::IndexNotQueryable { .. } => {
            ("InvalidArgument", false)
        }
        ClientError::Timeout {
            outcome_unknown, ..
        } => ("Timeout", *outcome_unknown),
        ClientError::Unauthenticated { .. } => ("Unauthenticated", false),
        ClientError::PermissionDenied { .. } => ("PermissionDenied", false),
        _ => ("Internal", false),
    };
    RunnerResponse::failure(kind, kind, err.to_string(), unknown, attempts)
}

pub(crate) fn hex_decode(hex: &str) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        bail!("odd hex length");
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_bytes().as_chunks::<2>().0 {
        let s = std::str::from_utf8(pair)?;
        out.push(u8::from_str_radix(s, 16)?);
    }
    Ok(out)
}

pub(crate) fn handle_encrypt_field(args: &Value) -> RunnerResponse {
    let key_id = args.get("key_id").and_then(Value::as_str).unwrap_or("");
    let key_hex = args.get("key_hex").and_then(Value::as_str).unwrap_or("");
    let aad = args.get("aad").and_then(Value::as_str).unwrap_or("");
    let value = args.get("value").cloned().unwrap_or(Value::Null);
    let Ok(raw_key) = hex_decode(key_hex) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_HEX", "invalid key_hex", false, 1);
    };
    let enc = match AesGcmFieldEncryptor::new(key_id, &raw_key) {
        Ok(enc) => enc,
        Err(err) => return map_client_error(&err, 1),
    };
    match enc.encrypt_value(&value, aad) {
        Ok(envelope) => RunnerResponse::success(json!({ "envelope": envelope }), 1),
        Err(err) => map_client_error(&err, 1),
    }
}

pub(crate) fn handle_decrypt_field(args: &Value) -> RunnerResponse {
    let key_id = args.get("key_id").and_then(Value::as_str).unwrap_or("");
    let key_hex = args.get("key_hex").and_then(Value::as_str).unwrap_or("");
    let aad = args.get("aad").and_then(Value::as_str).unwrap_or("");
    let Ok(raw_key) = hex_decode(key_hex) else {
        return RunnerResponse::failure("InvalidArgument", "BAD_HEX", "invalid key_hex", false, 1);
    };
    let enc = match AesGcmFieldEncryptor::new(key_id, &raw_key) {
        Ok(enc) => enc,
        Err(err) => return map_client_error(&err, 1),
    };
    let envelope: EncryptedFieldEnvelope =
        match serde_json::from_value(args.get("envelope").cloned().unwrap_or(Value::Null)) {
            Ok(env) => env,
            Err(err) => {
                return RunnerResponse::failure(
                    "InvalidArgument",
                    "BAD_ENVELOPE",
                    err.to_string(),
                    false,
                    1,
                );
            }
        };
    match enc.decrypt_value(&envelope, aad) {
        Ok(value) => RunnerResponse::success(json!({ "value": value }), 1),
        Err(err) => map_client_error(&err, 1),
    }
}
