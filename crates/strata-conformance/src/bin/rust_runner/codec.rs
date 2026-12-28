//! JSON <-> `strata_keys` / `strata_client` value codecs for the Rust conformance runner.

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use serde_json::Value;
use strata_conformance::protocol::RunnerResponse;
use strata_keys::{KeyElement, KeyPattern, PatternElem};
use stratadb_client::{ClientError, DocVersion, PatchOp};
use uuid::Uuid;

pub(crate) fn parse_typed_element(item: &Value) -> Result<KeyElement> {
    let ty = item
        .get("type")
        .and_then(Value::as_str)
        .context("missing type")?;
    let val = item.get("value");
    match ty {
        "null" => Ok(KeyElement::Null),
        "bool" => parse_bool_element(val),
        "string" => parse_string_element(val),
        "bytes" => parse_bytes_element(val),
        "int64" | "timestamp" | "uint64" | "float64" => parse_numeric_element(ty, val),
        "uuid" => parse_uuid_element(val),
        other => bail!("unknown key element type '{other}'"),
    }
}

fn parse_bool_element(val: Option<&Value>) -> Result<KeyElement> {
    Ok(KeyElement::Bool(
        val.and_then(Value::as_bool).context("missing bool value")?,
    ))
}

fn parse_string_element(val: Option<&Value>) -> Result<KeyElement> {
    Ok(KeyElement::String(
        val.and_then(Value::as_str)
            .context("missing string value")?
            .to_owned(),
    ))
}

fn parse_numeric_element(ty: &str, val: Option<&Value>) -> Result<KeyElement> {
    match ty {
        "int64" => Ok(KeyElement::Int64(parse_i64_value(val)?)),
        "timestamp" => Ok(KeyElement::Timestamp(parse_i64_value(val)?)),
        "uint64" => Ok(KeyElement::Uint64(parse_u64_value(val)?)),
        _ => parse_f64_element(val),
    }
}

fn parse_bytes_element(val: Option<&Value>) -> Result<KeyElement> {
    let hex = val
        .and_then(Value::as_str)
        .context("missing hex bytes value")?;
    Ok(KeyElement::Bytes(Bytes::from(hex_decode(hex)?)))
}

fn parse_uuid_element(val: Option<&Value>) -> Result<KeyElement> {
    let s = val.and_then(Value::as_str).context("missing uuid string")?;
    Ok(KeyElement::Uuid(Uuid::parse_str(s)?))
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

fn parse_f64_element(val: Option<&Value>) -> Result<KeyElement> {
    match val {
        Some(Value::String(s)) if s.eq_ignore_ascii_case("NaN") => {
            Ok(KeyElement::Float64(f64::NAN))
        }
        Some(Value::Number(n)) => Ok(KeyElement::Float64(n.as_f64().context("bad f64")?)),
        _ => bail!("invalid f64 value"),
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
        ClientError::DocumentNotFound { .. } | ClientError::KeyspaceNotFound { .. } => {
            ("NotFound", false)
        }
        ClientError::VersionConflict { .. } => ("VersionConflict", false),
        ClientError::ConditionFailed { .. } => ("ConditionFailed", false),
        ClientError::PatchFailed { .. } => ("PatchFailed", false),
        ClientError::IdempotencyConflict { .. } => ("IdempotencyConflict", false),
        ClientError::LimitExceeded { .. } => ("LimitExceeded", false),
        ClientError::InvalidRequest { .. } => ("InvalidArgument", false),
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
