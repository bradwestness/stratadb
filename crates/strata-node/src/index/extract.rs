//! Deterministic index key extraction from source tuple keys and UTF-8 JSON documents.

use bytes::Bytes;
use serde_json::Value as JsonValue;
use strata_keys::{KeyElement, KeyTuple, decode_tuple, encode_tuple};
use uuid::Uuid;

use crate::catalog::{IndexDef, IndexScope, KeyLevelKind, KeyspaceSchema};
use crate::doc::{ScanComponent, ScanPattern};

use super::IndexError;

/// Parsed index key level extraction expression (`$key.<name>`, `key[<i>]`, or `$.a.b`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceExpr {
    KeyByName(String),
    KeyByIndex(usize),
    DocPath(Vec<String>),
}

/// Prefix of the disjoint internal marker placed after `group_depth` in local index keys.
pub const LOCAL_INDEX_MARKER_PREFIX: &str = "\x01idx:";

/// Disjoint internal level marker placed immediately after the `group_depth` prefix in local
/// index keys so local index entries share the source document's transaction group without
/// colliding with user document keys.
#[must_use]
pub fn local_index_marker(index_name: &str) -> KeyElement {
    KeyElement::String(format!("{LOCAL_INDEX_MARKER_PREFIX}{index_name}"))
}

/// Returns `true` when `tuple` contains an internal local secondary index marker component.
#[must_use]
pub fn tuple_is_local_index_key(tuple: &KeyTuple) -> bool {
    tuple.0.iter().any(|elem| {
        matches!(
            elem,
            KeyElement::String(s) if s.starts_with(LOCAL_INDEX_MARKER_PREFIX)
        )
    })
}

/// Returns `true` when raw encoded tuple key `encoded_key` belongs to a local secondary index.
#[must_use]
pub fn is_local_index_key(encoded_key: &[u8]) -> bool {
    encoded_key
        .windows(LOCAL_INDEX_MARKER_PREFIX.len())
        .any(|w| w == LOCAL_INDEX_MARKER_PREFIX.as_bytes())
        && decode_tuple(encoded_key).is_ok_and(|t| tuple_is_local_index_key(&t))
}

/// Parses an index `source_expr` (`$key.<name>`, `key[<i>]`, or `$.path.to.field`).
pub fn parse_source_expr(expr: &str) -> Result<SourceExpr, IndexError> {
    let trimmed = expr.trim();
    if let Some(name) = trimmed.strip_prefix("$key.") {
        if !name.is_empty() && !name.contains('.') {
            return Ok(SourceExpr::KeyByName(name.to_owned()));
        }
    } else if let Some(inner) = trimmed
        .strip_prefix("key[")
        .and_then(|s| s.strip_suffix(']'))
    {
        if let Ok(idx) = inner.parse::<usize>() {
            return Ok(SourceExpr::KeyByIndex(idx));
        }
    } else if let Some(rest) = trimmed.strip_prefix("$.") {
        let segs: Vec<String> = rest.split('.').map(ToOwned::to_owned).collect();
        if !segs.is_empty() && segs.iter().all(|s| !s.is_empty()) {
            return Ok(SourceExpr::DocPath(segs));
        }
    }
    Err(IndexError::InvalidSourceExpr {
        expr: expr.to_owned(),
        reason: "expected $key.<name>, key[<i>], or $.field.path".to_owned(),
    })
}

/// Extracts and encodes the ordered secondary index key for one `(source_key, doc_json)` pair.
///
/// Returns `Ok(None)` under sparse-index semantics when any indexed document field is missing,
/// `null`, or incompatible with the declared [`KeyLevelKind`].
pub fn extract_index_key(
    schema: &KeyspaceSchema,
    index: &IndexDef,
    source_key: &[u8],
    doc_json: &[u8],
) -> Result<Option<Bytes>, IndexError> {
    let source_tuple = decode_tuple(source_key)?;
    let doc: JsonValue = serde_json::from_slice(doc_json)?;

    let mut extracted = Vec::with_capacity(index.key_levels.len() + 2);
    for lvl in &index.key_levels {
        let expr = parse_source_expr(&lvl.source_expr)?;
        let Some(elem) = extract_element(schema, &source_tuple, &doc, &expr, lvl.level_type) else {
            return Ok(None);
        };
        extracted.push(elem);
    }

    let final_elems = match index.scope {
        IndexScope::Local => {
            let depth = schema.group_depth as usize;
            let mut elems = Vec::with_capacity(extracted.len() + 2);
            elems.extend(extracted.iter().take(depth).cloned());
            elems.push(local_index_marker(&index.name));
            elems.extend(extracted.into_iter().skip(depth));
            elems.push(KeyElement::Bytes(Bytes::copy_from_slice(source_key)));
            elems
        }
        IndexScope::Global => {
            extracted.push(KeyElement::Bytes(Bytes::copy_from_slice(source_key)));
            extracted
        }
    };
    Ok(Some(encode_tuple(&final_elems)?))
}

/// Extracts the trailing raw encoded source document key from an encoded secondary index key.
pub fn extract_source_key_from_index_key(encoded_index_key: &[u8]) -> Result<Bytes, IndexError> {
    let tuple = decode_tuple(encoded_index_key)?;
    match tuple.0.last() {
        Some(KeyElement::Bytes(raw)) => Ok(raw.clone()),
        _ => Err(IndexError::MalformedEntry(
            "index key missing trailing source key bytes".to_owned(),
        )),
    }
}

/// Builds a [`ScanPattern`] over a local index within `group_prefix`, matching `suffix` levels
/// after the group prefix and leaving the trailing primary-key tie-breaker wildcarded.
#[must_use]
pub fn build_local_index_scan_pattern(
    index_name: &str,
    group_prefix: &[KeyElement],
    suffix: &[ScanComponent],
) -> ScanPattern {
    let mut components = Vec::with_capacity(group_prefix.len() + 1 + suffix.len());
    for elem in group_prefix {
        components.push(ScanComponent::Exact(elem.clone()));
    }
    components.push(ScanComponent::Exact(local_index_marker(index_name)));
    components.extend_from_slice(suffix);
    ScanPattern { components }
}

/// Builds a [`ScanPattern`] over a global index keyspace from caller index-level matchers.
#[must_use]
pub fn build_global_index_scan_pattern(levels: &[ScanComponent]) -> ScanPattern {
    ScanPattern {
        components: levels.to_vec(),
    }
}

fn extract_element(
    schema: &KeyspaceSchema,
    source_tuple: &KeyTuple,
    doc: &JsonValue,
    expr: &SourceExpr,
    expected_kind: KeyLevelKind,
) -> Option<KeyElement> {
    match expr {
        SourceExpr::KeyByName(name) => {
            let pos = schema.key_levels.iter().position(|l| l.name == *name)?;
            coerce_key_element(source_tuple.0.get(pos)?, expected_kind)
        }
        SourceExpr::KeyByIndex(idx) => coerce_key_element(source_tuple.0.get(*idx)?, expected_kind),
        SourceExpr::DocPath(path) => {
            let mut cur = doc;
            for seg in path {
                cur = cur.as_object()?.get(seg)?;
            }
            json_to_key_element(cur, expected_kind)
        }
    }
}

fn coerce_key_element(elem: &KeyElement, kind: KeyLevelKind) -> Option<KeyElement> {
    match (kind, elem) {
        (KeyLevelKind::String, KeyElement::String(s)) => Some(KeyElement::String(s.clone())),
        (KeyLevelKind::Int64, KeyElement::Int64(v)) => Some(KeyElement::Int64(*v)),
        (KeyLevelKind::Uint64, KeyElement::Uint64(v)) => Some(KeyElement::Uint64(*v)),
        (KeyLevelKind::Uint64, KeyElement::Int64(v)) => {
            u64::try_from(*v).ok().map(KeyElement::Uint64)
        }
        (KeyLevelKind::Float64, KeyElement::Float64(v)) => Some(KeyElement::Float64(*v)),
        (KeyLevelKind::Bool, KeyElement::Bool(v)) => Some(KeyElement::Bool(*v)),
        (KeyLevelKind::Bytes, KeyElement::Bytes(b)) => Some(KeyElement::Bytes(b.clone())),
        (KeyLevelKind::Uuid, KeyElement::Uuid(u)) => Some(KeyElement::Uuid(*u)),
        (KeyLevelKind::Timestamp, KeyElement::Timestamp(t) | KeyElement::Int64(t)) => {
            Some(KeyElement::Timestamp(*t))
        }
        _ => None,
    }
}

fn json_to_key_element(val: &JsonValue, kind: KeyLevelKind) -> Option<KeyElement> {
    if val.is_null() {
        return None;
    }
    match kind {
        KeyLevelKind::String => val.as_str().map(|s| KeyElement::String(s.to_owned())),
        KeyLevelKind::Int64 => val.as_i64().map(KeyElement::Int64),
        KeyLevelKind::Uint64 => val.as_u64().map(KeyElement::Uint64),
        KeyLevelKind::Float64 => val
            .as_f64()
            .filter(|f| f.is_finite())
            .map(KeyElement::Float64),
        KeyLevelKind::Bool => val.as_bool().map(KeyElement::Bool),
        KeyLevelKind::Bytes => val
            .as_str()
            .map(|s| KeyElement::Bytes(Bytes::copy_from_slice(s.as_bytes()))),
        KeyLevelKind::Uuid => val
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok())
            .map(KeyElement::Uuid),
        KeyLevelKind::Timestamp => val.as_i64().map(KeyElement::Timestamp),
    }
}
