//! JSON request-parameter parsers for `KeyPattern` (exact/wildcard/`KeyRange`),
//! `ReadConsistency`, and `Durability` used by the HTTP-JSON gateway.

use serde_json::{Map, Value};
use strata_proto::v1;
use tonic::Status;

use super::codec::json_to_key_val;

pub(super) fn parse_pattern(val: Option<&Value>) -> Result<v1::KeyPattern, Status> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Ok(v1::KeyPattern::default());
    };
    let mut components = Vec::with_capacity(arr.len());
    for elem in arr {
        let matcher = if elem.as_str() == Some("*") {
            v1::key_component_matcher::Matcher::Any(true)
        } else if let Some(range) = try_parse_key_range(elem)? {
            v1::key_component_matcher::Matcher::Range(range)
        } else {
            v1::key_component_matcher::Matcher::Exact(json_to_key_val(elem)?)
        };
        components.push(v1::KeyComponentMatcher {
            matcher: Some(matcher),
        });
    }
    Ok(v1::KeyPattern { components })
}

fn try_parse_key_range(elem: &Value) -> Result<Option<v1::KeyRange>, Status> {
    let Some(obj) = elem.as_object() else {
        return Ok(None);
    };
    if let Some(inner) = obj.get("range").and_then(Value::as_object) {
        return parse_explicit_key_range(inner).map(Some);
    }
    parse_shorthand_key_range(obj)
}

fn parse_opt_bool(obj: &Map<String, Value>, key: &str, default: bool) -> Result<bool, Status> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(Status::invalid_argument(format!(
            "field {key:?} must be a boolean"
        ))),
    }
}

fn parse_explicit_key_range(inner: &Map<String, Value>) -> Result<v1::KeyRange, Status> {
    let start = inner
        .get("start")
        .filter(|v| !v.is_null())
        .map(json_to_key_val)
        .transpose()?;
    let end = inner
        .get("end")
        .filter(|v| !v.is_null())
        .map(json_to_key_val)
        .transpose()?;
    Ok(v1::KeyRange {
        start,
        start_inclusive: parse_opt_bool(inner, "start_inclusive", true)?,
        end,
        end_inclusive: parse_opt_bool(inner, "end_inclusive", false)?,
    })
}

fn parse_shorthand_key_range(obj: &Map<String, Value>) -> Result<Option<v1::KeyRange>, Status> {
    if !["gte", "gt", "lte", "lt"]
        .iter()
        .any(|k| obj.contains_key(*k))
    {
        return Ok(None);
    }
    let (start, start_inclusive) = parse_bound_pair(obj, "gte", "gt", true)?;
    let (end, end_inclusive) = parse_bound_pair(obj, "lte", "lt", false)?;
    Ok(Some(v1::KeyRange {
        start,
        start_inclusive,
        end,
        end_inclusive,
    }))
}

fn parse_bound_pair(
    obj: &Map<String, Value>,
    inc_key: &str,
    exc_key: &str,
    default_inc: bool,
) -> Result<(Option<v1::KeyValue>, bool), Status> {
    let inc = obj.get(inc_key).filter(|v| !v.is_null());
    let exc = obj.get(exc_key).filter(|v| !v.is_null());
    if inc.is_some() && exc.is_some() {
        return Err(Status::invalid_argument(format!(
            "conflicting range bounds: cannot specify both {inc_key:?} and {exc_key:?}"
        )));
    }
    if let Some(v) = inc {
        Ok((Some(json_to_key_val(v)?), true))
    } else if let Some(v) = exc {
        Ok((Some(json_to_key_val(v)?), false))
    } else {
        Ok((None, default_inc))
    }
}

pub(super) fn parse_consistency(val: Option<&Value>) -> Result<i32, Status> {
    match val {
        None | Some(Value::Null) => Ok(v1::ReadConsistency::Unspecified as i32),
        Some(Value::String(s)) => match s.as_str() {
            "" | "unspecified" | "UNSPECIFIED" | "READ_CONSISTENCY_UNSPECIFIED" => {
                Ok(v1::ReadConsistency::Unspecified as i32)
            }
            "linearizable"
            | "LINEARIZABLE"
            | "READ_CONSISTENCY_LINEARIZABLE"
            | "owner"
            | "OWNER" => Ok(v1::ReadConsistency::Linearizable as i32),
            "eventual" | "EVENTUAL" | "READ_CONSISTENCY_EVENTUAL" => {
                Ok(v1::ReadConsistency::Eventual as i32)
            }
            other => Err(Status::invalid_argument(format!(
                "invalid consistency value {other:?}"
            ))),
        },
        Some(Value::Number(n)) => match n.as_i64() {
            Some(0) => Ok(v1::ReadConsistency::Unspecified as i32),
            Some(1) => Ok(v1::ReadConsistency::Linearizable as i32),
            Some(2) => Ok(v1::ReadConsistency::Eventual as i32),
            _ => Err(Status::invalid_argument(format!(
                "invalid consistency enum {n}"
            ))),
        },
        Some(_) => Err(Status::invalid_argument(
            "consistency must be a string or integer",
        )),
    }
}

pub(super) fn parse_durability(val: Option<&Value>) -> Result<i32, Status> {
    match val {
        None | Some(Value::Null) => Ok(v1::Durability::Unspecified as i32),
        Some(Value::String(s)) => match s.as_str() {
            "" | "unspecified" | "UNSPECIFIED" | "DURABILITY_UNSPECIFIED" => {
                Ok(v1::Durability::Unspecified as i32)
            }
            "replicated" | "REPLICATED" | "DURABILITY_REPLICATED" => {
                Ok(v1::Durability::Replicated as i32)
            }
            "archived" | "ARCHIVED" | "DURABILITY_ARCHIVED" => Ok(v1::Durability::Archived as i32),
            other => Err(Status::invalid_argument(format!(
                "invalid durability value {other:?}"
            ))),
        },
        Some(Value::Number(n)) => match n.as_i64() {
            Some(0) => Ok(v1::Durability::Unspecified as i32),
            Some(1) => Ok(v1::Durability::Replicated as i32),
            Some(2) => Ok(v1::Durability::Archived as i32),
            _ => Err(Status::invalid_argument(format!(
                "invalid durability enum {n}"
            ))),
        },
        Some(_) => Err(Status::invalid_argument(
            "durability must be a string or integer",
        )),
    }
}
