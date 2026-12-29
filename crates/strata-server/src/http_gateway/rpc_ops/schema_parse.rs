//! Strict JSON-to-proto parsers for HTTP gateway schema and operator admin RPCs.

use std::collections::HashMap;

use serde_json::Value;
use strata_proto::v1;
use tonic::Status;

use crate::http_gateway::codec::parse_ks_ref;

pub(super) fn opt_str_field<'a>(body: &'a Value, key: &str) -> Result<Option<&'a str>, Status> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(Status::invalid_argument(format!(
            "field {key:?} must be a string"
        ))),
    }
}

pub(super) fn str_field(body: &Value, key: &str) -> Result<String, Status> {
    Ok(opt_str_field(body, key)?.unwrap_or("").to_owned())
}

pub(super) fn opt_bool_field(body: &Value, key: &str) -> Result<Option<bool>, Status> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(Status::invalid_argument(format!(
            "field {key:?} must be a boolean"
        ))),
    }
}

pub(super) fn opt_u64_field(body: &Value, key: &str) -> Result<Option<u64>, Status> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| Status::invalid_argument(format!("field {key:?} must be a u64"))),
    }
}

pub(super) fn opt_u32_field(body: &Value, key: &str) -> Result<Option<u32>, Status> {
    let Some(n) = opt_u64_field(body, key)? else {
        return Ok(None);
    };
    u32::try_from(n)
        .map(Some)
        .map_err(|_| Status::invalid_argument(format!("field {key:?} exceeds u32::MAX")))
}

pub(super) fn parse_string_list(val: Option<&Value>, field: &str) -> Result<Vec<String>, Status> {
    match val {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(arr)) => arr
            .iter()
            .map(|v| {
                v.as_str().map(str::to_owned).ok_or_else(|| {
                    Status::invalid_argument(format!("{field} entries must be strings"))
                })
            })
            .collect(),
        Some(_) => Err(Status::invalid_argument(format!(
            "field {field:?} must be an array of strings"
        ))),
    }
}

pub(super) fn parse_expected_schema_versions(
    val: Option<&Value>,
) -> Result<HashMap<String, u64>, Status> {
    match val {
        None | Some(Value::Null) => Ok(HashMap::new()),
        Some(Value::Object(obj)) => {
            let mut out = HashMap::with_capacity(obj.len());
            for (k, v) in obj {
                let ver = v.as_u64().ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "expected_schema_versions[{k:?}] must be an unsigned integer"
                    ))
                })?;
                out.insert(k.clone(), ver);
            }
            Ok(out)
        }
        Some(_) => Err(Status::invalid_argument(
            "expected_schema_versions must be an object mapping keyspace -> u64",
        )),
    }
}

pub(super) fn parse_keyspace_specs_list(
    val: Option<&Value>,
) -> Result<Vec<v1::KeyspaceSpec>, Status> {
    match val {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(arr)) => arr.iter().map(parse_keyspace_spec).collect(),
        Some(_) => Err(Status::invalid_argument(
            "field \"keyspaces\" must be an array of keyspace specs",
        )),
    }
}

pub(super) fn parse_keyspace_spec(v: &Value) -> Result<v1::KeyspaceSpec, Status> {
    if !v.is_object() {
        return Err(Status::invalid_argument("keyspace spec must be an object"));
    }
    let ks_ref = if v.get("keyspace").is_some_and(Value::is_object) {
        parse_ks_ref(v)
    } else {
        v1::KeyspaceRef {
            namespace: opt_str_field(v, "namespace")?
                .filter(|s| !s.is_empty())
                .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE)
                .to_owned(),
            keyspace: str_field(v, "keyspace")?,
        }
    };
    Ok(v1::KeyspaceSpec {
        keyspace: Some(ks_ref),
        tier_profile: parse_tier_profile(v.get("tier_profile"))?,
        key_levels: parse_key_levels(v.get("key_levels"))?,
        group_depth: opt_u32_field(v, "group_depth")?.unwrap_or(0),
        max_group_bytes: opt_u64_field(v, "max_group_bytes")?,
        feed_images: parse_feed_images(v.get("feed_images"))?,
        default_ttl_seconds: opt_u64_field(v, "default_ttl_seconds")?,
        indexes: parse_indexes(v.get("indexes"))?,
    })
}

fn parse_key_levels(val: Option<&Value>) -> Result<Vec<v1::KeyLevelSpec>, Status> {
    match val {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(arr)) => arr
            .iter()
            .map(|l| {
                if !l.is_object() {
                    return Err(Status::invalid_argument(
                        "key_level entry must be an object",
                    ));
                }
                Ok(v1::KeyLevelSpec {
                    name: str_field(l, "name")?,
                    level_type: parse_level_type(l.get("level_type"))?,
                })
            })
            .collect(),
        Some(_) => Err(Status::invalid_argument(
            "field \"key_levels\" must be an array",
        )),
    }
}

fn parse_indexes(val: Option<&Value>) -> Result<Vec<v1::IndexSpec>, Status> {
    let arr = match val {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(a)) => a,
        Some(_) => {
            return Err(Status::invalid_argument(
                "field \"indexes\" must be an array",
            ));
        }
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if !item.is_object() {
            return Err(Status::invalid_argument("index spec must be an object"));
        }
        out.push(v1::IndexSpec {
            name: str_field(item, "name")?,
            scope: parse_index_scope(item.get("scope"))?,
            key_levels: parse_index_key_levels(item.get("key_levels"))?,
            state: parse_index_state(item.get("state"))?,
        });
    }
    Ok(out)
}

fn parse_index_key_levels(val: Option<&Value>) -> Result<Vec<v1::IndexKeyLevelSpec>, Status> {
    match val {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(a)) => a
            .iter()
            .map(|kl| {
                if !kl.is_object() {
                    return Err(Status::invalid_argument(
                        "index key_level entry must be an object",
                    ));
                }
                Ok(v1::IndexKeyLevelSpec {
                    name: str_field(kl, "name")?,
                    level_type: parse_level_type(kl.get("level_type"))?,
                    source_expr: str_field(kl, "source_expr")?,
                })
            })
            .collect(),
        Some(_) => Err(Status::invalid_argument(
            "index \"key_levels\" must be an array",
        )),
    }
}

fn parse_index_scope(val: Option<&Value>) -> Result<i32, Status> {
    match val {
        None | Some(Value::Null) => Ok(v1::IndexScope::Local as i32),
        Some(Value::String(s)) => match s.as_str() {
            "global" | "GLOBAL" | "INDEX_SCOPE_GLOBAL" => Ok(v1::IndexScope::Global as i32),
            "local" | "LOCAL" | "INDEX_SCOPE_LOCAL" => Ok(v1::IndexScope::Local as i32),
            _ => Err(Status::invalid_argument(format!(
                "unknown index scope {s:?}"
            ))),
        },
        Some(v) => parse_proto_enum_i32(v, "scope", |n| v1::IndexScope::try_from(n).is_ok()),
    }
}

fn parse_index_state(val: Option<&Value>) -> Result<i32, Status> {
    match val {
        None | Some(Value::Null) => Ok(v1::IndexState::Building as i32),
        Some(Value::String(s)) => match s.as_str() {
            "building" | "BUILDING" | "INDEX_STATE_BUILDING" => Ok(v1::IndexState::Building as i32),
            "active" | "ACTIVE" | "INDEX_STATE_ACTIVE" => Ok(v1::IndexState::Active as i32),
            "dropping" | "DROPPING" | "INDEX_STATE_DROPPING" => Ok(v1::IndexState::Dropping as i32),
            _ => Err(Status::invalid_argument(format!(
                "unknown index state {s:?}"
            ))),
        },
        Some(v) => parse_proto_enum_i32(v, "state", |n| v1::IndexState::try_from(n).is_ok()),
    }
}

fn parse_tier_profile(val: Option<&Value>) -> Result<i32, Status> {
    match val {
        None | Some(Value::Null) => Ok(v1::TierProfile::Full as i32),
        Some(Value::String(s)) => match s.as_str() {
            "full" | "FULL" | "TIER_PROFILE_FULL" => Ok(v1::TierProfile::Full as i32),
            "object" | "OBJECT" | "TIER_PROFILE_OBJECT" => Ok(v1::TierProfile::Object as i32),
            "memory-object" | "MEMORY_OBJECT" | "TIER_PROFILE_MEMORY_OBJECT" => {
                Ok(v1::TierProfile::MemoryObject as i32)
            }
            _ => Err(Status::invalid_argument(format!(
                "unknown tier_profile {s:?}"
            ))),
        },
        Some(v) => {
            parse_proto_enum_i32(v, "tier_profile", |n| v1::TierProfile::try_from(n).is_ok())
        }
    }
}

fn parse_feed_images(val: Option<&Value>) -> Result<i32, Status> {
    match val {
        None | Some(Value::Null) => Ok(v1::FeedImageMode::NewAndOld as i32),
        Some(Value::String(s)) => match s.as_str() {
            "new" | "NEW" | "new_only" | "new-only" | "NEW_ONLY" | "FEED_IMAGE_MODE_NEW_ONLY" => {
                Ok(v1::FeedImageMode::NewOnly as i32)
            }
            "new_and_old" | "new-and-old" | "NEW_AND_OLD" | "FEED_IMAGE_MODE_NEW_AND_OLD" => {
                Ok(v1::FeedImageMode::NewAndOld as i32)
            }
            _ => Err(Status::invalid_argument(format!(
                "unknown feed_images {s:?}"
            ))),
        },
        Some(v) => {
            parse_proto_enum_i32(v, "feed_images", |n| v1::FeedImageMode::try_from(n).is_ok())
        }
    }
}

fn parse_level_type(val: Option<&Value>) -> Result<i32, Status> {
    match val {
        None | Some(Value::Null) => Ok(v1::KeyLevelType::String as i32),
        Some(Value::String(s)) => match s.as_str() {
            "string" | "STRING" | "KEY_LEVEL_TYPE_STRING" => Ok(v1::KeyLevelType::String as i32),
            "int64" | "INT64" | "KEY_LEVEL_TYPE_INT64" => Ok(v1::KeyLevelType::Int64 as i32),
            "uint64" | "UINT64" | "KEY_LEVEL_TYPE_UINT64" => Ok(v1::KeyLevelType::Uint64 as i32),
            "float64" | "FLOAT64" | "KEY_LEVEL_TYPE_FLOAT64" => {
                Ok(v1::KeyLevelType::Float64 as i32)
            }
            "bool" | "BOOL" | "KEY_LEVEL_TYPE_BOOL" => Ok(v1::KeyLevelType::Bool as i32),
            "bytes" | "BYTES" | "KEY_LEVEL_TYPE_BYTES" => Ok(v1::KeyLevelType::Bytes as i32),
            "uuid" | "UUID" | "KEY_LEVEL_TYPE_UUID" => Ok(v1::KeyLevelType::Uuid as i32),
            "timestamp" | "TIMESTAMP" | "KEY_LEVEL_TYPE_TIMESTAMP" => {
                Ok(v1::KeyLevelType::Timestamp as i32)
            }
            _ => Err(Status::invalid_argument(format!(
                "unknown level_type {s:?}"
            ))),
        },
        Some(v) => parse_proto_enum_i32(v, "level_type", |n| v1::KeyLevelType::try_from(n).is_ok()),
    }
}

fn parse_proto_enum_i32(
    val: &Value,
    field: &str,
    valid: impl FnOnce(i32) -> bool,
) -> Result<i32, Status> {
    let n = val
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .ok_or_else(|| Status::invalid_argument(format!("invalid {field} value: {val}")))?;
    if !valid(n) {
        return Err(Status::invalid_argument(format!(
            "unknown {field} enum value {n}"
        )));
    }
    Ok(n)
}
