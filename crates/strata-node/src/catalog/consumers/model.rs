//! Consumer-group registry data types, object paths, and pure validation/expiry helpers.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use strata_substrate::ObjectPath;

use crate::catalog::{
    CatalogError, KeyLevelDef, KeyLevelKind, MAX_CATALOG_JSON_BYTES, is_internal_keyspace,
    parse_catalog_path, validate_keyspace_name, validate_segment,
};

/// Default idle TTL for automatic consumer-group cleanup (`7 days = 604,800 s`).
pub const DEFAULT_CONSUMER_GROUP_TTL_MS: u64 = 604_800_000;

/// Retention window for `.dropped` markers so `EnsureConsumer` reports `recreated = true` (`30 d`).
pub const CONSUMER_DROP_MARKER_TTL_MS: u64 = 30 * 86_400_000;

/// Active window (`10 min`) during which `DropConsumer(force = false)` refuses with `ConsumerInUse`.
pub const CONSUMER_ACTIVE_GUARD_MS: u64 = 10 * 60_000;

/// Minimum interval (`60 s`) between registry activity heartbeats (`specs/formats.md` §5).
pub const CONSUMER_ACTIVITY_THROTTLE_MS: u64 = 60_000;

/// Maximum distinct recent principals retained on a [`ConsumerRecord`].
pub const MAX_RECENT_PRINCIPALS: usize = 10;

/// Authoritative consumer-group registry record (`gen-{g}/consumers/{ns}/{ks}/{consumer}.json`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerRecord {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspace: String,
    pub consumer: String,
    pub created_by: String,
    #[serde(default)]
    pub recent_principals: Vec<String>,
    pub created_at_ms: u64,
    pub last_active_at_ms: u64,
    #[serde(default)]
    pub lag: u64,
    #[serde(default)]
    pub dead_letter_count: u64,
    #[serde(default)]
    pub dropping: bool,
}

/// 30-day drop marker (`gen-{g}/consumers/{ns}/{ks}/{consumer}.dropped`) detecting recreations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerDropMarker {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspace: String,
    pub consumer: String,
    pub dropped_at_ms: u64,
    pub expires_at_ms: u64,
}

/// Summary returned by [`super::list_consumers`] with computed idle-expiry metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerSummary {
    pub record: ConsumerRecord,
    pub drop_after_ms: Option<u64>,
    pub drop_pending: bool,
}

/// Inputs for [`super::ensure_consumer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnsureConsumerParams {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspace: String,
    pub consumer: String,
    pub principal: String,
    pub owner_node_id: String,
    pub replica_node_ids: Vec<String>,
}

/// Outcome returned by [`super::ensure_consumer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnsureConsumerOutcome {
    pub record: ConsumerRecord,
    pub lease_keyspace: String,
    pub deadletter_keyspace: String,
    pub created: bool,
    pub recreated: bool,
}

/// Outcome returned by [`super::drop_consumer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DropConsumerReport {
    pub dropped: bool,
    pub lease_keyspace: String,
    pub deadletter_keyspace: String,
}

/// Returns the internal lease keyspace name `{keyspace}.leases.{consumer}`.
#[must_use]
pub fn lease_keyspace_name(keyspace: &str, consumer: &str) -> String {
    format!("{keyspace}.leases.{consumer}")
}

/// Returns the internal dead-letter keyspace name `{keyspace}.deadletter.{consumer}`.
#[must_use]
pub fn deadletter_keyspace_name(keyspace: &str, consumer: &str) -> String {
    format!("{keyspace}.deadletter.{consumer}")
}

/// Returns `gen-{g}/consumers/{ns}/{ks}`.
pub fn consumers_prefix(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<ObjectPath, CatalogError> {
    validate_user_keyspace(namespace, keyspace)?;
    parse_catalog_path(format!("gen-{generation}/consumers/{namespace}/{keyspace}"))
}

/// Returns `gen-{g}/consumers/{ns}/{ks}/{consumer}.json`.
pub fn consumer_record_path(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer: &str,
) -> Result<ObjectPath, CatalogError> {
    validate_consumer_target(namespace, keyspace, consumer)?;
    parse_catalog_path(format!(
        "gen-{generation}/consumers/{namespace}/{keyspace}/{consumer}.json"
    ))
}

/// Returns `gen-{g}/consumers/{ns}/{ks}/{consumer}.dropped`.
pub fn consumer_drop_marker_path(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer: &str,
) -> Result<ObjectPath, CatalogError> {
    validate_consumer_target(namespace, keyspace, consumer)?;
    parse_catalog_path(format!(
        "gen-{generation}/consumers/{namespace}/{keyspace}/{consumer}.dropped"
    ))
}

pub(super) fn validate_user_keyspace(namespace: &str, keyspace: &str) -> Result<(), CatalogError> {
    if is_internal_keyspace(keyspace) {
        return Err(CatalogError::InvalidName(format!(
            "cannot register consumer group on internal keyspace {keyspace:?}"
        )));
    }
    validate_keyspace_name(namespace, keyspace)
}

pub(super) fn validate_consumer_target(
    namespace: &str,
    keyspace: &str,
    consumer: &str,
) -> Result<(), CatalogError> {
    validate_user_keyspace(namespace, keyspace)?;
    validate_segment("consumer", consumer)
}

pub(super) fn check_drop_preconditions(
    record: &ConsumerRecord,
    now_ms: u64,
) -> Result<(), CatalogError> {
    if now_ms.saturating_sub(record.last_active_at_ms) < CONSUMER_ACTIVE_GUARD_MS {
        return Err(CatalogError::ConsumerInUse {
            namespace: record.namespace.clone(),
            keyspace: record.keyspace.clone(),
            consumer: record.consumer.clone(),
            reason: "consumer group was active within the last 10 minutes".to_owned(),
        });
    }
    if record.dead_letter_count > 0 {
        return Err(CatalogError::ConsumerInUse {
            namespace: record.namespace.clone(),
            keyspace: record.keyspace.clone(),
            consumer: record.consumer.clone(),
            reason: format!("{} dead-letter record(s) remain", record.dead_letter_count),
        });
    }
    Ok(())
}

pub(super) fn compute_idle_expiry(
    last_active_at_ms: u64,
    now_ms: u64,
    ttl_ms: u64,
) -> (Option<u64>, bool) {
    if ttl_ms == 0 {
        return (None, false);
    }
    let drop_after = last_active_at_ms.saturating_add(ttl_ms);
    let elapsed = now_ms.saturating_sub(last_active_at_ms);
    let pending = elapsed.saturating_mul(5) >= ttl_ms.saturating_mul(4);
    (Some(drop_after), pending)
}

pub(super) fn push_recent_principal(principals: &mut Vec<String>, principal: &str) {
    if principal.is_empty() {
        return;
    }
    principals.retain(|p| p != principal);
    principals.insert(0, principal.to_owned());
    principals.truncate(MAX_RECENT_PRINCIPALS);
}

pub(super) fn lease_key_levels() -> Vec<KeyLevelDef> {
    vec![
        KeyLevelDef {
            name: "kind".to_owned(),
            level_type: KeyLevelKind::String,
        },
        KeyLevelDef {
            name: "id".to_owned(),
            level_type: KeyLevelKind::String,
        },
    ]
}

pub(super) fn deadletter_key_levels() -> Vec<KeyLevelDef> {
    vec![
        KeyLevelDef {
            name: "source_key".to_owned(),
            level_type: KeyLevelKind::Bytes,
        },
        KeyLevelDef {
            name: "version".to_owned(),
            level_type: KeyLevelKind::Int64,
        },
        KeyLevelDef {
            name: "op_index".to_owned(),
            level_type: KeyLevelKind::Int64,
        },
    ]
}

pub(super) fn decode_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, CatalogError> {
    if bytes.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidSchema(format!(
            "consumer catalog object exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    Ok(serde_json::from_slice(bytes)?)
}
