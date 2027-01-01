//! Pure domain schema, consumer, upgrade-gate, and range-delete types for [`super::StrataClient`]
//! (preventing raw `strata_proto::v1` or `strata_node` types from leaking out of the SDK).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_proto::v1;

use crate::types::{DocVersion, KeyspaceRef, WriteDurability};
use crate::wire::ks_to_proto;

/// Storage tier profile for a StrataDB keyspace.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientTierProfile {
    Object,
    MemoryObject,
    #[default]
    Full,
}

/// Declared type of one hierarchical key level.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientKeyLevelKind {
    #[default]
    String,
    Int64,
    Uint64,
    Float64,
    Bool,
    Bytes,
    Uuid,
    Timestamp,
}

/// Change-feed image payload policy.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientFeedImageMode {
    NewOnly,
    #[default]
    NewAndOld,
}

/// Secondary index scope.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientIndexScope {
    #[default]
    Local,
    Global,
}

/// Secondary index online build state.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientIndexState {
    #[default]
    Building,
    Active,
    Dropping,
}

/// One named level in a keyspace's hierarchical tuple key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyLevelSpec {
    pub name: String,
    pub level_type: ClientKeyLevelKind,
}

/// One extracted level in a secondary index definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexKeyLevelSpec {
    pub name: String,
    pub level_type: ClientKeyLevelKind,
    pub source_expr: String,
}

/// Declarative secondary index definition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexSpec {
    pub name: String,
    pub scope: ClientIndexScope,
    pub key_levels: Vec<IndexKeyLevelSpec>,
    pub state: ClientIndexState,
}

/// Declarative keyspace specification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyspaceSpec {
    pub keyspace: KeyspaceRef,
    pub tier_profile: ClientTierProfile,
    pub key_levels: Vec<KeyLevelSpec>,
    pub group_depth: u32,
    pub feed_images: ClientFeedImageMode,
    pub default_ttl_seconds: Option<u64>,
    pub indexes: Vec<IndexSpec>,
    pub max_group_bytes: Option<u64>,
}

/// Declarative namespace RBAC access grants applied via `ApplySchema`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NamespaceAccessSpec {
    pub read: Vec<String>,
    pub write: Vec<String>,
    pub admin: Vec<String>,
}

/// Declarative schema-as-code request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ApplySchemaRequest {
    pub namespace: String,
    pub keyspaces: Vec<KeyspaceSpec>,
    pub dry_run: bool,
    pub expected_schema_versions: BTreeMap<String, u64>,
    pub drop_keyspaces: Vec<String>,
    pub drop_grace_seconds: Option<u64>,
    pub access: Option<NamespaceAccessSpec>,
}

/// Full metadata returned by [`super::StrataClient::describe_keyspace_full`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyspaceDescription {
    pub spec: KeyspaceSpec,
    pub routing_version: u64,
    pub schema_version: u64,
}

/// One planned or applied schema change emitted by `ApplySchema`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaChange {
    pub target: String,
    pub action: String,
    pub detail: String,
}

/// Result of `ApplySchema`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplySchemaResponse {
    pub applied: bool,
    pub changes: Vec<SchemaChange>,
}

/// Result of `DropKeyspace`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DropKeyspaceOutcome {
    pub dropped: bool,
    pub purge_after_ms: u64,
}

/// Registered consumer group summary returned by `ListConsumers`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerInfo {
    pub consumer_group: String,
    pub created_by: String,
    pub recent_principals: Vec<String>,
    pub last_active_at_ms: u64,
    pub lag: u64,
    pub dead_letter_count: u64,
    pub drop_after_ms: Option<u64>,
    pub drop_pending: bool,
    pub dropping: bool,
}

/// One secondary index recommendation returned by `GetIndexAdvice` or local advice analysis.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexRecommendation {
    pub suggested_name: String,
    pub recommended_scope: ClientIndexScope,
    pub key_levels: Vec<IndexKeyLevelSpec>,
    pub rationale: String,
    pub observed_scans: u64,
}

/// Current cluster rolling-upgrade automation gate state.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpgradeGateStatus {
    pub configured: bool,
    pub paused: bool,
    pub target_version: String,
    pub updated_at_micros: i64,
    pub reason: String,
    pub audit_record_path: Option<String>,
}

/// Result of one bounded `DeleteRange` RPC.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteRangeOutcome {
    pub deleted_count: u64,
    pub has_more: bool,
    pub next_start_key: Bytes,
    /// Decoded tuple elements of `next_start_key` ready to pass directly into the next
    /// [`super::StrataClient::delete_range`] call when `has_more` is `true`.
    pub next_start_key_tuple: Option<Vec<strata_keys::KeyElement>>,
    pub committed_versions: Vec<DocVersion>,
    pub achieved_durability: Option<WriteDurability>,
    pub attempts: u32,
}

pub(crate) fn key_level_kind_to_proto(kind: ClientKeyLevelKind) -> i32 {
    match kind {
        ClientKeyLevelKind::String => v1::KeyLevelType::String as i32,
        ClientKeyLevelKind::Int64 => v1::KeyLevelType::Int64 as i32,
        ClientKeyLevelKind::Uint64 => v1::KeyLevelType::Uint64 as i32,
        ClientKeyLevelKind::Float64 => v1::KeyLevelType::Float64 as i32,
        ClientKeyLevelKind::Bool => v1::KeyLevelType::Bool as i32,
        ClientKeyLevelKind::Bytes => v1::KeyLevelType::Bytes as i32,
        ClientKeyLevelKind::Uuid => v1::KeyLevelType::Uuid as i32,
        ClientKeyLevelKind::Timestamp => v1::KeyLevelType::Timestamp as i32,
    }
}

pub(crate) fn key_level_kind_from_proto(raw: i32) -> ClientKeyLevelKind {
    match v1::KeyLevelType::try_from(raw) {
        Ok(v1::KeyLevelType::Int64) => ClientKeyLevelKind::Int64,
        Ok(v1::KeyLevelType::Uint64) => ClientKeyLevelKind::Uint64,
        Ok(v1::KeyLevelType::Float64) => ClientKeyLevelKind::Float64,
        Ok(v1::KeyLevelType::Bool) => ClientKeyLevelKind::Bool,
        Ok(v1::KeyLevelType::Bytes) => ClientKeyLevelKind::Bytes,
        Ok(v1::KeyLevelType::Uuid) => ClientKeyLevelKind::Uuid,
        Ok(v1::KeyLevelType::Timestamp) => ClientKeyLevelKind::Timestamp,
        _ => ClientKeyLevelKind::String,
    }
}

pub(crate) fn keyspace_spec_to_proto(spec: &KeyspaceSpec) -> v1::KeyspaceSpec {
    let tier_profile = match spec.tier_profile {
        ClientTierProfile::Object => v1::TierProfile::Object as i32,
        ClientTierProfile::MemoryObject => v1::TierProfile::MemoryObject as i32,
        ClientTierProfile::Full => v1::TierProfile::Full as i32,
    };
    let feed_images = match spec.feed_images {
        ClientFeedImageMode::NewOnly => v1::FeedImageMode::NewOnly as i32,
        ClientFeedImageMode::NewAndOld => v1::FeedImageMode::NewAndOld as i32,
    };
    v1::KeyspaceSpec {
        keyspace: Some(ks_to_proto(&spec.keyspace)),
        tier_profile,
        key_levels: spec
            .key_levels
            .iter()
            .map(|l| v1::KeyLevelSpec {
                name: l.name.clone(),
                level_type: key_level_kind_to_proto(l.level_type),
            })
            .collect(),
        group_depth: spec.group_depth,
        feed_images,
        default_ttl_seconds: spec.default_ttl_seconds,
        indexes: spec.indexes.iter().map(index_spec_to_proto).collect(),
        max_group_bytes: spec.max_group_bytes,
    }
}

pub(crate) fn keyspace_spec_from_proto(spec: v1::KeyspaceSpec) -> KeyspaceSpec {
    let ks = spec.keyspace.map_or_else(
        || KeyspaceRef::new("default", "default"),
        |r| KeyspaceRef::new(r.namespace, r.keyspace),
    );
    let tier_profile = match v1::TierProfile::try_from(spec.tier_profile) {
        Ok(v1::TierProfile::Object) => ClientTierProfile::Object,
        Ok(v1::TierProfile::MemoryObject) => ClientTierProfile::MemoryObject,
        _ => ClientTierProfile::Full,
    };
    let feed_images = match v1::FeedImageMode::try_from(spec.feed_images) {
        Ok(v1::FeedImageMode::NewOnly) => ClientFeedImageMode::NewOnly,
        _ => ClientFeedImageMode::NewAndOld,
    };
    KeyspaceSpec {
        keyspace: ks,
        tier_profile,
        key_levels: spec
            .key_levels
            .into_iter()
            .map(|l| KeyLevelSpec {
                name: l.name,
                level_type: key_level_kind_from_proto(l.level_type),
            })
            .collect(),
        group_depth: spec.group_depth,
        feed_images,
        default_ttl_seconds: spec.default_ttl_seconds,
        indexes: spec
            .indexes
            .into_iter()
            .map(index_spec_from_proto)
            .collect(),
        max_group_bytes: spec.max_group_bytes,
    }
}

fn index_spec_to_proto(idx: &IndexSpec) -> v1::IndexSpec {
    let scope = match idx.scope {
        ClientIndexScope::Local => v1::IndexScope::Local as i32,
        ClientIndexScope::Global => v1::IndexScope::Global as i32,
    };
    let state = match idx.state {
        ClientIndexState::Building => v1::IndexState::Building as i32,
        ClientIndexState::Active => v1::IndexState::Active as i32,
        ClientIndexState::Dropping => v1::IndexState::Dropping as i32,
    };
    v1::IndexSpec {
        name: idx.name.clone(),
        scope,
        key_levels: idx
            .key_levels
            .iter()
            .map(|l| v1::IndexKeyLevelSpec {
                name: l.name.clone(),
                level_type: key_level_kind_to_proto(l.level_type),
                source_expr: l.source_expr.clone(),
            })
            .collect(),
        state,
    }
}

fn index_spec_from_proto(idx: v1::IndexSpec) -> IndexSpec {
    let scope = match v1::IndexScope::try_from(idx.scope) {
        Ok(v1::IndexScope::Global) => ClientIndexScope::Global,
        _ => ClientIndexScope::Local,
    };
    let state = match v1::IndexState::try_from(idx.state) {
        Ok(v1::IndexState::Active) => ClientIndexState::Active,
        Ok(v1::IndexState::Dropping) => ClientIndexState::Dropping,
        _ => ClientIndexState::Building,
    };
    IndexSpec {
        name: idx.name,
        scope,
        key_levels: idx
            .key_levels
            .into_iter()
            .map(|l| IndexKeyLevelSpec {
                name: l.name,
                level_type: key_level_kind_from_proto(l.level_type),
                source_expr: l.source_expr,
            })
            .collect(),
        state,
    }
}

pub(crate) fn index_rec_from_proto(rec: v1::IndexRecommendation) -> IndexRecommendation {
    let recommended_scope = match v1::IndexScope::try_from(rec.recommended_scope) {
        Ok(v1::IndexScope::Global) => ClientIndexScope::Global,
        _ => ClientIndexScope::Local,
    };
    IndexRecommendation {
        suggested_name: rec.suggested_name,
        recommended_scope,
        key_levels: rec
            .key_levels
            .into_iter()
            .map(|l| IndexKeyLevelSpec {
                name: l.name,
                level_type: key_level_kind_from_proto(l.level_type),
                source_expr: l.source_expr,
            })
            .collect(),
        rationale: rec.rationale,
        observed_scans: rec.observed_scans,
    }
}
