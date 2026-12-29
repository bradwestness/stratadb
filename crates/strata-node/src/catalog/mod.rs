//! Cluster keyspace catalog: create-only keyspace ID claims, authoritative schema records,
//! and versioned routing tables with crash-safe forward probing (`specs/formats.md` §5).

mod apply;
mod apply_plan;
#[cfg(test)]
mod apply_tests;
mod claim;
mod consumers;
mod error;
mod index_schema;
mod purge;
mod routing;
mod schema;

use std::num::NonZeroU64;

use strata_substrate::{Clock, Env, Epoch, ObjectPath};

use crate::TierProfile;
use crate::coord::RetentionClass;

pub use apply::{
    ApplySchemaParams, ApplySchemaReport, DEFAULT_DROP_GRACE_MS, DesiredKeyspaceSpec,
    PlannedSchemaChange, SchemaAction, apply_schema, ensure_keyspace_active, soft_drop_keyspace,
    undrop_keyspace,
};
pub use claim::{KeyspaceIdClaim, claim_next_keyspace_id, claim_path, claims_prefix};
pub use consumers::{
    CONSUMER_ACTIVE_GUARD_MS, CONSUMER_ACTIVITY_THROTTLE_MS, CONSUMER_DROP_MARKER_TTL_MS,
    ConsumerDropMarker, ConsumerRecord, ConsumerSummary, DEFAULT_CONSUMER_GROUP_TTL_MS,
    DropConsumerReport, EnsureConsumerOutcome, EnsureConsumerParams, MAX_RECENT_PRINCIPALS,
    consumer_drop_marker_path, consumer_record_path, consumers_prefix, deadletter_keyspace_name,
    drop_consumer, ensure_consumer, lease_keyspace_name, list_consumers, record_consumer_activity,
    sweep_idle_consumers,
};
pub use error::CatalogError;
pub use index_schema::{
    IndexDef, IndexKeyLevelDef, IndexProgressPhase, IndexScope, IndexState,
    MAX_INDEXES_PER_KEYSPACE, all_partitions_completed_index_phase, index_keyspace_name,
    record_index_partition_progress, remove_dropping_index, transition_index_state,
    transition_index_state_from,
};
pub use purge::{
    PurgeReport, list_all_keyspace_schemas, purge_expired_dropped_keyspaces, purge_expired_keyspace,
};
pub use routing::{
    PartitionRoutingEntry, RoutingPointer, RoutingTable, decode_hex, encode_hex,
    load_latest_routing, load_routing_version, publish_routing_version, routing_current_path,
    routing_version_path,
};
pub use schema::{
    FeedImagePolicy, KeyLevelDef, KeyLevelKind, KeyspaceSchema, KeyspaceState,
    create_keyspace_schema, list_keyspaces, load_keyspace_schema, schema_path,
    update_keyspace_schema,
};

/// Maximum serialized JSON byte size for any catalog object (`256 KiB`).
pub const MAX_CATALOG_JSON_BYTES: usize = 256 * 1024;

/// Maximum hierarchical key levels permitted per keyspace (`specs/formats.md` §1).
pub const MAX_KEY_LEVELS: usize = 16;

/// Parameters for creating a new keyspace with its initial single-partition routing table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateKeyspaceParams {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspace: String,
    pub tier_profile: TierProfile,
    pub retention_class: RetentionClass,
    pub key_levels: Vec<KeyLevelDef>,
    pub group_depth: u32,
    pub max_group_bytes: Option<u64>,
    pub feed_images: FeedImagePolicy,
    pub default_ttl_s: Option<u32>,
    pub indexes: Vec<IndexDef>,
    pub initial_partition_id: String,
    pub owner_node_id: String,
    pub replica_node_ids: Vec<String>,
    pub if_not_exists: bool,
}

/// Outcome of [`create_keyspace_catalog`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedKeyspace {
    pub schema: KeyspaceSchema,
    pub routing: RoutingTable,
    pub created: bool,
}

/// Atomically claims a unique `keyspace_id`, writes `schema.json`, and publishes routing v1.
pub async fn create_keyspace_catalog<E: Env>(
    env: &E,
    params: CreateKeyspaceParams,
) -> Result<CreatedKeyspace, CatalogError> {
    validate_keyspace_name(&params.namespace, &params.keyspace)?;
    let store = env.primary_store();
    let now_ms = env.clock().wall().0 / 1_000;

    if let Ok((existing_schema, _)) = load_keyspace_schema(
        store,
        params.generation,
        &params.namespace,
        &params.keyspace,
    )
    .await
    {
        if !params.if_not_exists {
            return Err(CatalogError::KeyspaceExists {
                namespace: params.namespace,
                keyspace: params.keyspace,
            });
        }
        let routing = match load_latest_routing(
            store,
            params.generation,
            &params.namespace,
            &params.keyspace,
        )
        .await
        {
            Ok((routing, _)) => routing,
            Err(CatalogError::RoutingNotFound { .. }) => {
                let v1 = initial_routing_table(&params, existing_schema.keyspace_id, now_ms.max(1));
                let _ = publish_routing_version(store, &v1, None).await?;
                v1
            }
            Err(err) => return Err(err),
        };
        return Ok(CreatedKeyspace {
            schema: existing_schema,
            routing,
            created: false,
        });
    }

    let claim = claim_next_keyspace_id(
        store,
        params.generation,
        &params.namespace,
        &params.keyspace,
        now_ms,
    )
    .await?;

    let schema = KeyspaceSchema {
        generation: params.generation,
        keyspace_id: claim.keyspace_id,
        namespace: params.namespace.clone(),
        keyspace: params.keyspace.clone(),
        schema_version: NonZeroU64::MIN,
        state_version: NonZeroU64::MIN,
        state: KeyspaceState::Active,
        purge_after_ms: None,
        tier_profile: params.tier_profile,
        retention_class: params.retention_class,
        key_levels: params.key_levels.clone(),
        group_depth: params.group_depth,
        max_group_bytes: params.max_group_bytes,
        feed_images: params.feed_images,
        default_ttl_s: params.default_ttl_s,
        indexes: params.indexes.clone(),
        updated_at_ms: now_ms.max(1),
    };
    let created = match create_keyspace_schema(store, &schema).await {
        Ok(_) => true,
        Err(CatalogError::KeyspaceExists { .. }) if params.if_not_exists => false,
        Err(err) => return Err(err),
    };

    let (final_schema, _) = load_keyspace_schema(
        store,
        params.generation,
        &params.namespace,
        &params.keyspace,
    )
    .await?;
    let routing = if created {
        let routing_v1 = initial_routing_table(&params, final_schema.keyspace_id, now_ms.max(1));
        let _ = publish_routing_version(store, &routing_v1, None).await?;
        routing_v1
    } else {
        load_latest_routing(
            store,
            params.generation,
            &params.namespace,
            &params.keyspace,
        )
        .await?
        .0
    };
    Ok(CreatedKeyspace {
        schema: final_schema,
        routing,
        created,
    })
}

fn initial_routing_table(
    params: &CreateKeyspaceParams,
    keyspace_id: strata_keys::KeyspaceId,
    updated_at_ms: u64,
) -> RoutingTable {
    let partition_id = if params.initial_partition_id.is_empty() {
        format!("ks{}_p0", keyspace_id.get())
    } else {
        params.initial_partition_id.clone()
    };
    RoutingTable {
        generation: params.generation,
        keyspace_id,
        namespace: params.namespace.clone(),
        keyspace: params.keyspace.clone(),
        version: NonZeroU64::MIN,
        updated_at_ms,
        partitions: vec![PartitionRoutingEntry {
            partition_id,
            min_key_hex: String::new(),
            max_key_hex: String::new(),
            epoch: Epoch(1),
            owner: params.owner_node_id.clone(),
            replicas: params.replica_node_ids.clone(),
            sealed: false,
            child_partition_ids: Vec::new(),
        }],
    }
}

pub(crate) fn parse_catalog_path(raw: String) -> Result<ObjectPath, CatalogError> {
    ObjectPath::parse(raw).map_err(|err| CatalogError::InvalidName(err.to_string()))
}

pub(crate) fn validate_namespace(ns: &str) -> Result<(), CatalogError> {
    validate_segment("namespace", ns)
}

/// Returns `true` if `ks` is an internal keyspace (`.index`, `.leases.<cg>`, `.deadletter.<cg>`).
#[must_use]
pub fn is_internal_keyspace(ks: &str) -> bool {
    ks.contains('.')
}

pub(crate) fn validate_keyspace_name(ns: &str, ks: &str) -> Result<(), CatalogError> {
    validate_segment("namespace", ns)?;
    if ks.contains('.') {
        for part in ks.split('.') {
            validate_segment("keyspace segment", part)?;
        }
    } else {
        validate_segment("keyspace", ks)?;
    }
    if ns.len() + 1 + ks.len() > 202 {
        return Err(CatalogError::InvalidName(format!(
            "qualified keyspace name {ns}/{ks} exceeds 202 bytes"
        )));
    }
    Ok(())
}

pub(crate) fn validate_segment(label: &str, value: &str) -> Result<(), CatalogError> {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return Err(CatalogError::InvalidName(format!(
            "{label} {value:?} length must be 1..=63"
        )));
    }
    if !bytes[0].is_ascii_lowercase()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
    {
        return Err(CatalogError::InvalidName(format!(
            "{label} {value:?} must match [a-z][a-z0-9_]{{0,62}}"
        )));
    }
    Ok(())
}
