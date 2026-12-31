//! Declarative schema-as-code plan/apply (`ApplySchema`) and soft `DropKeyspace`/`UndropKeyspace`
//! with configurable grace periods (`specs/proto.md` §5, conformance `KS-01`..`KS-07`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_substrate::{Clock, Env, ObjectStore};

use crate::TierProfile;
use crate::coord::RetentionClass;

use super::apply_plan::{PlannedOp, plan_apply_schema};
use super::error::CatalogError;
use super::index_schema::{IndexDef, IndexState};
use super::schema::{
    FeedImagePolicy, KeyLevelDef, KeyspaceSchema, KeyspaceState, list_keyspaces,
    load_keyspace_schema, update_keyspace_schema,
};
use super::{CreateKeyspaceParams, create_keyspace_catalog, validate_namespace};

/// Default soft-drop grace period before physical purge (`7 days`).
pub const DEFAULT_DROP_GRACE_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

/// Per-item action emitted in a declarative [`ApplySchemaReport`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaAction {
    Create,
    Alter,
    Drop,
    Undrop,
    Unchanged,
    Reject,
}

impl SchemaAction {
    /// Canonical uppercase wire action string (`specs/proto.md` §5).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "CREATE",
            Self::Alter => "ALTER",
            Self::Drop => "DROP",
            Self::Undrop => "UNDROP",
            Self::Unchanged => "UNCHANGED",
            Self::Reject => "REJECT",
        }
    }
}

/// One planned or applied schema change emitted by [`apply_schema`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedSchemaChange {
    pub target: String,
    pub action: SchemaAction,
    pub detail: String,
}

/// Desired declarative keyspace specification inside [`ApplySchemaParams`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DesiredKeyspaceSpec {
    pub keyspace: String,
    pub tier_profile: TierProfile,
    pub key_levels: Vec<KeyLevelDef>,
    pub group_depth: u32,
    pub max_group_bytes: Option<u64>,
    pub feed_images: FeedImagePolicy,
    pub default_ttl_s: Option<u32>,
    pub indexes: Vec<IndexDef>,
}

/// Parameters for [`apply_schema`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplySchemaParams {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspaces: Vec<DesiredKeyspaceSpec>,
    pub drop_keyspaces: Vec<String>,
    pub expected_schema_versions: BTreeMap<String, u64>,
    pub drop_grace_ms: Option<u64>,
    pub dry_run: bool,
    pub owner_node_id: String,
    pub replica_node_ids: Vec<String>,
    /// Optional per-keyspace `(owner_node_id, replica_node_ids)` overrides for mixed-profile
    /// `ApplySchema` batches; falls back to `owner_node_id` / `replica_node_ids` when absent.
    pub keyspace_placements: BTreeMap<String, (String, Vec<String>)>,
}

/// Result of planning or applying declarative schema changes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplySchemaReport {
    pub applied: bool,
    pub rejected: bool,
    pub changes: Vec<PlannedSchemaChange>,
}

/// Verifies that `(namespace, keyspace)`, if present in the catalog, is not soft-dropped.
///
/// Returns `Ok(None)` if the keyspace has no catalog schema record (single-partition dev mode).
pub async fn ensure_keyspace_active(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<Option<KeyspaceSchema>, CatalogError> {
    match load_keyspace_schema(store, generation, namespace, keyspace).await {
        Ok((schema, _)) => {
            if schema.state == KeyspaceState::Dropped {
                return Err(CatalogError::KeyspaceDropped {
                    namespace: schema.namespace,
                    keyspace: schema.keyspace,
                    purge_after_ms: schema.purge_after_ms.unwrap_or(0),
                });
            }
            if schema.state == KeyspaceState::Purging {
                return Err(CatalogError::KeyspacePurging {
                    namespace: schema.namespace,
                    keyspace: schema.keyspace,
                    purge_after_ms: schema.purge_after_ms.unwrap_or(0),
                });
            }
            Ok(Some(schema))
        }
        Err(CatalogError::KeyspaceNotFound { .. }) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Soft-drops an active keyspace, setting `state = Dropped` and `purge_after_ms = now + grace`,
/// bumping `state_version` (not `schema_version`). Idempotent if already dropped.
pub async fn soft_drop_keyspace<E: Env>(
    env: &E,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    grace_period_ms: u64,
) -> Result<(KeyspaceSchema, bool), CatalogError> {
    let store = env.primary_store();
    let now_ms = (env.clock().wall().0 / 1_000).max(1);
    let (current, token) = load_keyspace_schema(store, generation, namespace, keyspace).await?;
    if current.state == KeyspaceState::Dropped {
        return Ok((current, false));
    }
    if current.state == KeyspaceState::Purging {
        return Err(CatalogError::KeyspacePurging {
            namespace: current.namespace,
            keyspace: current.keyspace,
            purge_after_ms: current.purge_after_ms.unwrap_or(0),
        });
    }
    let mut updated = current.clone();
    updated.state = KeyspaceState::Dropped;
    updated.purge_after_ms = Some(now_ms.saturating_add(grace_period_ms));
    updated.state_version = current
        .state_version
        .checked_add(1)
        .ok_or_else(|| CatalogError::InvalidSchema("state_version overflow".to_owned()))?;
    updated.updated_at_ms = now_ms.max(current.updated_at_ms.saturating_add(1));
    let _ = update_keyspace_schema(store, &token, &current, &updated).await?;
    Ok((updated, true))
}

/// Restores a soft-dropped keyspace before its `purge_after_ms` deadline.
///
/// Fails with [`CatalogError::KeyspacePurging`] once `now_ms >= purge_after_ms`.
/// Idempotent if already active.
pub async fn undrop_keyspace<E: Env>(
    env: &E,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<(KeyspaceSchema, bool), CatalogError> {
    let store = env.primary_store();
    let now_ms = (env.clock().wall().0 / 1_000).max(1);
    let (current, token) = load_keyspace_schema(store, generation, namespace, keyspace).await?;
    if current.state == KeyspaceState::Active {
        return Ok((current, false));
    }
    if current.state == KeyspaceState::Purging {
        return Err(CatalogError::KeyspacePurging {
            namespace: current.namespace,
            keyspace: current.keyspace,
            purge_after_ms: current.purge_after_ms.unwrap_or(0),
        });
    }
    if let Some(purge_after_ms) = current.purge_after_ms
        && now_ms >= purge_after_ms
    {
        return Err(CatalogError::KeyspacePurging {
            namespace: current.namespace,
            keyspace: current.keyspace,
            purge_after_ms,
        });
    }
    let mut updated = current.clone();
    updated.state = KeyspaceState::Active;
    updated.purge_after_ms = None;
    updated.state_version = current
        .state_version
        .checked_add(1)
        .ok_or_else(|| CatalogError::InvalidSchema("state_version overflow".to_owned()))?;
    updated.updated_at_ms = now_ms.max(current.updated_at_ms.saturating_add(1));
    let _ = update_keyspace_schema(store, &token, &current, &updated).await?;
    Ok((updated, true))
}

/// Plans (`dry_run = true`) or atomically validates and applies declarative schema-as-code
/// changes across `params.namespace` (`specs/proto.md` §5).
///
/// Any `REJECT` item (such as modifying immutable `group_depth` or `key_levels`, or undropping a
/// purging keyspace) blocks the entire apply with zero catalog writes.
pub async fn apply_schema<E: Env>(
    env: &E,
    params: ApplySchemaParams,
) -> Result<ApplySchemaReport, CatalogError> {
    validate_namespace(&params.namespace)?;
    let store = env.primary_store();
    let now_ms = (env.clock().wall().0 / 1_000).max(1);

    let existing_list = list_keyspaces(store, params.generation, &params.namespace).await?;
    let mut existing = BTreeMap::new();
    for s in existing_list {
        let (loaded, tok) =
            load_keyspace_schema(store, params.generation, &params.namespace, &s.keyspace).await?;
        existing.insert(s.keyspace, (loaded, tok));
    }

    let (changes, ops, rejected) = plan_apply_schema(&params, &existing, now_ms)?;
    if rejected || params.dry_run {
        return Ok(ApplySchemaReport {
            applied: false,
            rejected,
            changes,
        });
    }

    let grace_ms = params.drop_grace_ms.unwrap_or(DEFAULT_DROP_GRACE_MS);
    execute_planned_ops(env, &params, ops, grace_ms).await?;
    Ok(ApplySchemaReport {
        applied: true,
        rejected: false,
        changes,
    })
}

async fn execute_planned_ops<E: Env>(
    env: &E,
    params: &ApplySchemaParams,
    ops: Vec<PlannedOp>,
    grace_ms: u64,
) -> Result<(), CatalogError> {
    let store = env.primary_store();
    for op in ops {
        match op {
            PlannedOp::Create(spec) => {
                let mut indexes = spec.indexes;
                for idx in &mut indexes {
                    idx.state = IndexState::Building;
                }
                let (owner_node_id, replica_node_ids) = params
                    .keyspace_placements
                    .get(&spec.keyspace)
                    .cloned()
                    .unwrap_or_else(|| {
                        (
                            params.owner_node_id.clone(),
                            params.replica_node_ids.clone(),
                        )
                    });
                let _ = create_keyspace_catalog(
                    env,
                    CreateKeyspaceParams {
                        generation: params.generation,
                        namespace: params.namespace.clone(),
                        keyspace: spec.keyspace.clone(),
                        tier_profile: spec.tier_profile,
                        retention_class: RetentionClass::default(),
                        key_levels: spec.key_levels,
                        group_depth: spec.group_depth,
                        max_group_bytes: spec.max_group_bytes,
                        feed_images: spec.feed_images,
                        default_ttl_s: spec.default_ttl_s,
                        indexes,
                        initial_partition_id: String::new(),
                        owner_node_id,
                        replica_node_ids,
                        if_not_exists: false,
                    },
                )
                .await?;
            }
            PlannedOp::Update {
                current,
                token,
                next,
            } => {
                let _ = update_keyspace_schema(store, &token, &current, &next).await?;
            }
            PlannedOp::Drop(ks_name) => {
                let _ = soft_drop_keyspace(
                    env,
                    params.generation,
                    &params.namespace,
                    &ks_name,
                    grace_ms,
                )
                .await?;
            }
        }
    }
    Ok(())
}
