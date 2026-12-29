//! Pure deterministic planner for declarative `ApplySchema` migrations.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::VersionToken;

use super::apply::{ApplySchemaParams, DesiredKeyspaceSpec, PlannedSchemaChange, SchemaAction};
use super::error::CatalogError;
use super::index_schema::{IndexDef, IndexState};
use super::schema::{KeyspaceSchema, KeyspaceState};
use super::validate_segment;

pub(super) enum PlannedOp {
    Create(DesiredKeyspaceSpec),
    Update {
        current: Box<KeyspaceSchema>,
        token: VersionToken,
        next: Box<KeyspaceSchema>,
    },
    Drop(String),
}

pub(super) fn plan_apply_schema(
    params: &ApplySchemaParams,
    existing: &BTreeMap<String, (KeyspaceSchema, VersionToken)>,
    now_ms: u64,
) -> Result<(Vec<PlannedSchemaChange>, Vec<PlannedOp>, bool), CatalogError> {
    let mut changes = Vec::new();
    let mut ops = Vec::new();
    let mut rejected = false;
    let mut touched = BTreeSet::new();

    for desired in &params.keyspaces {
        validate_segment("keyspace", &desired.keyspace)?;
        touched.insert(desired.keyspace.as_str());
        let (change, op) = plan_desired_keyspace(
            &params.namespace,
            desired,
            existing.get(&desired.keyspace),
            params
                .expected_schema_versions
                .get(&desired.keyspace)
                .copied(),
            now_ms,
        )?;
        if change.action == SchemaAction::Reject {
            rejected = true;
        }
        changes.push(change);
        if let Some(op) = op {
            ops.push(op);
        }
    }

    for ks_name in &params.drop_keyspaces {
        validate_segment("keyspace", ks_name)?;
        if touched.contains(ks_name.as_str()) {
            rejected = true;
            changes.push(PlannedSchemaChange {
                target: format!("{}/{ks_name}", params.namespace),
                action: SchemaAction::Reject,
                detail: "keyspace appears in both desired keyspaces and drop_keyspaces".to_owned(),
            });
            continue;
        }
        let (change, op) = plan_drop_keyspace(
            &params.namespace,
            ks_name,
            existing.get(ks_name),
            params.expected_schema_versions.get(ks_name).copied(),
        )?;
        changes.push(change);
        if let Some(op) = op {
            ops.push(op);
        }
    }
    Ok((changes, ops, rejected))
}

fn plan_desired_keyspace(
    namespace: &str,
    desired: &DesiredKeyspaceSpec,
    existing: Option<&(KeyspaceSchema, VersionToken)>,
    expected_version: Option<u64>,
    now_ms: u64,
) -> Result<(PlannedSchemaChange, Option<PlannedOp>), CatalogError> {
    let target = format!("{namespace}/{}", desired.keyspace);
    let Some((current, token)) = existing else {
        if let Some(exp) = expected_version
            && exp != 0
        {
            return Err(CatalogError::SchemaVersionConflict {
                namespace: namespace.to_owned(),
                keyspace: desired.keyspace.clone(),
                expected: exp,
                actual: 0,
            });
        }
        return Ok((
            PlannedSchemaChange {
                target,
                action: SchemaAction::Create,
                detail: "create new keyspace".to_owned(),
            },
            Some(PlannedOp::Create(desired.clone())),
        ));
    };

    if let Some(exp) = expected_version
        && current.schema_version.get() != exp
    {
        return Err(CatalogError::SchemaVersionConflict {
            namespace: namespace.to_owned(),
            keyspace: desired.keyspace.clone(),
            expected: exp,
            actual: current.schema_version.get(),
        });
    }

    if let Some(reject_reason) = check_reject_reasons(current, desired, now_ms) {
        return Ok((
            PlannedSchemaChange {
                target,
                action: SchemaAction::Reject,
                detail: reject_reason,
            },
            None,
        ));
    }

    let (next, schema_changed, state_restored) = build_updated_schema(current, desired, now_ms)?;
    if let Err(err) = next.validate() {
        return Ok((
            PlannedSchemaChange {
                target,
                action: SchemaAction::Reject,
                detail: err.to_string(),
            },
            None,
        ));
    }
    if !schema_changed && !state_restored {
        return Ok((
            PlannedSchemaChange {
                target,
                action: SchemaAction::Unchanged,
                detail: "keyspace already matches desired schema".to_owned(),
            },
            None,
        ));
    }

    let (action, detail) = if state_restored {
        (
            SchemaAction::Undrop,
            if schema_changed {
                "restore soft-dropped keyspace and apply mutable schema changes".to_owned()
            } else {
                "restore soft-dropped keyspace".to_owned()
            },
        )
    } else {
        (
            SchemaAction::Alter,
            "apply mutable keyspace/index schema changes".to_owned(),
        )
    };
    Ok((
        PlannedSchemaChange {
            target,
            action,
            detail,
        },
        Some(PlannedOp::Update {
            current: Box::new(current.clone()),
            token: token.clone(),
            next: Box::new(next),
        }),
    ))
}

fn check_reject_reasons(
    current: &KeyspaceSchema,
    desired: &DesiredKeyspaceSpec,
    now_ms: u64,
) -> Option<String> {
    if current.state == KeyspaceState::Purging {
        return Some("cannot undrop or alter keyspace that is currently purging".to_owned());
    }
    if current.state == KeyspaceState::Dropped
        && current.purge_after_ms.is_some_and(|p| now_ms >= p)
    {
        return Some("cannot undrop keyspace past purge_after_ms deadline".to_owned());
    }
    if current.group_depth != desired.group_depth {
        return Some(format!(
            "immutable field group_depth cannot change from {} to {}",
            current.group_depth, desired.group_depth
        ));
    }
    if current.key_levels != desired.key_levels {
        return Some("immutable field key_levels cannot be modified".to_owned());
    }
    None
}

fn plan_drop_keyspace(
    namespace: &str,
    ks_name: &str,
    existing: Option<&(KeyspaceSchema, VersionToken)>,
    expected_version: Option<u64>,
) -> Result<(PlannedSchemaChange, Option<PlannedOp>), CatalogError> {
    let target = format!("{namespace}/{ks_name}");
    let Some((current, _)) = existing else {
        return Ok((
            PlannedSchemaChange {
                target,
                action: SchemaAction::Unchanged,
                detail: "keyspace does not exist".to_owned(),
            },
            None,
        ));
    };
    if let Some(exp) = expected_version
        && current.schema_version.get() != exp
    {
        return Err(CatalogError::SchemaVersionConflict {
            namespace: namespace.to_owned(),
            keyspace: ks_name.to_owned(),
            expected: exp,
            actual: current.schema_version.get(),
        });
    }
    if current.state == KeyspaceState::Dropped || current.state == KeyspaceState::Purging {
        return Ok((
            PlannedSchemaChange {
                target,
                action: SchemaAction::Unchanged,
                detail: "keyspace is already soft-dropped".to_owned(),
            },
            None,
        ));
    }
    Ok((
        PlannedSchemaChange {
            target,
            action: SchemaAction::Drop,
            detail: "soft-drop keyspace with grace period".to_owned(),
        },
        Some(PlannedOp::Drop(ks_name.to_owned())),
    ))
}

fn build_updated_schema(
    current: &KeyspaceSchema,
    desired: &DesiredKeyspaceSpec,
    now_ms: u64,
) -> Result<(KeyspaceSchema, bool, bool), CatalogError> {
    let merged_indexes = merge_indexes(&current.indexes, &desired.indexes);
    let schema_changed = current.tier_profile != desired.tier_profile
        || current.max_group_bytes != desired.max_group_bytes
        || current.feed_images != desired.feed_images
        || current.default_ttl_s != desired.default_ttl_s
        || current.indexes != merged_indexes;
    let state_restored = current.state == KeyspaceState::Dropped;

    let mut next = current.clone();
    next.tier_profile = desired.tier_profile;
    next.max_group_bytes = desired.max_group_bytes;
    next.feed_images = desired.feed_images;
    next.default_ttl_s = desired.default_ttl_s;
    next.indexes = merged_indexes;
    if state_restored {
        next.state = KeyspaceState::Active;
        next.purge_after_ms = None;
        next.state_version = current
            .state_version
            .checked_add(1)
            .ok_or_else(|| CatalogError::InvalidSchema("state_version overflow".to_owned()))?;
    }
    if schema_changed {
        next.schema_version = current
            .schema_version
            .checked_add(1)
            .ok_or_else(|| CatalogError::InvalidSchema("schema_version overflow".to_owned()))?;
    }
    if schema_changed || state_restored {
        next.updated_at_ms = now_ms.max(current.updated_at_ms.saturating_add(1));
    }
    Ok((next, schema_changed, state_restored))
}

fn merge_indexes(current: &[IndexDef], desired: &[IndexDef]) -> Vec<IndexDef> {
    let mut current_map: BTreeMap<&str, &IndexDef> =
        current.iter().map(|i| (i.name.as_str(), i)).collect();
    let mut out = Vec::with_capacity(desired.len() + current.len());

    for want in desired {
        if let Some(existing) = current_map.remove(want.name.as_str()) {
            let mut preserved = want.clone();
            if existing.scope == want.scope && existing.key_levels == want.key_levels {
                preserved.state = if existing.state == IndexState::Dropping {
                    IndexState::Building
                } else {
                    existing.state
                };
            } else {
                preserved.state = IndexState::Building;
            }
            out.push(preserved);
        } else {
            let mut added = want.clone();
            added.state = IndexState::Building;
            out.push(added);
        }
    }
    for (_, removed) in current_map {
        let mut dropping = removed.clone();
        dropping.state = IndexState::Dropping;
        out.push(dropping);
    }
    out
}
