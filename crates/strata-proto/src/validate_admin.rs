//! Wire-boundary validators for `strata.v1` change-feed and control-plane admin requests.

use std::collections::BTreeSet;

use crate::error::ProtoError;
use crate::peer_codec::validate_identifier;
use crate::v1;
use crate::validate::{
    MAX_CHECKPOINT_CURSORS, MAX_JSON_POINTER_BYTES, MAX_KEY_COMPONENTS, MAX_KEYSPACE_INDEXES,
    MAX_SCHEMA_KEYSPACES, MAX_SUBSCRIBE_BATCH_SIZE, normalize_namespace, validate_keyspace_ref,
};

/// Validates a [`v1::SubscribeRequest`] at the gRPC boundary.
pub fn validate_subscribe_request(req: &v1::SubscribeRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_identifier("consumer_group", &req.consumer_group)?;
    validate_identifier("partition_id", &req.partition_id)?;
    if req.max_batch_size > MAX_SUBSCRIBE_BATCH_SIZE {
        return Err(ProtoError::CountOutOfBounds {
            field: "max_batch_size",
            count: req.max_batch_size as usize,
            limit: MAX_SUBSCRIBE_BATCH_SIZE as usize,
        });
    }
    match req.start_from.as_ref() {
        None => Err(ProtoError::MissingField {
            field: "start_from",
        }),
        Some(v1::subscribe_request::StartFrom::Cursor(cur)) => {
            validate_feed_cursor(cur, "cursor.partition_id", "cursor")?;
            if cur.partition_id != req.partition_id {
                return Err(ProtoError::InvalidField {
                    field: "cursor.partition_id",
                    reason: "cursor partition_id must match request partition_id".to_owned(),
                });
            }
            Ok(())
        }
        Some(v1::subscribe_request::StartFrom::FromBeginning(flag)) => {
            require_true_flag("start_from.from_beginning", *flag)
        }
        Some(v1::subscribe_request::StartFrom::FromLatest(flag)) => {
            require_true_flag("start_from.from_latest", *flag)
        }
        Some(v1::subscribe_request::StartFrom::FromCheckpoint(flag)) => {
            require_true_flag("start_from.from_checkpoint", *flag)
        }
    }
}

/// Validates a [`v1::CheckpointRequest`] at the gRPC boundary.
pub fn validate_checkpoint_request(req: &v1::CheckpointRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_identifier("consumer_group", &req.consumer_group)?;
    if req.cursors.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "cursors",
            reason: "checkpoint request requires at least one cursor".to_owned(),
        });
    }
    if req.cursors.len() > MAX_CHECKPOINT_CURSORS {
        return Err(ProtoError::CountOutOfBounds {
            field: "cursors",
            count: req.cursors.len(),
            limit: MAX_CHECKPOINT_CURSORS,
        });
    }
    let mut seen_partitions = BTreeSet::new();
    for cur in &req.cursors {
        validate_feed_cursor(cur, "cursors.partition_id", "cursors")?;
        if !seen_partitions.insert(cur.partition_id.as_str()) {
            return Err(ProtoError::InvalidField {
                field: "cursors.partition_id",
                reason: format!(
                    "duplicate partition_id {:?} in CheckpointRequest",
                    cur.partition_id
                ),
            });
        }
    }
    Ok(())
}

/// Validates a declarative [`v1::KeyspaceSpec`] for `CreateKeyspace` and `ApplySchema`.
pub fn validate_keyspace_spec(spec: &v1::KeyspaceSpec) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(spec.keyspace.as_ref())?;
    validate_required_tier_profile(spec.tier_profile)?;
    validate_feed_image_mode(spec.feed_images)?;
    validate_key_levels(&spec.key_levels)?;
    if (spec.group_depth as usize) > spec.key_levels.len() {
        return Err(ProtoError::InvalidField {
            field: "group_depth",
            reason: format!(
                "group_depth ({}) exceeds key_levels length ({})",
                spec.group_depth,
                spec.key_levels.len()
            ),
        });
    }
    if spec.max_group_bytes == Some(0) {
        return Err(ProtoError::InvalidField {
            field: "max_group_bytes",
            reason: "max_group_bytes must be >= 1 when set".to_owned(),
        });
    }
    if spec.default_ttl_seconds == Some(0) {
        return Err(ProtoError::InvalidField {
            field: "default_ttl_seconds",
            reason: "default_ttl_seconds must be >= 1 when set".to_owned(),
        });
    }
    validate_indexes(&spec.indexes)
}

/// Validates a [`v1::SplitPartitionRequest`] at the gRPC boundary.
pub fn validate_split_partition_request(req: &v1::SplitPartitionRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_identifier("partition_id", &req.partition_id)?;
    validate_identifier("left_child_id", &req.left_child_id)?;
    validate_identifier("right_child_id", &req.right_child_id)?;
    if req.left_child_id == req.right_child_id
        || req.left_child_id == req.partition_id
        || req.right_child_id == req.partition_id
    {
        return Err(ProtoError::InvalidField {
            field: "left_child_id",
            reason: "child partition IDs must be distinct from each other and partition_id"
                .to_owned(),
        });
    }
    if let Some(split_key) = &req.split_key {
        if split_key.is_empty() {
            return Err(ProtoError::InvalidField {
                field: "split_key",
                reason: "split_key must be non-empty when provided".to_owned(),
            });
        }
        if split_key.len() > 1024 {
            return Err(ProtoError::PayloadTooLarge {
                field: "split_key",
                size: split_key.len(),
                limit: 1024,
            });
        }
    }
    Ok(())
}

/// Validates a declarative [`v1::ApplySchemaRequest`] at the gRPC boundary.
pub fn validate_apply_schema_request(req: &v1::ApplySchemaRequest) -> Result<(), ProtoError> {
    let ns = normalize_namespace(&req.namespace)?;
    if req.keyspaces.len() > MAX_SCHEMA_KEYSPACES {
        return Err(ProtoError::CountOutOfBounds {
            field: "keyspaces",
            count: req.keyspaces.len(),
            limit: MAX_SCHEMA_KEYSPACES,
        });
    }
    let mut seen_ks = BTreeSet::new();
    for spec in &req.keyspaces {
        validate_keyspace_spec(spec)?;
        let (spec_ns, ks_name) = validate_keyspace_ref(spec.keyspace.as_ref())?;
        if spec_ns != ns {
            return Err(ProtoError::InvalidField {
                field: "keyspaces.keyspace.namespace",
                reason: format!(
                    "keyspace {ks_name:?} namespace {spec_ns:?} mismatches request namespace {ns:?}"
                ),
            });
        }
        if !seen_ks.insert(ks_name) {
            return Err(ProtoError::InvalidField {
                field: "keyspaces.keyspace",
                reason: format!("duplicate keyspace {ks_name:?} in ApplySchemaRequest"),
            });
        }
    }
    Ok(())
}

fn require_true_flag(field: &'static str, flag: bool) -> Result<(), ProtoError> {
    if !flag {
        return Err(ProtoError::InvalidField {
            field,
            reason: format!("{field} must be true when selected"),
        });
    }
    Ok(())
}

fn validate_feed_cursor(
    cur: &v1::FeedCursor,
    partition_field: &'static str,
    cursor_field: &'static str,
) -> Result<(), ProtoError> {
    validate_identifier(partition_field, &cur.partition_id)?;
    if (cur.position == 0) != (cur.epoch == 0) {
        return Err(ProtoError::InvalidField {
            field: cursor_field,
            reason: format!(
                "feed cursor position ({}) and epoch ({}) must either both be 0 or both be >= 1",
                cur.position, cur.epoch
            ),
        });
    }
    Ok(())
}

fn validate_required_tier_profile(raw: i32) -> Result<(), ProtoError> {
    match v1::TierProfile::try_from(raw) {
        Ok(v1::TierProfile::Unspecified) => Err(ProtoError::InvalidField {
            field: "tier_profile",
            reason: "tier_profile must be specified".to_owned(),
        }),
        Ok(_) => Ok(()),
        Err(_) => Err(ProtoError::InvalidField {
            field: "tier_profile",
            reason: format!("unknown TierProfile enum value {raw}"),
        }),
    }
}

fn validate_feed_image_mode(raw: i32) -> Result<(), ProtoError> {
    v1::FeedImageMode::try_from(raw)
        .map(|_| ())
        .map_err(|_| ProtoError::InvalidField {
            field: "feed_images",
            reason: format!("unknown FeedImageMode enum value {raw}"),
        })
}

fn validate_required_key_level_type(field: &'static str, raw: i32) -> Result<(), ProtoError> {
    match v1::KeyLevelType::try_from(raw) {
        Ok(v1::KeyLevelType::Unspecified) => Err(ProtoError::InvalidField {
            field,
            reason: "key level must specify a level_type".to_owned(),
        }),
        Ok(_) => Ok(()),
        Err(_) => Err(ProtoError::InvalidField {
            field,
            reason: format!("unknown KeyLevelType enum value {raw}"),
        }),
    }
}

fn validate_required_index_scope(raw: i32) -> Result<(), ProtoError> {
    match v1::IndexScope::try_from(raw) {
        Ok(v1::IndexScope::Unspecified) => Err(ProtoError::InvalidField {
            field: "indexes.scope",
            reason: "index must specify scope".to_owned(),
        }),
        Ok(_) => Ok(()),
        Err(_) => Err(ProtoError::InvalidField {
            field: "indexes.scope",
            reason: format!("unknown IndexScope enum value {raw}"),
        }),
    }
}

fn validate_index_state(raw: i32) -> Result<(), ProtoError> {
    v1::IndexState::try_from(raw)
        .map(|_| ())
        .map_err(|_| ProtoError::InvalidField {
            field: "indexes.state",
            reason: format!("unknown IndexState enum value {raw}"),
        })
}

fn validate_key_levels(levels: &[v1::KeyLevelSpec]) -> Result<(), ProtoError> {
    if levels.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "key_levels",
            reason: "keyspace must define at least one key level".to_owned(),
        });
    }
    if levels.len() > MAX_KEY_COMPONENTS {
        return Err(ProtoError::CountOutOfBounds {
            field: "key_levels",
            count: levels.len(),
            limit: MAX_KEY_COMPONENTS,
        });
    }
    let mut seen = BTreeSet::new();
    for lvl in levels {
        validate_identifier("key_levels.name", &lvl.name)?;
        if !seen.insert(lvl.name.as_str()) {
            return Err(ProtoError::InvalidField {
                field: "key_levels.name",
                reason: format!("duplicate key level {:?}", lvl.name),
            });
        }
        validate_required_key_level_type("key_levels.level_type", lvl.level_type)?;
    }
    Ok(())
}

fn validate_indexes(indexes: &[v1::IndexSpec]) -> Result<(), ProtoError> {
    if indexes.len() > MAX_KEYSPACE_INDEXES {
        return Err(ProtoError::CountOutOfBounds {
            field: "indexes",
            count: indexes.len(),
            limit: MAX_KEYSPACE_INDEXES,
        });
    }
    let mut seen_indexes = BTreeSet::new();
    for idx in indexes {
        validate_identifier("indexes.name", &idx.name)?;
        if !seen_indexes.insert(idx.name.as_str()) {
            return Err(ProtoError::InvalidField {
                field: "indexes.name",
                reason: format!("duplicate index {:?}", idx.name),
            });
        }
        validate_required_index_scope(idx.scope)?;
        validate_index_state(idx.state)?;
        if idx.key_levels.is_empty() || idx.key_levels.len() > MAX_KEY_COMPONENTS {
            return Err(ProtoError::CountOutOfBounds {
                field: "indexes.key_levels",
                count: idx.key_levels.len(),
                limit: MAX_KEY_COMPONENTS,
            });
        }
        let mut seen_levels = BTreeSet::new();
        for lvl in &idx.key_levels {
            validate_identifier("indexes.key_levels.name", &lvl.name)?;
            if !seen_levels.insert(lvl.name.as_str()) {
                return Err(ProtoError::InvalidField {
                    field: "indexes.key_levels.name",
                    reason: format!(
                        "duplicate index key level {:?} in index {:?}",
                        lvl.name, idx.name
                    ),
                });
            }
            validate_required_key_level_type("indexes.key_levels.level_type", lvl.level_type)?;
            if lvl.source_expr.is_empty() || lvl.source_expr.len() > MAX_JSON_POINTER_BYTES {
                return Err(ProtoError::InvalidField {
                    field: "indexes.key_levels.source_expr",
                    reason: "index source_expr must be non-empty and bounded".to_owned(),
                });
            }
        }
    }
    Ok(())
}

/// Validates a [`v1::EnsureConsumerRequest`] at the gRPC boundary.
pub fn validate_ensure_consumer_request(req: &v1::EnsureConsumerRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_identifier("consumer_group", &req.consumer_group)?;
    if req.principal.len() > 256 {
        return Err(ProtoError::PayloadTooLarge {
            field: "principal",
            size: req.principal.len(),
            limit: 256,
        });
    }
    Ok(())
}

/// Validates a [`v1::ListConsumersRequest`] at the gRPC boundary.
pub fn validate_list_consumers_request(req: &v1::ListConsumersRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    Ok(())
}

/// Validates a [`v1::DropConsumerRequest`] at the gRPC boundary.
pub fn validate_drop_consumer_request(req: &v1::DropConsumerRequest) -> Result<(), ProtoError> {
    let _ = validate_keyspace_ref(req.keyspace.as_ref())?;
    validate_identifier("consumer_group", &req.consumer_group)?;
    Ok(())
}
