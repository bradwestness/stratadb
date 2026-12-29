//! In-memory cache of active keyspace schemas for zero-I/O local secondary index checks on
//! hot write paths (`Put`, `Patch`, `Delete`, `Batch`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::{Arc, RwLock};

use strata_keys::KeyspaceId;
use strata_node::catalog::{IndexScope, IndexState, KeyspaceSchema, KeyspaceState};

struct CachedSchemaEntry {
    keyspace_id: KeyspaceId,
    schema_version: NonZeroU64,
    state_version: NonZeroU64,
    active_schema: Option<Arc<KeyspaceSchema>>,
}

/// Thread-safe, monotonically versioned cache of [`KeyspaceSchema`] records keyed by `(ns, ks)`.
///
/// Tracks `keyspace_id` so recreated keyspaces with lower version numbers replace stale entries,
/// and retains a non-active tombstone watermark so older in-flight reads cannot resurrect a
/// dropped keyspace schema.
#[derive(Default)]
pub struct KeyspaceSchemaCache {
    entries: RwLock<BTreeMap<(String, String), CachedSchemaEntry>>,
}

impl KeyspaceSchemaCache {
    /// Inserts or updates `schema` if its `keyspace_id` differs from the cached entry or its
    /// `(schema_version, state_version)` is at least as fresh for the same `keyspace_id`.
    pub fn upsert(&self, schema: KeyspaceSchema) {
        let key = (schema.namespace.clone(), schema.keyspace.clone());
        let mut guard = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = guard.get(&key)
            && existing.keyspace_id == schema.keyspace_id
            && (schema.schema_version, schema.state_version)
                < (existing.schema_version, existing.state_version)
        {
            return;
        }
        let keyspace_id = schema.keyspace_id;
        let schema_version = schema.schema_version;
        let state_version = schema.state_version;
        let active_schema = (schema.state == KeyspaceState::Active).then(|| Arc::new(schema));
        guard.insert(
            key,
            CachedSchemaEntry {
                keyspace_id,
                schema_version,
                state_version,
                active_schema,
            },
        );
    }

    /// Removes the cached schema and watermark for `(namespace, keyspace)` on physical purge.
    pub fn remove(&self, namespace: &str, keyspace: &str) {
        let mut guard = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(&(namespace.to_owned(), keyspace.to_owned()));
    }

    /// Returns the cached active schema for `(namespace, keyspace)`, if known.
    #[must_use]
    pub fn get(&self, namespace: &str, keyspace: &str) -> Option<Arc<KeyspaceSchema>> {
        let guard = self
            .entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .get(&(namespace.to_owned(), keyspace.to_owned()))
            .and_then(|entry| entry.active_schema.clone())
    }

    /// Returns the cached schema ONLY if it has at least one active or building `Local` index
    /// that must be maintained atomically on live mutations (`I11`).
    #[must_use]
    pub fn local_index_schema(
        &self,
        namespace: &str,
        keyspace: &str,
    ) -> Option<Arc<KeyspaceSchema>> {
        let schema = self.get(namespace, keyspace)?;
        let has_local = schema
            .indexes
            .iter()
            .any(|idx| idx.scope == IndexScope::Local && idx.state != IndexState::Dropping);
        has_local.then_some(schema)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use strata_keys::KeyspaceId;
    use strata_node::TierProfile;
    use strata_node::catalog::{
        FeedImagePolicy, IndexDef, IndexKeyLevelDef, IndexScope, IndexState, KeyLevelDef,
        KeyLevelKind, KeyspaceSchema, KeyspaceState,
    };
    use strata_node::coord::RetentionClass;

    use super::KeyspaceSchemaCache;

    fn make_schema(
        id: u32,
        schema_ver: u64,
        state_ver: u64,
        state: KeyspaceState,
        has_local: bool,
    ) -> KeyspaceSchema {
        let indexes = if has_local {
            vec![IndexDef {
                name: "by_status".to_owned(),
                scope: IndexScope::Local,
                key_levels: vec![
                    IndexKeyLevelDef {
                        name: "t".to_owned(),
                        level_type: KeyLevelKind::String,
                        source_expr: "$key.t".to_owned(),
                    },
                    IndexKeyLevelDef {
                        name: "status".to_owned(),
                        level_type: KeyLevelKind::String,
                        source_expr: "$.status".to_owned(),
                    },
                ],
                state: IndexState::Active,
            }]
        } else {
            Vec::new()
        };
        KeyspaceSchema {
            generation: NonZeroU64::MIN,
            keyspace_id: KeyspaceId::new(id).unwrap(),
            namespace: "shop".to_owned(),
            keyspace: "orders".to_owned(),
            schema_version: NonZeroU64::new(schema_ver).unwrap(),
            state_version: NonZeroU64::new(state_ver).unwrap(),
            state,
            purge_after_ms: None,
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::default(),
            key_levels: vec![KeyLevelDef {
                name: "t".to_owned(),
                level_type: KeyLevelKind::String,
            }],
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            default_ttl_s: None,
            indexes,
            updated_at_ms: 1,
        }
    }

    #[test]
    fn cache_retains_drop_watermark_and_accepts_recreated_keyspace_id() {
        let cache = KeyspaceSchemaCache::default();
        cache.upsert(make_schema(1, 3, 2, KeyspaceState::Active, true));
        assert!(cache.local_index_schema("shop", "orders").is_some());

        // Drop transitions state_version -> 3; stale Active (v3, s2) must NOT resurrect it.
        cache.upsert(make_schema(1, 3, 3, KeyspaceState::Dropped, true));
        assert!(cache.get("shop", "orders").is_none());
        cache.upsert(make_schema(1, 3, 2, KeyspaceState::Active, true));
        assert!(cache.get("shop", "orders").is_none());

        // Recreated keyspace gets a new keyspace_id (2) with schema_version = 1 and MUST replace.
        cache.upsert(make_schema(2, 1, 1, KeyspaceState::Active, true));
        let loaded = cache.local_index_schema("shop", "orders").unwrap();
        assert_eq!(loaded.keyspace_id, KeyspaceId::new(2).unwrap());
    }
}
