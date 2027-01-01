//! Consumer-group registry operations (`EnsureConsumer`, `ListConsumers`, `DropConsumer`,
//! throttled activity updates, and automatic idle TTL cleanup).

mod model;
#[cfg(test)]
mod tests;

use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{Clock, Env, ObjectPath, ObjectStore, PutMode, StoreError};

use crate::TierProfile;
use crate::coord::RetentionClass;

use super::{
    CatalogError, CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, create_keyspace_catalog,
    parse_catalog_path, validate_keyspace_name,
};

pub use model::{
    CONSUMER_ACTIVE_GUARD_MS, CONSUMER_ACTIVITY_THROTTLE_MS, CONSUMER_DROP_MARKER_TTL_MS,
    ConsumerDropMarker, ConsumerRecord, ConsumerSummary, DEFAULT_CONSUMER_GROUP_TTL_MS,
    DropConsumerReport, EnsureConsumerOutcome, EnsureConsumerParams, MAX_RECENT_PRINCIPALS,
    consumer_drop_marker_path, consumer_record_path, consumers_prefix, deadletter_keyspace_name,
    lease_keyspace_name,
};
use model::{
    check_drop_preconditions, compute_idle_expiry, deadletter_key_levels, decode_json,
    lease_key_levels, push_recent_principal, validate_consumer_target,
};

/// Idempotently registers a consumer group and provisions its `{ks}.leases.{consumer}` and
/// `{ks}.deadletter.{consumer}` internal keyspaces (`specs/proto.md` §5).
///
/// Returns `recreated = true` when an unexpired 30-day drop marker existed for this consumer.
pub async fn ensure_consumer<E: Env>(
    env: &E,
    params: EnsureConsumerParams,
) -> Result<EnsureConsumerOutcome, CatalogError> {
    validate_consumer_target(&params.namespace, &params.keyspace, &params.consumer)?;
    let lease_ks = lease_keyspace_name(&params.keyspace, &params.consumer);
    let deadletter_ks = deadletter_keyspace_name(&params.keyspace, &params.consumer);
    validate_keyspace_name(&params.namespace, &lease_ks)?;
    validate_keyspace_name(&params.namespace, &deadletter_ks)?;

    let store = env.primary_store();
    let now_ms = (env.clock().wall().0 / 1_000).max(1);
    let rec_path = consumer_record_path(
        params.generation,
        &params.namespace,
        &params.keyspace,
        &params.consumer,
    )?;
    let drop_path = consumer_drop_marker_path(
        params.generation,
        &params.namespace,
        &params.keyspace,
        &params.consumer,
    )?;

    let recreated = has_live_drop_marker(store, &drop_path, now_ms).await?;
    enforce_consumer_group_limit(store, &rec_path, &params).await?;
    let (record, created) = upsert_consumer_record(store, &rec_path, &params, now_ms).await?;

    provision_internal_keyspace(env, &params, &lease_ks, lease_key_levels()).await?;
    provision_internal_keyspace(env, &params, &deadletter_ks, deadletter_key_levels()).await?;
    delete_if_present(store, &drop_path).await?;

    Ok(EnsureConsumerOutcome {
        record,
        lease_keyspace: lease_ks,
        deadletter_keyspace: deadletter_ks,
        created,
        recreated: created && recreated,
    })
}

const MAX_CONSUMERS_PER_KEYSPACE: usize = 64;

async fn enforce_consumer_group_limit<S: ObjectStore>(
    store: &S,
    rec_path: &ObjectPath,
    params: &EnsureConsumerParams,
) -> Result<(), CatalogError> {
    if !matches!(store.head(rec_path).await, Err(StoreError::NotFound(_))) {
        return Ok(());
    }
    let prefix = consumers_prefix(params.generation, &params.namespace, &params.keyspace)?;
    let existing = store
        .list(Some(&prefix), None)
        .await?
        .into_iter()
        .filter(|m| is_direct_child_with_suffix(&prefix, &m.path, ".json"))
        .count();
    if existing >= MAX_CONSUMERS_PER_KEYSPACE {
        return Err(CatalogError::InvalidSchema(format!(
            "consumer group limit ({MAX_CONSUMERS_PER_KEYSPACE}) exceeded for {}/{}",
            params.namespace, params.keyspace
        )));
    }
    Ok(())
}

/// Lists all active consumer groups for `(namespace, keyspace)` with computed idle-drop metadata.
pub async fn list_consumers<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    now_ms: u64,
    consumer_group_ttl_ms: u64,
) -> Result<Vec<ConsumerSummary>, CatalogError> {
    let prefix = consumers_prefix(generation, namespace, keyspace)?;
    let metas = store.list(Some(&prefix), None).await?;
    let mut out = Vec::new();
    for meta in metas {
        if !is_direct_child_with_suffix(&prefix, &meta.path, ".json") {
            continue;
        }
        let obj = match store.get(&meta.path, None).await {
            Ok(o) => o,
            Err(StoreError::NotFound(_)) => continue,
            Err(err) => return Err(err.into()),
        };
        let record: ConsumerRecord = decode_json(&obj.bytes)?;
        let (drop_after_ms, drop_pending) =
            compute_idle_expiry(record.last_active_at_ms, now_ms, consumer_group_ttl_ms);
        out.push(ConsumerSummary {
            record,
            drop_after_ms,
            drop_pending,
        });
    }
    out.sort_by(|a, b| a.record.consumer.cmp(&b.record.consumer));
    Ok(out)
}

/// Immediately drops a consumer group and its internal lease/dead-letter keyspace metadata,
/// writing a 30-day `.dropped` marker (`specs/proto.md` §5).
///
/// Refuses with [`CatalogError::ConsumerInUse`] unless `force == true` when active within
/// `10 min` or when `dead_letter_count > 0`.
pub async fn drop_consumer<E: Env>(
    env: &E,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer: &str,
    force: bool,
) -> Result<DropConsumerReport, CatalogError> {
    validate_consumer_target(namespace, keyspace, consumer)?;
    let store = env.primary_store();
    let now_ms = (env.clock().wall().0 / 1_000).max(1);
    let rec_path = consumer_record_path(generation, namespace, keyspace, consumer)?;

    let obj = match store.get(&rec_path, None).await {
        Ok(o) => o,
        Err(StoreError::NotFound(_)) => {
            return Err(CatalogError::ConsumerNotFound {
                namespace: namespace.to_owned(),
                keyspace: keyspace.to_owned(),
                consumer: consumer.to_owned(),
            });
        }
        Err(err) => return Err(err.into()),
    };
    let record: ConsumerRecord = decode_json(&obj.bytes)?;
    if !force {
        check_drop_preconditions(&record, now_ms)?;
    }

    let marker = ConsumerDropMarker {
        generation,
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        consumer: consumer.to_owned(),
        dropped_at_ms: now_ms,
        expires_at_ms: now_ms.saturating_add(CONSUMER_DROP_MARKER_TTL_MS),
    };
    let drop_path = consumer_drop_marker_path(generation, namespace, keyspace, consumer)?;
    let marker_body = Bytes::from(serde_json::to_vec(&marker)?);
    write_drop_marker(store, &drop_path, marker_body).await?;
    delete_if_present(store, &rec_path).await?;

    let lease_ks = lease_keyspace_name(keyspace, consumer);
    let deadletter_ks = deadletter_keyspace_name(keyspace, consumer);
    delete_internal_keyspace_meta(store, generation, namespace, &lease_ks).await?;
    delete_internal_keyspace_meta(store, generation, namespace, &deadletter_ks).await?;

    Ok(DropConsumerReport {
        dropped: true,
        lease_keyspace: lease_ks,
        deadletter_keyspace: deadletter_ks,
    })
}

/// Records consumer-group activity (lag, dead-letter count, and principal) throttled to at most
/// once every `60 s` (`CONSUMER_ACTIVITY_THROTTLE_MS`). Returns `true` if updated on storage.
#[allow(clippy::too_many_arguments)]
pub async fn record_consumer_activity<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer: &str,
    principal: &str,
    lag: u64,
    dead_letter_count: u64,
    now_ms: u64,
) -> Result<bool, CatalogError> {
    let path = consumer_record_path(generation, namespace, keyspace, consumer)?;
    let obj = match store.get(&path, None).await {
        Ok(o) => o,
        Err(StoreError::NotFound(_)) => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    let mut record: ConsumerRecord = decode_json(&obj.bytes)?;
    if now_ms.saturating_sub(record.last_active_at_ms) < CONSUMER_ACTIVITY_THROTTLE_MS {
        return Ok(false);
    }
    record.last_active_at_ms = now_ms;
    record.lag = lag;
    record.dead_letter_count = dead_letter_count;
    push_recent_principal(&mut record.recent_principals, principal);
    let body = Bytes::from(serde_json::to_vec(&record)?);
    match store.put(&path, body, PutMode::Update(obj.token)).await {
        Ok(_) => Ok(true),
        Err(StoreError::Precondition(_) | StoreError::AlreadyExists(_)) => Ok(false),
        Err(err) => Err(err.into()),
    }
}

/// Automatically drops idle consumer groups whose inactivity exceeds `consumer_group_ttl_ms`
/// (`0` disables cleanup) and prunes expired 30-day `.dropped` markers.
pub async fn sweep_idle_consumers<E: Env>(
    env: &E,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer_group_ttl_ms: u64,
) -> Result<Vec<String>, CatalogError> {
    let store = env.primary_store();
    let now_ms = (env.clock().wall().0 / 1_000).max(1);
    let prefix = consumers_prefix(generation, namespace, keyspace)?;
    let metas = store.list(Some(&prefix), None).await?;
    let mut dropped = Vec::new();
    for meta in metas {
        if is_direct_child_with_suffix(&prefix, &meta.path, ".dropped") {
            prune_expired_drop_marker(store, &meta.path, now_ms).await?;
            continue;
        }
        if consumer_group_ttl_ms == 0 || !is_direct_child_with_suffix(&prefix, &meta.path, ".json")
        {
            continue;
        }
        let obj = match store.get(&meta.path, None).await {
            Ok(o) => o,
            Err(StoreError::NotFound(_)) => continue,
            Err(err) => return Err(err.into()),
        };
        let record: ConsumerRecord = decode_json(&obj.bytes)?;
        if now_ms.saturating_sub(record.last_active_at_ms) >= consumer_group_ttl_ms {
            match drop_consumer(env, generation, namespace, keyspace, &record.consumer, true).await
            {
                Ok(_) | Err(CatalogError::ConsumerNotFound { .. }) => {
                    dropped.push(record.consumer);
                }
                Err(err) => {
                    if dropped.is_empty() {
                        return Err(err);
                    }
                    break;
                }
            }
        }
    }
    dropped.sort();
    Ok(dropped)
}

async fn write_drop_marker<S: ObjectStore>(
    store: &S,
    drop_path: &ObjectPath,
    body: Bytes,
) -> Result<(), CatalogError> {
    match store.put(drop_path, body.clone(), PutMode::Create).await {
        Ok(_) => Ok(()),
        Err(StoreError::AlreadyExists(_)) => {
            let existing = store.get(drop_path, None).await?;
            let _ = store
                .put(drop_path, body, PutMode::Update(existing.token))
                .await?;
            Ok(())
        }
        Err(err) => Err(err.into()),
    }
}

async fn has_live_drop_marker<S: ObjectStore>(
    store: &S,
    drop_path: &ObjectPath,
    now_ms: u64,
) -> Result<bool, CatalogError> {
    let obj = match store.get(drop_path, None).await {
        Ok(o) => o,
        Err(StoreError::NotFound(_)) => return Ok(false),
        Err(err) => return Err(err.into()),
    };
    let marker: ConsumerDropMarker = decode_json(&obj.bytes)?;
    Ok(now_ms < marker.expires_at_ms)
}

async fn prune_expired_drop_marker<S: ObjectStore>(
    store: &S,
    drop_path: &ObjectPath,
    now_ms: u64,
) -> Result<(), CatalogError> {
    let obj = match store.get(drop_path, None).await {
        Ok(o) => o,
        Err(StoreError::NotFound(_)) => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    let marker: ConsumerDropMarker = decode_json(&obj.bytes)?;
    if now_ms >= marker.expires_at_ms {
        delete_if_present(store, drop_path).await?;
    }
    Ok(())
}

async fn upsert_consumer_record<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
    params: &EnsureConsumerParams,
    now_ms: u64,
) -> Result<(ConsumerRecord, bool), CatalogError> {
    if let Ok(obj) = store.get(path, None).await {
        let existing: ConsumerRecord = decode_json(&obj.bytes)?;
        return Ok((existing, false));
    }
    let mut principals = Vec::new();
    push_recent_principal(&mut principals, &params.principal);
    let record = ConsumerRecord {
        generation: params.generation,
        namespace: params.namespace.clone(),
        keyspace: params.keyspace.clone(),
        consumer: params.consumer.clone(),
        created_by: params.principal.clone(),
        recent_principals: principals,
        created_at_ms: now_ms,
        last_active_at_ms: now_ms,
        lag: 0,
        dead_letter_count: 0,
        dropping: false,
    };
    let body = Bytes::from(serde_json::to_vec(&record)?);
    match store.put(path, body, PutMode::Create).await {
        Ok(_) => Ok((record, true)),
        Err(StoreError::AlreadyExists(_)) => {
            let obj = store.get(path, None).await?;
            Ok((decode_json(&obj.bytes)?, false))
        }
        Err(err) => Err(err.into()),
    }
}

async fn provision_internal_keyspace<E: Env>(
    env: &E,
    params: &EnsureConsumerParams,
    internal_ks: &str,
    key_levels: Vec<KeyLevelDef>,
) -> Result<(), CatalogError> {
    let _ = create_keyspace_catalog(
        env,
        CreateKeyspaceParams {
            generation: params.generation,
            namespace: params.namespace.clone(),
            keyspace: internal_ks.to_owned(),
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::default(),
            key_levels,
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::New,
            default_ttl_s: None,
            indexes: Vec::new(),
            initial_partition_id: String::new(),
            owner_node_id: params.owner_node_id.clone(),
            replica_node_ids: params.replica_node_ids.clone(),
            if_not_exists: true,
        },
    )
    .await?;
    Ok(())
}

async fn delete_internal_keyspace_meta<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    internal_ks: &str,
) -> Result<(), CatalogError> {
    let prefix = parse_catalog_path(format!(
        "gen-{generation}/keyspaces/{namespace}/{internal_ks}"
    ))?;
    let metas = store.list(Some(&prefix), None).await?;
    for meta in metas {
        delete_if_present(store, &meta.path).await?;
    }
    Ok(())
}

async fn delete_if_present<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
) -> Result<(), CatalogError> {
    match store.delete(path).await {
        Ok(()) | Err(StoreError::NotFound(_)) => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn is_direct_child_with_suffix(prefix: &ObjectPath, path: &ObjectPath, suffix: &str) -> bool {
    let Some(rest) = path.as_str().strip_prefix(prefix.as_str()) else {
        return false;
    };
    let Some(file_name) = rest.strip_prefix('/') else {
        return false;
    };
    !file_name.contains('/') && file_name.ends_with(suffix)
}
