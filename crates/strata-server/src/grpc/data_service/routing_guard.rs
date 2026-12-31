//! `MOVED` key-range checks and structured `NOT_OWNER` redirect builders for `StrataDataService`.

use strata_node::catalog::{
    CatalogError, KeyspaceSchema, KeyspaceState, decode_hex, is_internal_keyspace,
    load_keyspace_schema, load_latest_routing,
};
use strata_node::coord::{PartitionHead, PartitionState, load_head};
use strata_substrate::{Clock, Env, MonoTime};
use tonic::Status;

use crate::grpc::admin_service::catalog_ops::{
    resolve_node_addr, routing_table_to_proto_partitions,
};
use crate::grpc::auth::is_consumer_internal_keyspace;
use crate::grpc::status::internal_keyspace_status;
use crate::grpc::{
    ServerContext, map_catalog_error, moved_status, not_owner_status, wait_for_shutdown,
};

/// Rejects direct client writes targeting engine-maintained internal keyspaces such as
/// `{ks}.{index}` with `INVALID_ARGUMENT` (`INTERNAL_KEYSPACE`, `specs/proto.md` §1.5),
/// while allowing authorized consumer `{ks}.leases.{c}` and `{ks}.deadletter.{c}` writes.
pub(crate) fn ensure_writable_keyspace(namespace: &str, keyspace: &str) -> Result<(), Status> {
    if is_internal_keyspace(keyspace) && !is_consumer_internal_keyspace(keyspace) {
        return Err(internal_keyspace_status(namespace, keyspace));
    }
    Ok(())
}

pub(super) async fn authorize_read(
    ctx: &ServerContext,
    meta: &tonic::metadata::MetadataMap,
    peer: &crate::grpc::auth::GrpcPeerInfo,
    ns: &str,
    ks: &str,
) -> Result<(), Status> {
    ctx.authorize_grpc(
        meta,
        peer,
        ns,
        Some(ks),
        strata_node::security::AccessLevel::Read,
    )
    .await?;
    Ok(())
}

pub(super) async fn authorize_write(
    ctx: &ServerContext,
    meta: &tonic::metadata::MetadataMap,
    peer: &crate::grpc::auth::GrpcPeerInfo,
    ns: &str,
    ks: &str,
) -> Result<(), Status> {
    ctx.authorize_grpc(
        meta,
        peer,
        ns,
        Some(ks),
        strata_node::security::AccessLevel::Write,
    )
    .await?;
    ensure_writable_keyspace(ns, ks)?;
    super::replica_ops::ensure_not_read_replica(ctx)
}

/// Monotonically versioned cache of the hosted keyspace's soft-drop state keyed by
/// [`KeyspaceSchema::state_version`], preventing stale reads from clobbering newer drops/undrops.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct KeyspaceDropCache {
    state_version: u64,
    purge_after_ms: Option<u64>,
    refreshed_at: Option<MonoTime>,
}

impl KeyspaceDropCache {
    fn apply(&mut self, state_version: u64, purge_after_ms: Option<u64>, now: MonoTime) {
        if state_version >= self.state_version {
            self.state_version = state_version;
            self.purge_after_ms = purge_after_ms;
            self.refreshed_at = Some(now);
        }
    }
}

/// Rejects data/feed operations against a soft-dropped keyspace with `NOT_FOUND`
/// (`KEYSPACE_DROPPED` + `purge_after` metadata, `specs/proto.md` §5).
pub(crate) async fn ensure_active_keyspace(ctx: &ServerContext) -> Result<(), Status> {
    ensure_active_keyspace_for(ctx, &ctx.namespace, &ctx.keyspace).await
}

/// Rejects operations against soft-dropped `(namespace, keyspace)` with `NOT_FOUND`.
pub(crate) async fn ensure_active_keyspace_for(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
) -> Result<(), Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_keyspace_schema(
            ctx.env.primary_store(),
            ctx.generation(),
            namespace,
            keyspace,
        ) => res,
    };
    let is_primary = namespace == ctx.namespace && keyspace == ctx.keyspace;
    match res {
        Ok((schema, _)) => {
            ctx.index_schemas.upsert(schema.clone());
            let dropped =
                (schema.state != KeyspaceState::Active).then(|| schema.purge_after_ms.unwrap_or(0));
            if is_primary {
                update_cached_drop_state_from_schema(ctx, &schema);
            }
            ctx.partitions
                .set_keyspace_dropped(namespace, keyspace, dropped)
                .await;
            if schema.state == KeyspaceState::Dropped {
                return Err(map_catalog_error(&CatalogError::KeyspaceDropped {
                    namespace: schema.namespace,
                    keyspace: schema.keyspace,
                    purge_after_ms: schema.purge_after_ms.unwrap_or(0),
                }));
            }
            if schema.state == KeyspaceState::Purging {
                return Err(map_catalog_error(&CatalogError::KeyspacePurging {
                    namespace: schema.namespace,
                    keyspace: schema.keyspace,
                    purge_after_ms: schema.purge_after_ms.unwrap_or(0),
                }));
            }
            Ok(())
        }
        Err(err @ CatalogError::KeyspaceNotFound { .. }) => {
            if is_primary {
                update_cached_drop_state(ctx, 0, None);
                ctx.partitions
                    .set_keyspace_dropped(namespace, keyspace, None)
                    .await;
                return Ok(());
            }
            ctx.partitions
                .set_keyspace_dropped(namespace, keyspace, None)
                .await;
            Err(map_catalog_error(&err))
        }
        Err(err) => Err(map_catalog_error(&err)),
    }
}

/// Refreshes the hosted keyspace's cached soft-drop state from object storage on startup and
/// background ticks so followers and restarted nodes converge after cross-node drops/undrops.
pub(crate) async fn refresh_keyspace_drop_cache(ctx: &ServerContext) {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return;
    }
    let res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => return,
        res = load_keyspace_schema(
            ctx.env.primary_store(),
            ctx.generation(),
            &ctx.namespace,
            &ctx.keyspace,
        ) => res,
    };
    match res {
        Ok((schema, _)) => {
            ctx.index_schemas.upsert(schema.clone());
            update_cached_drop_state_from_schema(ctx, &schema);
        }
        Err(CatalogError::KeyspaceNotFound { .. }) => update_cached_drop_state(ctx, 0, None),
        Err(_) => {}
    }
}

/// Enforces keyspace active state on `Get` without stalling hot `Eventual` local reads on object
/// storage I/O: `Eventual` checks the versioned in-memory drop cache populated on startup, updated
/// synchronously by `DropKeyspace`/`UndropKeyspace`/`ApplySchema`/strong RPCs, and refreshed
/// periodically in the background.
pub(super) async fn ensure_active_keyspace_for_get(
    ctx: &ServerContext,
    consistency: i32,
) -> Result<(), Status> {
    if consistency == strata_proto::v1::ReadConsistency::Eventual as i32 {
        let dropped = ctx
            .keyspace_drop_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .purge_after_ms;
        if let Some(purge_after_ms) = dropped {
            return Err(map_catalog_error(&CatalogError::KeyspaceDropped {
                namespace: ctx.namespace.clone(),
                keyspace: ctx.keyspace.clone(),
                purge_after_ms,
            }));
        }
        return Ok(());
    }
    ensure_active_keyspace(ctx).await
}

pub(crate) fn update_cached_drop_state_from_schema(ctx: &ServerContext, schema: &KeyspaceSchema) {
    let dropped =
        (schema.state != KeyspaceState::Active).then(|| schema.purge_after_ms.unwrap_or(0));
    update_cached_drop_state(ctx, schema.state_version.get(), dropped);
}

pub(crate) fn update_cached_drop_state(
    ctx: &ServerContext,
    state_version: u64,
    purge_after_ms: Option<u64>,
) {
    let now = ctx.env.clock().now();
    let mut cache = ctx
        .keyspace_drop_cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    cache.apply(state_version, purge_after_ms, now);
}

/// Returns `true` when `head` is split or any target key lies outside `head.range`.
pub(super) fn head_rejects_keys(head: &PartitionHead, keys: &[&[u8]]) -> bool {
    if head.state == PartitionState::Split {
        return true;
    }
    let Some(range) = &head.range else {
        return false;
    };
    let Ok(min_key) = decode_hex(&range.min_key_hex) else {
        return true;
    };
    let Ok(max_key) = decode_hex(&range.max_key_hex) else {
        return true;
    };
    keys.iter()
        .any(|key| *key < min_key.as_ref() || (!max_key.is_empty() && *key >= max_key.as_ref()))
}

/// Checks `MOVED` range for non-eventual `Get` reads without stalling eventual replica reads.
pub(super) async fn check_get_keys_in_range(
    ctx: &ServerContext,
    key: &[u8],
    consistency: i32,
) -> Result<(), Status> {
    if consistency == strata_proto::v1::ReadConsistency::Eventual as i32 {
        return Ok(());
    }
    check_owner_keys_in_range(ctx, &[key]).await
}

/// Checks whether the mounted owner partition's key range covers `keys`, returning a structured
/// `FAILED_PRECONDITION (MOVED)` redirect with fresh routing partitions if not.
pub(super) async fn check_owner_keys_in_range(
    ctx: &ServerContext,
    keys: &[&[u8]],
) -> Result<(), Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let Some(store_handle) = ctx.owner_store().await else {
        return Ok(());
    };
    let rejected_head = {
        let lock_fut = store_handle.lock();
        let guard = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown_rx) => {
                return Err(Status::unavailable("server shutting down"));
            }
            guard = lock_fut => guard,
        };
        let head = guard.owner().head();
        head_rejects_keys(head, keys).then(|| head.clone())
    };
    if let Some(head) = rejected_head {
        return Err(build_moved_status(ctx, &head).await);
    }
    Ok(())
}

/// Builds a structured `MOVED` status populated with the latest catalog routing table when
/// available, or the partition's current head route as fallback.
pub(super) async fn build_moved_status(ctx: &ServerContext, head: &PartitionHead) -> Status {
    build_moved_status_for(ctx, &ctx.namespace, &ctx.keyspace, head).await
}

/// Builds a structured `MOVED` status populated with the latest catalog routing table for
/// `(namespace, keyspace)`.
pub(super) async fn build_moved_status_for(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    head: &PartitionHead,
) -> Status {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let store = ctx.env.primary_store();
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => None,
        res = load_latest_routing(store, ctx.generation(), namespace, keyspace) => {
            res.ok().map(|(table, _)| table)
        }
    };
    let (routing_version, partitions) = match loaded {
        Some(table) => {
            let ver = table.version.get();
            let routes = routing_table_to_proto_partitions(ctx, &table).unwrap_or_default();
            (ver, routes)
        }
        None => (head.revision, Vec::new()),
    };
    moved_status(
        routing_version,
        partitions,
        format!(
            "key is outside partition {:?} range (state={:?})",
            head.partition_id, head.state
        ),
    )
}

/// Builds a structured `NOT_OWNER` status with the current owner node and replica hints from
/// `partitions/{pid}/head`.
pub(super) async fn build_not_owner_status(ctx: &ServerContext) -> Status {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let head = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => None,
        res = load_head(ctx.env.primary_store(), &ctx.partition_id) => res.ok().map(|(h, _)| h),
    };
    let (owner_node, replica_hints) = match head {
        Some(head) => {
            let owner = resolve_node_addr(ctx, &head.owner);
            let hints = head
                .replicas
                .iter()
                .map(|id| resolve_node_addr(ctx, id))
                .collect();
            (owner, hints)
        }
        None => (String::new(), Vec::new()),
    };
    not_owner_status(
        owner_node,
        replica_hints,
        format!(
            "node {:?} is not the active owner for partition {:?}",
            ctx.node_id, ctx.partition_id
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::KeyspaceDropCache;
    use strata_substrate::MonoTime;

    #[test]
    fn drop_cache_ignores_stale_lower_state_versions() {
        let mut cache = KeyspaceDropCache::default();
        cache.apply(2, Some(9_999), MonoTime(100));
        assert_eq!(cache.state_version, 2);
        assert_eq!(cache.purge_after_ms, Some(9_999));

        // Stale Active read (v1) must NOT clobber newer Dropped state (v2).
        cache.apply(1, None, MonoTime(200));
        assert_eq!(cache.state_version, 2);
        assert_eq!(cache.purge_after_ms, Some(9_999));

        // Newer Undrop (v3) advances cache to Active.
        cache.apply(3, None, MonoTime(300));
        assert_eq!(cache.state_version, 3);
        assert_eq!(cache.purge_after_ms, None);

        // Stale Dropped read (v2) must NOT re-poison newer Active state (v3).
        cache.apply(2, Some(9_999), MonoTime(400));
        assert_eq!(cache.state_version, 3);
        assert_eq!(cache.purge_after_ms, None);
    }
}
