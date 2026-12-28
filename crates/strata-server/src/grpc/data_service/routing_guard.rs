//! `MOVED` key-range checks and structured `NOT_OWNER` redirect builders for `StrataDataService`.

use std::num::NonZeroU64;

use strata_node::catalog::{decode_hex, ensure_keyspace_active, load_latest_routing};
use strata_node::coord::{PartitionHead, PartitionState, load_head};
use strata_substrate::Env;
use tonic::Status;

use crate::grpc::admin_service::catalog_ops::{
    resolve_node_addr, routing_table_to_proto_partitions,
};
use crate::grpc::{
    ServerContext, map_catalog_error, moved_status, not_owner_status, wait_for_shutdown,
};

/// Rejects data/feed operations against a soft-dropped keyspace with `NOT_FOUND`
/// (`KEYSPACE_DROPPED` + `purge_after` metadata, `specs/proto.md` §5).
pub(crate) async fn ensure_active_keyspace(ctx: &ServerContext) -> Result<(), Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = ensure_keyspace_active(
            ctx.env.primary_store(),
            NonZeroU64::MIN,
            &ctx.namespace,
            &ctx.keyspace,
        ) => res,
    };
    res.map(|_| ()).map_err(|e| map_catalog_error(&e))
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
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let store = ctx.env.primary_store();
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => None,
        res = load_latest_routing(store, NonZeroU64::MIN, &ctx.namespace, &ctx.keyspace) => {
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
