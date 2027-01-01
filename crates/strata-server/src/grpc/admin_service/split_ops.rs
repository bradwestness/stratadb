//! `StrataAdmin::SplitPartition` RPC handler backed by `strata_node::split`, immediately
//! mounting and activating the resulting child partitions live on the owning node.

use std::collections::BTreeMap;

use strata_node::catalog::{CatalogError, KeyspaceSchema, KeyspaceState, load_keyspace_schema};
use strata_node::split::{SplitRequest, execute_metadata_only_split, execute_stateless_split};
use strata_proto::v1;
use strata_proto::validate::{validate_keyspace_ref, validate_split_partition_request};
use strata_substrate::Env;
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::auth::VerifiedCaller;
use crate::grpc::{
    ServerContext, map_catalog_error, map_proto_error, map_split_error, not_owner_status,
    wait_for_shutdown,
};

pub(super) async fn split_partition_op(
    ctx: &ServerContext,
    req: v1::SplitPartitionRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::SplitPartitionResponse, Status> {
    validate_split_partition_request(&req).map_err(|e| map_proto_error(&e))?;
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;

    let schema = load_active_split_schema(ctx, namespace, keyspace, shutdown_rx).await?;
    let group_depth = schema
        .as_ref()
        .and_then(|s| (s.group_depth > 0).then_some(s.group_depth as usize));

    let crash_after = ctx
        .test_hooks()
        .filter(|h| h.snapshot().held_splits.contains(&req.partition_id))
        .map(|_| strata_node::split::SplitCrashPoint::AfterSealBeforeChildManifests);
    let split_req = SplitRequest {
        generation: ctx.generation(),
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        left_child_id: req.left_child_id,
        right_child_id: req.right_child_id,
        group_depth,
        explicit_split_key: req.split_key,
        right_child_owner: None,
        crash_after,
    };

    let outcome = execute_split_on_target(
        ctx,
        namespace,
        keyspace,
        &req.partition_id,
        split_req,
        shutdown_rx,
    )
    .await?;
    ctx.partitions
        .mount_split_children(ctx, namespace, keyspace, schema.as_ref(), &outcome)
        .await
        .map_err(|err| Status::internal(format!("mount split child partitions: {err}")))?;

    let mut details = BTreeMap::new();
    details.insert("left_child_id".to_owned(), outcome.left_child_id.clone());
    details.insert("right_child_id".to_owned(), outcome.right_child_id.clone());
    details.insert(
        "routing_version".to_owned(),
        outcome.routing_version.get().to_string(),
    );
    super::helpers::emit_admin_audit(
        ctx,
        caller,
        strata_node::ops::AuditAction::SplitPartition,
        format!("{namespace}/{keyspace}/{}", outcome.parent_partition_id),
        "partition split".to_owned(),
        "split".to_owned(),
        details,
    )
    .await;

    Ok(v1::SplitPartitionResponse {
        parent_partition_id: outcome.parent_partition_id,
        left_child_id: outcome.left_child_id,
        right_child_id: outcome.right_child_id,
        split_key: outcome.split_key,
        seal_position: outcome.seal_position.0,
        routing_version: outcome.routing_version.get(),
    })
}

async fn load_active_split_schema(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Option<KeyspaceSchema>, Status> {
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_keyspace_schema(ctx.env.primary_store(), ctx.generation(), namespace, keyspace) => res,
    };
    match loaded {
        Ok((schema, _)) => match schema.state {
            KeyspaceState::Active => Ok(Some(schema)),
            KeyspaceState::Dropped => Err(map_catalog_error(&CatalogError::KeyspaceDropped {
                namespace: schema.namespace,
                keyspace: schema.keyspace,
                purge_after_ms: schema.purge_after_ms.unwrap_or(0),
            })),
            KeyspaceState::Purging => Err(map_catalog_error(&CatalogError::KeyspacePurging {
                namespace: schema.namespace,
                keyspace: schema.keyspace,
                purge_after_ms: schema.purge_after_ms.unwrap_or(0),
            })),
        },
        Err(CatalogError::KeyspaceNotFound { .. })
            if namespace == ctx.namespace && keyspace == ctx.keyspace =>
        {
            Ok(None)
        }
        Err(err) => Err(map_catalog_error(&err)),
    }
}

async fn execute_split_on_target(
    ctx: &ServerContext,
    namespace: &str,
    keyspace: &str,
    partition_id: &str,
    split_req: SplitRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<strata_node::split::SplitOutcome, Status> {
    if let Some(part) = ctx.partitions.find_by_id(partition_id).await {
        return execute_dynamic_split(ctx, &part, namespace, keyspace, split_req, shutdown_rx)
            .await;
    }
    if namespace != ctx.namespace || keyspace != ctx.keyspace || partition_id != ctx.partition_id {
        return Err(Status::not_found(format!(
            "partition {namespace}/{keyspace}/{partition_id} is not hosted on this node"
        )));
    }
    execute_primary_split(ctx, split_req, shutdown_rx).await
}

async fn execute_dynamic_split(
    ctx: &ServerContext,
    part: &crate::grpc::partitions::MountedPartition,
    namespace: &str,
    keyspace: &str,
    split_req: SplitRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<strata_node::split::SplitOutcome, Status> {
    if part.namespace != namespace || part.keyspace != keyspace {
        return Err(Status::not_found(format!(
            "partition {namespace}/{keyspace}/{} is not hosted on this node",
            part.partition_id
        )));
    }
    let (res, stepped_down) = if let Some(stateless) = part.as_stateless() {
        run_stateless_split_locked(ctx, stateless, split_req, shutdown_rx).await?
    } else if let Some((env, _, store_arc)) = part.as_full() {
        run_full_split_locked(ctx, env.as_ref(), store_arc, split_req, shutdown_rx).await?
    } else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    if res.is_err() && stepped_down {
        ctx.partitions
            .deactivate_in_keyspace(namespace, keyspace, &part.partition_id)
            .await;
    }
    res
}

async fn execute_primary_split(
    ctx: &ServerContext,
    split_req: SplitRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<strata_node::split::SplitOutcome, Status> {
    if let Some(stateless) = ctx.stateless.read().await.clone() {
        let (res, _) = run_stateless_split_locked(ctx, &stateless, split_req, shutdown_rx).await?;
        return res;
    }
    let Some(store_handle) = ctx.owner_store().await else {
        return Err(not_owner_status(
            String::new(),
            Vec::new(),
            format!(
                "node {:?} does not own partition {:?}",
                ctx.node_id, ctx.partition_id
            ),
        ));
    };
    let (res, _) =
        run_full_split_locked(ctx, ctx.env.as_ref(), &store_handle, split_req, shutdown_rx).await?;
    res
}

async fn run_stateless_split_locked(
    ctx: &ServerContext,
    stateless: &crate::grpc::StatelessRuntime,
    split_req: SplitRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(Result<strata_node::split::SplitOutcome, Status>, bool), Status> {
    let mut guard = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        guard = stateless.owner.lock() => guard,
    };
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut force_cancel) => {
            Err(Status::unavailable("server shutting down"))
        }
        res = execute_stateless_split(ctx.env.as_ref(), &mut guard, split_req) => {
            res.map_err(|e| map_split_error(&e))
        }
    };
    Ok((res, guard.is_stepped_down()))
}

async fn run_full_split_locked<E: strata_substrate::SharedPrimaryStore>(
    ctx: &ServerContext,
    env: &E,
    store_arc: &tokio::sync::Mutex<strata_node::doc::PartitionDocumentStore>,
    split_req: SplitRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(Result<strata_node::split::SplitOutcome, Status>, bool), Status> {
    let mut guard = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        guard = store_arc.lock() => guard,
    };
    let mut force_cancel = ctx.subscribe_force_cancel();
    let res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut force_cancel) => {
            Err(Status::unavailable("server shutting down"))
        }
        res = execute_metadata_only_split(env, &mut guard, split_req) => {
            res.map_err(|e| map_split_error(&e))
        }
    };
    Ok((res, guard.owner().is_stepped_down()))
}
