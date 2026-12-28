//! `StrataAdmin::SplitPartition` RPC handler backed by `strata_node::split`.

use std::num::NonZeroU64;

use strata_node::catalog::load_keyspace_schema;
use strata_node::split::{SplitRequest, execute_metadata_only_split};
use strata_proto::v1;
use strata_proto::validate::{validate_keyspace_ref, validate_split_partition_request};
use strata_substrate::Env;
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::{
    ServerContext, map_proto_error, map_split_error, not_owner_status, wait_for_shutdown,
};

const DEFAULT_GENERATION: NonZeroU64 = NonZeroU64::MIN;

pub(super) async fn split_partition_op(
    ctx: &ServerContext,
    req: v1::SplitPartitionRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::SplitPartitionResponse, Status> {
    validate_split_partition_request(&req).map_err(|e| map_proto_error(&e))?;
    let (namespace, keyspace) =
        validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    if namespace != ctx.namespace
        || keyspace != ctx.keyspace
        || req.partition_id != ctx.partition_id
    {
        return Err(Status::not_found(format!(
            "partition {}/{}/{} is not hosted on this node",
            namespace, keyspace, req.partition_id
        )));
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

    let group_depth = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_keyspace_schema(ctx.env.primary_store(), DEFAULT_GENERATION, namespace, keyspace) => {
            res.ok().and_then(|(s, _)| (s.group_depth > 0).then_some(s.group_depth as usize))
        }
    };

    let mut guard = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        guard = store_handle.lock() => guard,
    };

    let split_req = SplitRequest {
        generation: DEFAULT_GENERATION,
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        left_child_id: req.left_child_id,
        right_child_id: req.right_child_id,
        group_depth,
        explicit_split_key: req.split_key,
        right_child_owner: None,
        crash_after: None,
    };
    let outcome = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = execute_metadata_only_split(ctx.env.as_ref(), &mut guard, split_req) => {
            res.map_err(|e| map_split_error(&e))?
        }
    };
    Ok(v1::SplitPartitionResponse {
        parent_partition_id: outcome.parent_partition_id,
        left_child_id: outcome.left_child_id,
        right_child_id: outcome.right_child_id,
        split_key: outcome.split_key,
        seal_position: outcome.seal_position.0,
        routing_version: outcome.routing_version.get(),
    })
}
