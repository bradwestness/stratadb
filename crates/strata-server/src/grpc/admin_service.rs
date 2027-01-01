//! Live `strata.v1.StrataAdmin` gRPC service (`Health`, `GetRouting`, keyspace catalog
//! operations, and fail-closed placeholders for upcoming schema/index phases).

use std::sync::Weak;

use strata_node::security::AccessLevel;
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::validate::validate_keyspace_ref;
use tonic::{Request, Response, Status};

use super::auth::extract_grpc_peer_info;
use super::data_service::replica_ops::ensure_not_read_replica;
use super::{ServerContext, map_proto_error, upgrade_active_ctx};

pub(crate) mod access_ops;
mod advice_ops;
pub(crate) mod catalog_ops;
mod consumer_ops;
pub(crate) mod dr_ops;
mod helpers;
mod ops_admin;
pub(crate) mod placement;
mod profile_switch;
mod schema_ops;
mod split_ops;
use advice_ops::get_index_advice_op;
use catalog_ops::{create_keyspace_op, describe_keyspace_op, get_routing_op, list_keyspaces_op};
use consumer_ops::{drop_consumer_op, ensure_consumer_op, list_consumers_op};
use dr_ops::{freeze_region_op, get_dr_status_op, promote_region_op};
use helpers::{auth_ks, auth_ns};
use ops_admin::{
    drain_node_op, get_upgrade_gate_op, restore_cluster_op, restore_to_point_op, scrub_op,
    set_upgrade_gate_op, unsafe_recover_op,
};
use schema_ops::{apply_schema_op, drop_keyspace_op, undrop_keyspace_op};
use split_ops::split_partition_op;

/// `strata.v1.StrataAdmin` tonic service adapter.
pub struct StrataAdminService {
    ctx: Weak<ServerContext>,
}

impl StrataAdminService {
    /// Creates a new admin control-plane service bound weakly to `ctx`.
    #[must_use]
    pub const fn new(ctx: Weak<ServerContext>) -> Self {
        Self { ctx }
    }
}

#[tonic::async_trait]
impl StrataAdmin for StrataAdminService {
    async fn get_routing(
        &self,
        request: Request<v1::GetRoutingRequest>,
    ) -> Result<Response<v1::GetRoutingResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        if *shutdown_rx.borrow() {
            return Err(Status::unavailable("server shutting down"));
        }
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let (namespace, keyspace) =
            validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, namespace, Some(keyspace), AccessLevel::Read)
            .await?;
        let resp =
            get_routing_op(&tracked.ctx, namespace, keyspace, &req, &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn create_keyspace(
        &self,
        request: Request<v1::CreateKeyspaceRequest>,
    ) -> Result<Response<v1::CreateKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let ks = req.spec.as_ref().and_then(|s| s.keyspace.as_ref());
        auth_ks(&tracked.ctx, &meta, &peer, ks, AccessLevel::Admin).await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = create_keyspace_op(&tracked.ctx, req, &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn describe_keyspace(
        &self,
        request: Request<v1::DescribeKeyspaceRequest>,
    ) -> Result<Response<v1::DescribeKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Read,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = describe_keyspace_op(&tracked.ctx, req, &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn list_keyspaces(
        &self,
        request: Request<v1::ListKeyspacesRequest>,
    ) -> Result<Response<v1::ListKeyspacesResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        auth_ns(
            &tracked.ctx,
            &meta,
            &peer,
            &req.namespace,
            AccessLevel::Read,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = list_keyspaces_op(&tracked.ctx, req, &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn apply_schema(
        &self,
        request: Request<v1::ApplySchemaRequest>,
    ) -> Result<Response<v1::ApplySchemaResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = auth_ns(
            &tracked.ctx,
            &meta,
            &peer,
            &req.namespace,
            AccessLevel::Admin,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = apply_schema_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn drop_keyspace(
        &self,
        request: Request<v1::DropKeyspaceRequest>,
    ) -> Result<Response<v1::DropKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Admin,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = drop_keyspace_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn undrop_keyspace(
        &self,
        request: Request<v1::UndropKeyspaceRequest>,
    ) -> Result<Response<v1::UndropKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Admin,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = undrop_keyspace_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn get_index_advice(
        &self,
        request: Request<v1::GetIndexAdviceRequest>,
    ) -> Result<Response<v1::GetIndexAdviceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Read,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = get_index_advice_op(&tracked.ctx, req, &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn split_partition(
        &self,
        request: Request<v1::SplitPartitionRequest>,
    ) -> Result<Response<v1::SplitPartitionResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Admin,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = split_partition_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn ensure_consumer(
        &self,
        request: Request<v1::EnsureConsumerRequest>,
    ) -> Result<Response<v1::EnsureConsumerResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Write,
        )
        .await?;
        ensure_not_read_replica(&tracked.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = ensure_consumer_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn list_consumers(
        &self,
        request: Request<v1::ListConsumersRequest>,
    ) -> Result<Response<v1::ListConsumersResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Read,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = list_consumers_op(&tracked.ctx, req, &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn drop_consumer(
        &self,
        request: Request<v1::DropConsumerRequest>,
    ) -> Result<Response<v1::DropConsumerResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = auth_ks(
            &tracked.ctx,
            &meta,
            &peer,
            req.keyspace.as_ref(),
            AccessLevel::Admin,
        )
        .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = drop_consumer_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn drain_node(
        &self,
        request: Request<v1::DrainNodeRequest>,
    ) -> Result<Response<v1::DrainNodeResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        ensure_not_read_replica(&tracked.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = drain_node_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn scrub(
        &self,
        request: Request<v1::ScrubRequest>,
    ) -> Result<Response<v1::ScrubResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        ensure_not_read_replica(&tracked.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = scrub_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn restore_to_point(
        &self,
        request: Request<v1::RestoreToPointRequest>,
    ) -> Result<Response<v1::RestoreToPointResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        ensure_not_read_replica(&tracked.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp =
            restore_to_point_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn restore_cluster(
        &self,
        request: Request<v1::RestoreClusterRequest>,
    ) -> Result<Response<v1::RestoreClusterResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        ensure_not_read_replica(&tracked.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = restore_cluster_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn unsafe_recover(
        &self,
        request: Request<v1::UnsafeRecoverRequest>,
    ) -> Result<Response<v1::UnsafeRecoverResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        ensure_not_read_replica(&tracked.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = Box::pin(unsafe_recover_op(
            &tracked.ctx,
            req,
            caller.as_ref(),
            &mut shutdown_rx,
        ))
        .await?;
        Ok(Response::new(resp))
    }

    async fn set_upgrade_gate(
        &self,
        request: Request<v1::SetUpgradeGateRequest>,
    ) -> Result<Response<v1::SetUpgradeGateResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        ensure_not_read_replica(&tracked.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp =
            set_upgrade_gate_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn get_upgrade_gate(
        &self,
        request: Request<v1::GetUpgradeGateRequest>,
    ) -> Result<Response<v1::GetUpgradeGateResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, _) = request.into_parts();
        tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = get_upgrade_gate_op(&tracked.ctx, &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn health(
        &self,
        _request: Request<v1::HealthRequest>,
    ) -> Result<Response<v1::HealthResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        Ok(Response::new(v1::HealthResponse {
            node_id: tracked.ctx.node_id.clone(),
            zone: tracked.ctx.zone.clone(),
            ready: tracked.ctx.is_ready() && !tracked.ctx.is_draining(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
        }))
    }

    async fn get_dr_status(
        &self,
        request: Request<v1::GetDrStatusRequest>,
    ) -> Result<Response<v1::GetDrStatusResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, _) = request.into_parts();
        tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        let resp = get_dr_status_op(&tracked.ctx).await?;
        Ok(Response::new(resp))
    }

    async fn freeze_region(
        &self,
        request: Request<v1::FreezeRegionRequest>,
    ) -> Result<Response<v1::FreezeRegionResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = freeze_region_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn promote_region(
        &self,
        request: Request<v1::PromoteRegionRequest>,
    ) -> Result<Response<v1::PromoteRegionResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let caller = tracked
            .ctx
            .authorize_grpc_cluster_admin(&meta, &peer)
            .await?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = promote_region_op(&tracked.ctx, req, caller.as_ref(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }
}

#[cfg(test)]
mod tests;
