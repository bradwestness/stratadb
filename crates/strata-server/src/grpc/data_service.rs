//! Live `strata.v1.StrataData` gRPC service backed by [`strata_node::doc::PartitionDocumentStore`].

use std::sync::{Arc, Weak};

use strata_node::security::AccessLevel;
use strata_proto::v1;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::validate::{
    validate_batch_request, validate_delete_request, validate_get_request, validate_patch_request,
    validate_put_request,
};
use tonic::{Request, Response, Status};

use super::auth::extract_grpc_peer_info;
use super::convert::{
    batch_request_from_proto, delete_request_from_proto, ensure_hosted_keyspace,
    patch_request_from_proto, put_request_from_proto, stored_doc_to_proto,
    tuple_key_to_encoded_bytes,
};
#[cfg(test)]
use super::mutation_durability::MutationArchive;
use super::mutation_durability::OwnerStore;
use super::{ServerContext, map_doc_error, map_proto_error, upgrade_active_ctx};

mod aggregate;
mod delete_range;
mod dynamic;
mod dynamic_get_many;
mod dynamic_scan;
mod get_many;
mod history;
mod index_scan;
mod index_write;
mod mutation;
pub(crate) mod oblog;
mod reads;
pub(crate) mod replica_ops;
pub(crate) mod routing_guard;
pub(super) mod scan;
pub(super) mod snapshot;
mod telemetry;
mod warm_follower_read;
use crate::observability::RpcMethod;
pub(super) use reads::ReadRounds;
use routing_guard::{
    authorize_read, authorize_write, check_get_keys_in_range, check_owner_keys_in_range,
    ensure_active_keyspace,
};

/// `strata.v1.StrataData` tonic service adapter.
pub struct StrataDataService {
    ctx: Weak<ServerContext>,
}

impl StrataDataService {
    /// Creates a new client data-plane service bound weakly to `ctx`.
    #[must_use]
    pub const fn new(ctx: Weak<ServerContext>) -> Self {
        Self { ctx }
    }
}

#[cfg(test)]
pub(super) use mutation::{lock_mutation_store, run_mutation_op};
use mutation::{lock_owner_store_or_shutdown, run_store_op_or_cancel};

async fn has_dynamic_read_ks(ctx: &ServerContext, ns: &str, ks: &str) -> bool {
    ctx.partitions.has_keyspace(ns, ks).await
        || ctx.partitions.has_passive_keyspace(ns, ks).await
        || ctx.warm_followers.has_keyspace(ns, ks).await
}

fn ensure_primary_hosted(ctx: &ServerContext, ks: Option<&v1::KeyspaceRef>) -> Result<(), Status> {
    ensure_hosted_keyspace(ks, &ctx.namespace, &ctx.keyspace)
}

async fn execute_local_get(
    ctx: &Arc<ServerContext>,
    encoded_key: bytes::Bytes,
    consistency: i32,
) -> Result<Response<v1::GetResponse>, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let read = if consistency == v1::ReadConsistency::Eventual as i32 {
        run_store_op_or_cancel(&mut shutdown_rx, reads::capture_eventual(ctx, &encoded_key))
            .await??
    } else {
        ctx.read_rounds.capture(ctx, encoded_key).await?
    };
    let read_position = read.position().0;
    let doc = run_store_op_or_cancel(&mut shutdown_rx, read.resolve())
        .await?
        .map_err(|err| map_doc_error(&err))?;
    let proto_doc = doc.map(stored_doc_to_proto).transpose()?;
    Ok(Response::new(v1::GetResponse {
        document: proto_doc,
        read_position,
    }))
}

#[tonic::async_trait]
impl StrataData for StrataDataService {
    type GetManyStream = get_many::GetManyStream;
    type SnapshotStream = snapshot::SnapshotStream;
    async fn get(
        &self,
        request: Request<v1::GetRequest>,
    ) -> Result<Response<v1::GetResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_read(
            &ctx,
            RpcMethod::Get,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                validate_get_request(&req).map_err(|e| map_proto_error(&e))?;
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_read(&tracked.ctx, &meta, &peer, ns, ks).await?;
                let encoded_key = tuple_key_to_encoded_bytes(req.key.as_ref())?;
                if tracked.ctx.is_read_replica() {
                    return replica_ops::handle_replica_get(
                        &tracked.ctx,
                        req.keyspace.as_ref(),
                        encoded_key,
                        req.as_of_micros,
                        req.consistency,
                    )
                    .await;
                }
                if let Some(as_of_micros) = req.as_of_micros {
                    return history::handle_get_as_of(
                        &tracked.ctx,
                        req.keyspace.as_ref(),
                        ns,
                        ks,
                        encoded_key,
                        as_of_micros,
                        req.consistency,
                    )
                    .await;
                }
                if has_dynamic_read_ks(&tracked.ctx, ns, ks).await {
                    return dynamic::dynamic_get(
                        &tracked.ctx,
                        ns,
                        ks,
                        encoded_key,
                        req.consistency,
                    )
                    .await;
                }
                ensure_primary_hosted(&tracked.ctx, req.keyspace.as_ref())?;
                routing_guard::ensure_active_keyspace_for_get(&tracked.ctx, req.consistency)
                    .await?;
                check_get_keys_in_range(&tracked.ctx, &encoded_key, req.consistency).await?;
                if let Some(stateless) = tracked.ctx.stateless.read().await.clone() {
                    let resp =
                        oblog::oblog_get(&tracked.ctx, &stateless, encoded_key, req.consistency)
                            .await?;
                    return Ok(Response::new(resp));
                }
                execute_local_get(&tracked.ctx, encoded_key, req.consistency).await
            }),
        )
        .await
    }

    async fn put(
        &self,
        request: Request<v1::PutRequest>,
    ) -> Result<Response<v1::PutResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_write(
            &ctx,
            RpcMethod::Put,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                validate_put_request(&req).map_err(|e| map_proto_error(&e))?;
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_write(&tracked.ctx, &meta, &peer, ns, ks).await?;
                if tracked.ctx.partitions.has_keyspace(ns, ks).await {
                    let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
                    let durability = req.durability();
                    let (domain_req, return_previous) = put_request_from_proto(req, true)?;
                    return dynamic::dynamic_put(
                        &tracked.ctx,
                        &ns_owned,
                        &ks_owned,
                        durability,
                        domain_req,
                        return_previous,
                    )
                    .await;
                }
                warm_follower_read::maybe_redirect_warm_write(&tracked.ctx, ns, ks).await?;
                ensure_primary_hosted(&tracked.ctx, req.keyspace.as_ref())?;
                ensure_active_keyspace(&tracked.ctx).await?;
                let durability = req.durability();
                let (domain_req, return_previous) = put_request_from_proto(req, true)?;
                check_owner_keys_in_range(&tracked.ctx, &[&domain_req.key]).await?;
                index_write::execute_primary_put(
                    &tracked.ctx,
                    durability,
                    domain_req,
                    return_previous,
                )
                .await
            }),
        )
        .await
    }

    async fn patch(
        &self,
        request: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_write(
            &ctx,
            RpcMethod::Patch,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                validate_patch_request(&req).map_err(|e| map_proto_error(&e))?;
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_write(&tracked.ctx, &meta, &peer, ns, ks).await?;
                if tracked.ctx.partitions.has_keyspace(ns, ks).await {
                    let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
                    let durability = req.durability();
                    let domain_req = patch_request_from_proto(req, true)?;
                    return dynamic::dynamic_patch(
                        &tracked.ctx,
                        &ns_owned,
                        &ks_owned,
                        durability,
                        domain_req,
                    )
                    .await;
                }
                warm_follower_read::maybe_redirect_warm_write(&tracked.ctx, ns, ks).await?;
                ensure_primary_hosted(&tracked.ctx, req.keyspace.as_ref())?;
                ensure_active_keyspace(&tracked.ctx).await?;
                let durability = req.durability();
                let domain_req = patch_request_from_proto(req, true)?;
                check_owner_keys_in_range(&tracked.ctx, &[&domain_req.key]).await?;
                index_write::execute_primary_patch(&tracked.ctx, durability, domain_req).await
            }),
        )
        .await
    }

    async fn delete(
        &self,
        request: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_write(
            &ctx,
            RpcMethod::Delete,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                validate_delete_request(&req).map_err(|e| map_proto_error(&e))?;
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_write(&tracked.ctx, &meta, &peer, ns, ks).await?;
                if tracked.ctx.partitions.has_keyspace(ns, ks).await {
                    let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
                    let durability = req.durability();
                    let domain_req = delete_request_from_proto(req, true)?;
                    return dynamic::dynamic_delete(
                        &tracked.ctx,
                        &ns_owned,
                        &ks_owned,
                        durability,
                        domain_req,
                    )
                    .await;
                }
                warm_follower_read::maybe_redirect_warm_write(&tracked.ctx, ns, ks).await?;
                ensure_primary_hosted(&tracked.ctx, req.keyspace.as_ref())?;
                ensure_active_keyspace(&tracked.ctx).await?;
                let durability = req.durability();
                let domain_req = delete_request_from_proto(req, true)?;
                check_owner_keys_in_range(&tracked.ctx, &[&domain_req.key]).await?;
                index_write::execute_primary_delete(&tracked.ctx, durability, domain_req).await
            }),
        )
        .await
    }

    async fn delete_range(
        &self,
        request: Request<v1::DeleteRangeRequest>,
    ) -> Result<Response<v1::DeleteRangeResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_write(
            &ctx,
            RpcMethod::Delete,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                let (ns, ks) = strata_proto::validate::validate_keyspace_ref(req.keyspace.as_ref())
                    .map_err(|e| crate::grpc::map_proto_error(&e))?;
                authorize_write(&tracked.ctx, &meta, &peer, ns, ks).await?;
                delete_range::handle_delete_range(&tracked.ctx, ns, ks, &req).await
            }),
        )
        .await
    }

    async fn batch(
        &self,
        request: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_write(
            &ctx,
            RpcMethod::Batch,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                validate_batch_request(&req).map_err(|e| map_proto_error(&e))?;
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_write(&tracked.ctx, &meta, &peer, ns, ks).await?;
                if tracked.ctx.partitions.has_keyspace(ns, ks).await {
                    let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
                    let durability = req.durability();
                    let (domain_req, return_previous_flags) = batch_request_from_proto(req)?;
                    return dynamic::dynamic_batch(
                        &tracked.ctx,
                        &ns_owned,
                        &ks_owned,
                        durability,
                        domain_req,
                        &return_previous_flags,
                    )
                    .await;
                }
                warm_follower_read::maybe_redirect_warm_write(&tracked.ctx, ns, ks).await?;
                ensure_primary_hosted(&tracked.ctx, req.keyspace.as_ref())?;
                ensure_active_keyspace(&tracked.ctx).await?;
                let durability = req.durability();
                let (domain_req, return_previous_flags) = batch_request_from_proto(req)?;
                let batch_keys: Vec<&[u8]> = domain_req
                    .ops
                    .iter()
                    .map(strata_node::doc::BatchMutation::key)
                    .collect();
                check_owner_keys_in_range(&tracked.ctx, &batch_keys).await?;
                index_write::execute_primary_batch(
                    &tracked.ctx,
                    durability,
                    domain_req,
                    &return_previous_flags,
                )
                .await
            }),
        )
        .await
    }

    async fn scan(
        &self,
        request: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_read(
            &ctx,
            RpcMethod::Scan,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_read(&tracked.ctx, &meta, &peer, ns, ks).await?;
                scan::handle_scan(&tracked.ctx, req).await
            }),
        )
        .await
    }

    async fn get_many(
        &self,
        request: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_read(
            &ctx,
            RpcMethod::GetMany,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_read(&tracked.ctx, &meta, &peer, ns, ks).await?;
                get_many::handle_get_many(&tracked.ctx, req).await
            }),
        )
        .await
    }

    async fn explain(
        &self,
        request: Request<v1::ExplainRequest>,
    ) -> Result<Response<v1::ExplainResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        let resp = scan::handle_explain(&tracked.ctx, req).await?;
        Ok(Response::new(resp))
    }

    async fn snapshot(
        &self,
        request: Request<v1::SnapshotRequest>,
    ) -> Result<Response<Self::SnapshotStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_read(
            &ctx,
            RpcMethod::Snapshot,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                let verified = tracked
                    .ctx
                    .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
                    .await?;
                routing_guard::ensure_active_keyspace_for(&tracked.ctx, ns, ks).await?;
                let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
                snapshot::snapshot_op(
                    tracked,
                    ns_owned,
                    ks_owned,
                    req,
                    verified.and_then(|v| v.effective_expires_at_s),
                )
                .await
            }),
        )
        .await
    }

    async fn history(
        &self,
        request: Request<v1::HistoryRequest>,
    ) -> Result<Response<v1::HistoryResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_read(
            &ctx,
            RpcMethod::History,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_read(&tracked.ctx, &meta, &peer, ns, ks).await?;
                history::handle_history(&tracked.ctx, req).await
            }),
        )
        .await
    }

    async fn aggregate(
        &self,
        request: Request<v1::AggregateRequest>,
    ) -> Result<Response<v1::AggregateResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let ctx = Arc::clone(&tracked.ctx);
        telemetry::observe_read(
            &ctx,
            RpcMethod::Aggregate,
            Box::pin(async move {
                let peer = extract_grpc_peer_info(&request);
                let (meta, _, req) = request.into_parts();
                let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
                authorize_read(&tracked.ctx, &meta, &peer, ns, ks).await?;
                aggregate::handle_aggregate(&tracked.ctx, req).await
            }),
        )
        .await
    }
}

use index_write::ks_ref_parts;

#[cfg(test)]
mod tests;
