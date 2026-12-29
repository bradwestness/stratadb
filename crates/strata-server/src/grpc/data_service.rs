//! Live `strata.v1.StrataData` gRPC service backed by [`strata_node::doc::PartitionDocumentStore`].

use std::sync::{Arc, Weak};

use strata_node::doc::PartitionDocumentStore;
use strata_node::security::AccessLevel;
use strata_proto::v1;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::validate::{
    validate_batch_request, validate_delete_request, validate_get_request, validate_patch_request,
    validate_put_request,
};
use tokio::sync::{Mutex, OwnedMutexGuard, watch};
use tonic::{Request, Response, Status};

use super::convert::{
    batch_request_from_proto, batch_result_to_proto, delete_request_from_proto,
    delete_result_to_proto, ensure_hosted_keyspace, patch_request_from_proto,
    patch_result_to_proto, put_request_from_proto, put_result_to_proto, stored_doc_to_proto,
    tuple_key_to_encoded_bytes,
};
use crate::archive_runtime::durability::DEGRADED_WAIT_LIMIT;

use super::auth::extract_grpc_peer_info;
use super::mutation_durability::{MutationArchive, OwnerStore};
use super::status::degraded_archive_unavailable;
use super::{ServerContext, map_doc_error, map_proto_error, upgrade_active_ctx, wait_for_shutdown};

mod dynamic;
mod dynamic_scan;
mod get_many;
mod mutation;
mod oblog;
mod reads;
pub(crate) mod routing_guard;
mod scan;
mod snapshot;
use mutation::mutate_with_reads;
pub(super) use reads::ReadRounds;
use routing_guard::{
    build_not_owner_status, check_get_keys_in_range, check_owner_keys_in_range,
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

async fn require_owner_store(
    ctx: &ServerContext,
) -> Result<Arc<Mutex<PartitionDocumentStore>>, Status> {
    if let Some(store) = ctx.owner_store().await {
        return Ok(store);
    }
    Err(build_not_owner_status(ctx).await)
}

async fn lock_owner_store_or_shutdown(
    ctx: &ServerContext,
) -> Result<OwnedMutexGuard<PartitionDocumentStore>, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let store_handle = require_owner_store(ctx).await?;
    let lock_fut = store_handle.lock_owned();
    tokio::pin!(lock_fut);
    let mut guard = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        guard = &mut lock_fut => guard,
    };
    if ctx.is_shutting_down() {
        return Err(Status::unavailable("server shutting down"));
    }
    ctx.flush_pending_external_wall(&mut guard);
    Ok(guard)
}

async fn run_store_op_or_cancel<T>(
    cancel_rx: &mut watch::Receiver<bool>,
    op: impl Future<Output = T>,
) -> Result<T, Status> {
    if *cancel_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(cancel_rx) => Err(Status::unavailable("server shutting down")),
        res = op => Ok(res),
    }
}

pub(super) async fn lock_mutation_store(
    ctx: &ServerContext,
    durability: v1::Durability,
    may_replay: bool,
) -> Result<(OwnerStore<'_>, MutationArchive<'_>), Status> {
    let mut archive = MutationArchive::new(ctx, durability).await?;
    let owner = mutation::admit_mutation_store(ctx, &mut archive, may_replay).await?;
    Ok((owner, archive))
}

pub(super) async fn run_mutation_op<T>(
    ctx: &ServerContext,
    bound_recovery: bool,
    op: impl Future<Output = T>,
) -> Result<T, Status> {
    let mut force_cancel = ctx.subscribe_force_cancel();
    tokio::pin!(op);
    let operation = async {
        if bound_recovery {
            tokio::time::timeout(DEGRADED_WAIT_LIMIT, &mut op)
                .await
                .map_err(|_| degraded_archive_unavailable())
        } else {
            Ok(op.await)
        }
    };
    run_store_op_or_cancel(&mut force_cancel, operation).await?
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
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        validate_get_request(&req).map_err(|e| map_proto_error(&e))?;
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        let encoded_key = tuple_key_to_encoded_bytes(req.key.as_ref())?;
        if tracked.ctx.partitions.has_keyspace(ns, ks).await {
            return dynamic::dynamic_get(&tracked.ctx, ns, ks, encoded_key, req.consistency).await;
        }
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        routing_guard::ensure_active_keyspace_for_get(&tracked.ctx, req.consistency).await?;
        check_get_keys_in_range(&tracked.ctx, &encoded_key, req.consistency).await?;
        if let Some(stateless) = tracked.ctx.stateless.read().await.clone() {
            let resp =
                oblog::oblog_get(&tracked.ctx, &stateless, encoded_key, req.consistency).await?;
            return Ok(Response::new(resp));
        }
        execute_local_get(&tracked.ctx, encoded_key, req.consistency).await
    }

    async fn put(
        &self,
        request: Request<v1::PutRequest>,
    ) -> Result<Response<v1::PutResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        validate_put_request(&req).map_err(|e| map_proto_error(&e))?;
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Write)
            .await?;
        if tracked.ctx.partitions.has_keyspace(ns, ks).await {
            let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
            let (domain_req, return_previous) = put_request_from_proto(req, true)?;
            return dynamic::dynamic_put(
                &tracked.ctx,
                &ns_owned,
                &ks_owned,
                domain_req,
                return_previous,
            )
            .await;
        }
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        ensure_active_keyspace(&tracked.ctx).await?;
        let durability = req.durability();
        let (domain_req, return_previous) = put_request_from_proto(req, true)?;
        check_owner_keys_in_range(&tracked.ctx, &[&domain_req.key]).await?;
        if let Some(stateless) = tracked.ctx.stateless.read().await.clone() {
            let resp =
                oblog::oblog_put(&tracked.ctx, &stateless, domain_req, return_previous).await?;
            return Ok(Response::new(resp));
        }
        let (result, mutation, mut archive) = mutate_with_reads(
            &tracked.ctx,
            durability,
            domain_req.idempotency_key.is_some(),
            &domain_req,
            |store, env, req, reads, archive| {
                Box::pin(
                    store.put_with_reads(env, req, Some(reads), |owner| archive.admit_write(owner)),
                )
            },
        )
        .await?;
        let version = Some(result.version);
        archive.classify_commit(mutation.store.owner().head(), version);
        drop(mutation);
        let mut resp = put_result_to_proto(result, return_previous)?;
        resp.achieved_durability = archive.confirm(version).await?;
        Ok(Response::new(resp))
    }

    async fn patch(
        &self,
        request: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        validate_patch_request(&req).map_err(|e| map_proto_error(&e))?;
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Write)
            .await?;
        if tracked.ctx.partitions.has_keyspace(ns, ks).await {
            let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
            let domain_req = patch_request_from_proto(req, true)?;
            return dynamic::dynamic_patch(&tracked.ctx, &ns_owned, &ks_owned, domain_req).await;
        }
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        ensure_active_keyspace(&tracked.ctx).await?;
        let durability = req.durability();
        let domain_req = patch_request_from_proto(req, true)?;
        check_owner_keys_in_range(&tracked.ctx, &[&domain_req.key]).await?;
        let (result, mutation, mut archive) =
            mutate_with_reads(
                &tracked.ctx,
                durability,
                domain_req.idempotency_key.is_some(),
                &domain_req,
                |store, env, req, reads, archive| {
                    Box::pin(store.patch_with_reads(env, req, Some(reads), |owner| {
                        archive.admit_write(owner)
                    }))
                },
            )
            .await?;
        let version = Some(result.version);
        archive.classify_commit(mutation.store.owner().head(), version);
        drop(mutation);
        let mut resp = patch_result_to_proto(result)?;
        resp.achieved_durability = archive.confirm(version).await?;
        Ok(Response::new(resp))
    }

    async fn delete(
        &self,
        request: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        validate_delete_request(&req).map_err(|e| map_proto_error(&e))?;
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Write)
            .await?;
        if tracked.ctx.partitions.has_keyspace(ns, ks).await {
            let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
            let domain_req = delete_request_from_proto(req, true)?;
            return dynamic::dynamic_delete(&tracked.ctx, &ns_owned, &ks_owned, domain_req).await;
        }
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        ensure_active_keyspace(&tracked.ctx).await?;
        let durability = req.durability();
        let domain_req = delete_request_from_proto(req, true)?;
        check_owner_keys_in_range(&tracked.ctx, &[&domain_req.key]).await?;
        if let Some(stateless) = tracked.ctx.stateless.read().await.clone() {
            let resp = oblog::oblog_delete(&tracked.ctx, &stateless, domain_req).await?;
            return Ok(Response::new(resp));
        }
        let (result, mutation, mut archive) =
            mutate_with_reads(
                &tracked.ctx,
                durability,
                domain_req.idempotency_key.is_some(),
                &domain_req,
                |store, env, req, reads, archive| {
                    Box::pin(store.delete_with_reads(env, req, Some(reads), |owner| {
                        archive.admit_write(owner)
                    }))
                },
            )
            .await?;
        let version = result.commit_version;
        archive.classify_commit(mutation.store.owner().head(), version);
        drop(mutation);
        let mut resp = delete_result_to_proto(result)?;
        resp.achieved_durability = archive.confirm(version).await?;
        Ok(Response::new(resp))
    }

    async fn batch(
        &self,
        request: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        validate_batch_request(&req).map_err(|e| map_proto_error(&e))?;
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Write)
            .await?;
        if tracked.ctx.partitions.has_keyspace(ns, ks).await {
            let (ns_owned, ks_owned) = (ns.to_owned(), ks.to_owned());
            let (domain_req, return_previous_flags) = batch_request_from_proto(req)?;
            return dynamic::dynamic_batch(
                &tracked.ctx,
                &ns_owned,
                &ks_owned,
                domain_req,
                &return_previous_flags,
            )
            .await;
        }
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        ensure_active_keyspace(&tracked.ctx).await?;
        let durability = req.durability();
        let (domain_req, return_previous_flags) = batch_request_from_proto(req)?;
        let batch_keys: Vec<&[u8]> = domain_req
            .ops
            .iter()
            .map(strata_node::doc::BatchMutation::key)
            .collect();
        check_owner_keys_in_range(&tracked.ctx, &batch_keys).await?;
        let (result, mutation, mut archive) =
            mutate_with_reads(
                &tracked.ctx,
                durability,
                domain_req.idempotency_key.is_some(),
                &domain_req,
                |store, env, req, reads, archive| {
                    Box::pin(store.batch_with_reads(env, req, Some(reads), |owner| {
                        archive.admit_write(owner)
                    }))
                },
            )
            .await?;
        let version = Some(result.version);
        archive.classify_commit(mutation.store.owner().head(), version);
        drop(mutation);
        let mut resp = batch_result_to_proto(result, &return_previous_flags)?;
        resp.achieved_durability = archive.confirm(version).await?;
        Ok(Response::new(resp))
    }

    async fn scan(
        &self,
        request: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        scan::handle_scan(&tracked.ctx, req).await
    }

    async fn get_many(
        &self,
        request: Request<v1::GetManyRequest>,
    ) -> Result<Response<Self::GetManyStream>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let peer = extract_grpc_peer_info(&request);
        let (meta, _, req) = request.into_parts();
        let (ns, ks) = ks_ref_parts(req.keyspace.as_ref(), &tracked.ctx);
        tracked
            .ctx
            .authorize_grpc(&meta, &peer, ns, Some(ks), AccessLevel::Read)
            .await?;
        get_many::handle_get_many(&tracked.ctx, req).await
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
    }
}

fn ks_ref_parts<'a>(
    ks_ref: Option<&'a v1::KeyspaceRef>,
    ctx: &'a ServerContext,
) -> (&'a str, &'a str) {
    let ns = ks_ref
        .map(|k| k.namespace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE);
    let ks = ks_ref
        .map(|k| k.keyspace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(ctx.keyspace.as_str());
    (ns, ks)
}

#[cfg(test)]
mod tests;
