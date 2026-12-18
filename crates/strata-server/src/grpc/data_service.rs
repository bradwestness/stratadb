//! Live `strata.v1.StrataData` gRPC service backed by [`strata_node::doc::PartitionDocumentStore`].

use std::sync::{Arc, Weak};

use strata_node::doc::{DocError, DocumentVersion, PartitionDocumentStore};
use strata_proto::v1;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::validate::{
    validate_batch_request, validate_delete_request, validate_get_request, validate_patch_request,
    validate_put_request,
};
use tokio::sync::{Mutex, OwnedMutexGuard, SemaphorePermit, watch};
use tonic::{Request, Response, Status};

use crate::archive_runtime::durability::ArchiveDurability;

use super::convert::{
    batch_request_from_proto, batch_result_to_proto, delete_request_from_proto,
    delete_result_to_proto, ensure_hosted_keyspace, patch_request_from_proto,
    patch_result_to_proto, put_request_from_proto, put_result_to_proto, stored_doc_to_proto,
    tuple_key_to_encoded_bytes,
};
use super::{ServerContext, map_doc_error, map_proto_error, upgrade_active_ctx, wait_for_shutdown};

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
    ctx.owner_store().await.ok_or_else(|| {
        Status::failed_precondition(format!(
            "node {:?} is not the active owner for partition {:?}",
            ctx.node_id, ctx.partition_id
        ))
    })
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

async fn run_store_op_or_cancel<T, F>(
    cancel_rx: &mut watch::Receiver<bool>,
    op: F,
) -> Result<T, Status>
where
    F: Future<Output = Result<T, DocError>>,
{
    if *cancel_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    tokio::select! {
        biased;
        () = wait_for_shutdown(cancel_rx) => Err(Status::unavailable("server shutting down")),
        res = op => res.map_err(|e| map_doc_error(&e)),
    }
}

async fn lock_mutation_store(
    ctx: &ServerContext,
    durability: v1::Durability,
) -> Result<
    (
        OwnedMutexGuard<PartitionDocumentStore>,
        Option<SemaphorePermit<'_>>,
    ),
    Status,
> {
    let admission = (durability == v1::Durability::Archived)
        .then(|| ctx.archive_durability.admit())
        .transpose()?;
    let store = lock_owner_store_or_shutdown(ctx).await?;
    if admission.is_some() {
        ArchiveDurability::check_profile(store.owner().head().tier_profile)?;
    }
    Ok((store, admission))
}

fn new_write_admission(
    ctx: &ServerContext,
    durability: v1::Durability,
) -> impl FnOnce() -> bool + '_ {
    move || {
        durability != v1::Durability::Archived
            || (ctx.archive_durability.accepts_new_writes() && !ctx.is_shutting_down())
    }
}

async fn confirm_durability(
    ctx: &ServerContext,
    durability: v1::Durability,
    version: Option<DocumentVersion>,
) -> Result<i32, Status> {
    if durability == v1::Durability::Archived {
        if let Some(version) = version {
            ctx.archive_durability.wait(ctx, version).await?;
        }
        Ok(v1::Durability::Archived as i32)
    } else {
        Ok(v1::Durability::Replicated as i32)
    }
}

#[tonic::async_trait]
impl StrataData for StrataDataService {
    async fn get(
        &self,
        request: Request<v1::GetRequest>,
    ) -> Result<Response<v1::GetResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        validate_get_request(&req).map_err(|e| map_proto_error(&e))?;
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        if req.consistency == v1::ReadConsistency::Eventual as i32 {
            return Err(Status::unimplemented(
                "eventual read consistency is not yet supported; use READ_CONSISTENCY_LINEARIZABLE",
            ));
        }
        let encoded_key = tuple_key_to_encoded_bytes(req.key.as_ref())?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let mut store = lock_owner_store_or_shutdown(&tracked.ctx).await?;
        let doc = run_store_op_or_cancel(
            &mut shutdown_rx,
            store.get(tracked.ctx.env.as_ref(), &encoded_key),
        )
        .await?;
        let proto_doc = doc.map(stored_doc_to_proto).transpose()?;
        Ok(Response::new(v1::GetResponse {
            document: proto_doc,
        }))
    }

    async fn put(
        &self,
        request: Request<v1::PutRequest>,
    ) -> Result<Response<v1::PutResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        validate_put_request(&req).map_err(|e| map_proto_error(&e))?;
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        let durability = req.durability();
        let (domain_req, return_previous) = put_request_from_proto(req, true)?;
        let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
        let (mut store, _admission) = lock_mutation_store(&tracked.ctx, durability).await?;
        let result = run_store_op_or_cancel(
            &mut force_cancel_rx,
            store.put_with_admission(
                tracked.ctx.env.as_ref(),
                domain_req,
                new_write_admission(&tracked.ctx, durability),
            ),
        )
        .await?;
        drop(store);
        let version = Some(result.version);
        let mut resp = put_result_to_proto(result, return_previous)?;
        resp.achieved_durability = confirm_durability(&tracked.ctx, durability, version).await?;
        Ok(Response::new(resp))
    }

    async fn patch(
        &self,
        request: Request<v1::PatchRequest>,
    ) -> Result<Response<v1::PatchResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        validate_patch_request(&req).map_err(|e| map_proto_error(&e))?;
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        let durability = req.durability();
        let domain_req = patch_request_from_proto(req, true)?;
        let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
        let (mut store, _admission) = lock_mutation_store(&tracked.ctx, durability).await?;
        let result = run_store_op_or_cancel(
            &mut force_cancel_rx,
            store.patch_with_admission(
                tracked.ctx.env.as_ref(),
                domain_req,
                new_write_admission(&tracked.ctx, durability),
            ),
        )
        .await?;
        drop(store);
        let version = Some(result.version);
        let mut resp = patch_result_to_proto(result)?;
        resp.achieved_durability = confirm_durability(&tracked.ctx, durability, version).await?;
        Ok(Response::new(resp))
    }

    async fn delete(
        &self,
        request: Request<v1::DeleteRequest>,
    ) -> Result<Response<v1::DeleteResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        validate_delete_request(&req).map_err(|e| map_proto_error(&e))?;
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        let durability = req.durability();
        let domain_req = delete_request_from_proto(req, true)?;
        let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
        let (mut store, _admission) = lock_mutation_store(&tracked.ctx, durability).await?;
        let result = run_store_op_or_cancel(
            &mut force_cancel_rx,
            store.delete_with_admission(
                tracked.ctx.env.as_ref(),
                domain_req,
                new_write_admission(&tracked.ctx, durability),
            ),
        )
        .await?;
        drop(store);
        let version = result.commit_version;
        let mut resp = delete_result_to_proto(result)?;
        resp.achieved_durability = confirm_durability(&tracked.ctx, durability, version).await?;
        Ok(Response::new(resp))
    }

    async fn batch(
        &self,
        request: Request<v1::BatchRequest>,
    ) -> Result<Response<v1::BatchResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let req = request.into_inner();
        validate_batch_request(&req).map_err(|e| map_proto_error(&e))?;
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        let durability = req.durability();
        let (domain_req, return_previous_flags) = batch_request_from_proto(req)?;
        let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
        let (mut store, _admission) = lock_mutation_store(&tracked.ctx, durability).await?;
        let result = run_store_op_or_cancel(
            &mut force_cancel_rx,
            store.batch_with_admission(
                tracked.ctx.env.as_ref(),
                domain_req,
                new_write_admission(&tracked.ctx, durability),
            ),
        )
        .await?;
        drop(store);
        let version = Some(result.version);
        let mut resp = batch_result_to_proto(result, &return_previous_flags)?;
        resp.achieved_durability = confirm_durability(&tracked.ctx, durability, version).await?;
        Ok(Response::new(resp))
    }

    async fn scan(
        &self,
        _request: Request<v1::ScanRequest>,
    ) -> Result<Response<v1::ScanResponse>, Status> {
        Err(Status::unimplemented(
            "Scan is not yet implemented (planned for Phase 3)",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use strata_host::{TonicPeerTransport, TonicTransportConfig};
    use strata_substrate::memory::MemoryObjectStore;
    use tokio::sync::Notify;
    use tonic::Code;

    use crate::env::{ConfiguredObjectStore, ServerEnv};

    use super::*;

    fn make_test_ctx() -> Arc<ServerContext> {
        let env = Arc::new(ServerEnv::new(
            ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
            None,
            TonicPeerTransport::new(TonicTransportConfig::default()),
        ));
        Arc::new(ServerContext::new(
            "node-1".to_owned(),
            "zone-a".to_owned(),
            "http://127.0.0.1:9000".to_owned(),
            "p0".to_owned(),
            "default".to_owned(),
            "default".to_owned(),
            env,
            None,
        ))
    }

    #[test]
    fn fresh_archived_write_admission_observes_graceful_shutdown() {
        let ctx = make_test_ctx();
        assert!(new_write_admission(&ctx, v1::Durability::Archived)());
        let pending_admission = new_write_admission(&ctx, v1::Durability::Archived);
        ctx.trigger_shutdown();
        assert!(ctx.archive_durability.accepts_new_writes());
        assert!(!pending_admission());
        assert!(new_write_admission(&ctx, v1::Durability::Replicated)());
    }

    #[tokio::test]
    async fn run_store_op_cancels_stalled_read_on_shutdown_and_unblocks_drain() {
        let ctx = make_test_ctx();
        let tracked = upgrade_active_ctx(&Arc::downgrade(&ctx)).expect("track rpc");
        let op_entered = Arc::new(Notify::new());
        let release_op = Arc::new(Notify::new());

        let entered = op_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();

        let entered_flag = Arc::clone(&op_entered);
        let release_flag = Arc::clone(&release_op);
        let rpc_task = tokio::spawn(async move {
            let tracked = tracked;
            let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
            run_store_op_or_cancel(&mut shutdown_rx, async move {
                entered_flag.notify_waiters();
                release_flag.notified().await;
                Ok::<(), DocError>(())
            })
            .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered)
            .await
            .expect("read op must start");
        assert_eq!(ctx.in_flight_rpcs(), 1);

        ctx.trigger_shutdown();
        tokio::time::timeout(Duration::from_secs(2), ctx.drain_rpcs())
            .await
            .expect("drain_rpcs must not hang on stalled read");

        let status = tokio::time::timeout(Duration::from_secs(2), rpc_task)
            .await
            .expect("rpc task completes")
            .expect("rpc task joined")
            .expect_err("stalled read must fail closed on shutdown");
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(ctx.in_flight_rpcs(), 0);
    }

    #[tokio::test]
    async fn run_store_op_mutation_completes_during_graceful_shutdown_window() {
        let ctx = make_test_ctx();
        let tracked = upgrade_active_ctx(&Arc::downgrade(&ctx)).expect("track rpc");
        let op_entered = Arc::new(Notify::new());
        let release_op = Arc::new(Notify::new());

        let entered = op_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();

        let entered_flag = Arc::clone(&op_entered);
        let release_flag = Arc::clone(&release_op);
        let healthy_task = tokio::spawn(async move {
            let tracked = tracked;
            let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
            run_store_op_or_cancel(&mut force_cancel_rx, async move {
                entered_flag.notify_waiters();
                release_flag.notified().await;
                Ok::<u64, DocError>(42)
            })
            .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered)
            .await
            .expect("healthy mutation must start");
        ctx.trigger_shutdown();
        tokio::task::yield_now().await;
        assert_eq!(
            ctx.in_flight_rpcs(),
            1,
            "graceful shutdown must allow in-flight mutation to finish during drain window"
        );

        release_op.notify_waiters();
        let res = tokio::time::timeout(Duration::from_secs(2), healthy_task)
            .await
            .expect("healthy mutation completes")
            .expect("healthy task joined")
            .expect("healthy mutation succeeds during grace period");
        assert_eq!(res, 42);
        tokio::time::timeout(Duration::from_secs(2), ctx.drain_rpcs())
            .await
            .expect("drain completes");
    }

    #[tokio::test]
    async fn run_store_op_cancels_stalled_mutation_on_force_cancel_and_unblocks_drain() {
        let ctx = make_test_ctx();
        let tracked = upgrade_active_ctx(&Arc::downgrade(&ctx)).expect("track rpc");
        let op_entered = Arc::new(Notify::new());
        let release_op = Arc::new(Notify::new());

        let entered = op_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();

        let entered_flag = Arc::clone(&op_entered);
        let release_flag = Arc::clone(&release_op);
        let stalled_task = tokio::spawn(async move {
            let tracked = tracked;
            let mut force_cancel_rx = tracked.ctx.subscribe_force_cancel();
            run_store_op_or_cancel(&mut force_cancel_rx, async move {
                entered_flag.notify_waiters();
                release_flag.notified().await;
                Ok::<(), DocError>(())
            })
            .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered)
            .await
            .expect("stalled mutation must start");
        ctx.trigger_force_cancel();
        assert!(ctx.is_shutting_down());
        tokio::time::timeout(Duration::from_secs(2), ctx.drain_rpcs())
            .await
            .expect("drain_rpcs must not hang after force_cancel");

        let status = tokio::time::timeout(Duration::from_secs(2), stalled_task)
            .await
            .expect("stalled mutation task completes")
            .expect("stalled task joined")
            .expect_err("stalled mutation must fail closed on force_cancel");
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(ctx.in_flight_rpcs(), 0);
    }
}
