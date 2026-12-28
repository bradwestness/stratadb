//! Live `strata.v1.StrataAdmin` gRPC service (`Health`, `GetRouting`, keyspace catalog
//! operations, and fail-closed placeholders for upcoming schema/index phases).

use std::sync::Weak;

use strata_node::coord::{PartitionHead, load_head};
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_proto::validate::validate_keyspace_ref;
use strata_substrate::{Env, ObjectStore, VersionToken};
use tokio::sync::watch;
use tonic::{Request, Response, Status};

use super::{
    ServerContext, map_coord_error, map_proto_error, upgrade_active_ctx, wait_for_shutdown,
};

mod advice_ops;
pub(crate) mod catalog_ops;
mod consumer_ops;
mod ops_admin;
mod schema_ops;
mod split_ops;
use advice_ops::get_index_advice_op;
use catalog_ops::{
    create_keyspace_op, describe_keyspace_op, get_routing_from_catalog, list_keyspaces_op,
    single_head_route,
};
use consumer_ops::{drop_consumer_op, ensure_consumer_op, list_consumers_op};
use ops_admin::{
    drain_node_op, restore_cluster_op, restore_to_point_op, scrub_op, unsafe_recover_op,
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

async fn load_head_or_shutdown<S: ObjectStore>(
    store: &S,
    partition_id: &str,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(PartitionHead, VersionToken), Status> {
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let head_fut = load_head(store, partition_id);
    let result = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = head_fut => res.map_err(|e| map_coord_error(&e))?,
    };
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    Ok(result)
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
        let req = request.into_inner();
        let (namespace, keyspace) =
            validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
        if let Some(resp) =
            get_routing_from_catalog(&tracked.ctx, namespace, keyspace, &req, &mut shutdown_rx)
                .await?
        {
            return Ok(Response::new(resp));
        }
        if namespace != tracked.ctx.namespace || keyspace != tracked.ctx.keyspace {
            return Err(Status::not_found(format!(
                "keyspace {namespace}/{keyspace} not found"
            )));
        }
        let (head, _token) = load_head_or_shutdown(
            tracked.ctx.env.primary_store(),
            &tracked.ctx.partition_id,
            &mut shutdown_rx,
        )
        .await?;
        let routing_version = head.revision;
        if req.known_version == Some(routing_version)
            && req.min_version.is_none_or(|min_v| routing_version >= min_v)
        {
            return Ok(Response::new(v1::GetRoutingResponse {
                routing_version,
                unchanged: true,
                partitions: Vec::new(),
            }));
        }
        let route = single_head_route(&tracked.ctx, &head);
        Ok(Response::new(v1::GetRoutingResponse {
            routing_version,
            unchanged: false,
            partitions: vec![route],
        }))
    }

    async fn create_keyspace(
        &self,
        request: Request<v1::CreateKeyspaceRequest>,
    ) -> Result<Response<v1::CreateKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = create_keyspace_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn describe_keyspace(
        &self,
        request: Request<v1::DescribeKeyspaceRequest>,
    ) -> Result<Response<v1::DescribeKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp =
            describe_keyspace_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn list_keyspaces(
        &self,
        request: Request<v1::ListKeyspacesRequest>,
    ) -> Result<Response<v1::ListKeyspacesResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = list_keyspaces_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn apply_schema(
        &self,
        request: Request<v1::ApplySchemaRequest>,
    ) -> Result<Response<v1::ApplySchemaResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = apply_schema_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn drop_keyspace(
        &self,
        request: Request<v1::DropKeyspaceRequest>,
    ) -> Result<Response<v1::DropKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = drop_keyspace_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn undrop_keyspace(
        &self,
        request: Request<v1::UndropKeyspaceRequest>,
    ) -> Result<Response<v1::UndropKeyspaceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = undrop_keyspace_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn get_index_advice(
        &self,
        request: Request<v1::GetIndexAdviceRequest>,
    ) -> Result<Response<v1::GetIndexAdviceResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp =
            get_index_advice_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn split_partition(
        &self,
        request: Request<v1::SplitPartitionRequest>,
    ) -> Result<Response<v1::SplitPartitionResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = split_partition_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn ensure_consumer(
        &self,
        request: Request<v1::EnsureConsumerRequest>,
    ) -> Result<Response<v1::EnsureConsumerResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = ensure_consumer_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn list_consumers(
        &self,
        request: Request<v1::ListConsumersRequest>,
    ) -> Result<Response<v1::ListConsumersResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = list_consumers_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn drop_consumer(
        &self,
        request: Request<v1::DropConsumerRequest>,
    ) -> Result<Response<v1::DropConsumerResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = drop_consumer_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn drain_node(
        &self,
        request: Request<v1::DrainNodeRequest>,
    ) -> Result<Response<v1::DrainNodeResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = drain_node_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn scrub(
        &self,
        request: Request<v1::ScrubRequest>,
    ) -> Result<Response<v1::ScrubResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = scrub_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn restore_to_point(
        &self,
        request: Request<v1::RestoreToPointRequest>,
    ) -> Result<Response<v1::RestoreToPointResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp =
            restore_to_point_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn restore_cluster(
        &self,
        request: Request<v1::RestoreClusterRequest>,
    ) -> Result<Response<v1::RestoreClusterResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = restore_cluster_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
        Ok(Response::new(resp))
    }

    async fn unsafe_recover(
        &self,
        request: Request<v1::UnsafeRecoverRequest>,
    ) -> Result<Response<v1::UnsafeRecoverResponse>, Status> {
        let tracked = upgrade_active_ctx(&self.ctx)?;
        let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
        let resp = unsafe_recover_op(&tracked.ctx, request.into_inner(), &mut shutdown_rx).await?;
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
            ready: tracked.ctx.is_ready(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;

    use strata_host::{TonicPeerTransport, TonicTransportConfig};
    use strata_substrate::memory::MemoryObjectStore;
    use strata_substrate::{
        ByteRange, Object, ObjectMeta, ObjectPath, PutMode, Redundancy, StoreError, Stored,
    };
    use tokio::sync::Notify;
    use tonic::Code;

    use crate::env::{ConfiguredObjectStore, ServerEnv};

    use super::*;

    struct StallingGetStore {
        get_entered: Arc<Notify>,
        release_get: Arc<Notify>,
        get_calls: Arc<AtomicUsize>,
    }

    impl ObjectStore for StallingGetStore {
        fn redundancy(&self) -> Redundancy {
            Redundancy::MultiZone
        }

        async fn get(
            &self,
            _path: &ObjectPath,
            _range: Option<ByteRange>,
        ) -> Result<Object, StoreError> {
            self.get_calls.fetch_add(1, Ordering::SeqCst);
            self.get_entered.notify_waiters();
            self.release_get.notified().await;
            Err(StoreError::Unavailable("stalled test store".to_owned()))
        }

        fn head(&self, path: &ObjectPath) -> impl Future<Output = Result<ObjectMeta, StoreError>> {
            std::future::ready(Err(StoreError::NotFound(path.clone())))
        }

        fn put(
            &self,
            _path: &ObjectPath,
            _body: Bytes,
            _mode: PutMode,
        ) -> impl Future<Output = Result<Stored, StoreError>> {
            std::future::ready(Err(StoreError::Unavailable("unused".to_owned())))
        }

        fn list(
            &self,
            _prefix: Option<&ObjectPath>,
            _start_after: Option<&ObjectPath>,
        ) -> impl Future<Output = Result<Vec<ObjectMeta>, StoreError>> {
            std::future::ready(Ok(Vec::new()))
        }

        fn delete(&self, _path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> {
            std::future::ready(Ok(()))
        }
    }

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

    #[tokio::test]
    async fn load_head_or_shutdown_cancels_stalled_get_and_unblocks_drain() {
        let ctx = make_test_ctx();
        let tracked = upgrade_active_ctx(&Arc::downgrade(&ctx)).expect("track rpc");
        let get_entered = Arc::new(Notify::new());
        let release_get = Arc::new(Notify::new());
        let get_calls = Arc::new(AtomicUsize::new(0));
        let store = StallingGetStore {
            get_entered: Arc::clone(&get_entered),
            release_get: Arc::clone(&release_get),
            get_calls: Arc::clone(&get_calls),
        };

        let entered = get_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let rpc_task = tokio::spawn(async move {
            // Move the entire `TrackedRpcContext` (including `_guard`) into the task so
            // Rust disjoint field capture does not leave `_guard` on the caller stack.
            let tracked = tracked;
            let mut shutdown_rx = tracked.ctx.subscribe_shutdown();
            load_head_or_shutdown(&store, &tracked.ctx.partition_id, &mut shutdown_rx).await
        });

        tokio::time::timeout(Duration::from_secs(2), entered)
            .await
            .expect("get_routing helper must enter object-store get");
        assert_eq!(ctx.in_flight_rpcs(), 1);

        ctx.trigger_shutdown();
        tokio::time::timeout(Duration::from_secs(2), ctx.drain_rpcs())
            .await
            .expect("drain_rpcs must not hang on stalled GetRouting load_head");

        let status = tokio::time::timeout(Duration::from_secs(2), rpc_task)
            .await
            .expect("rpc task completes")
            .expect("rpc task joined")
            .expect_err("stalled load_head must fail closed on shutdown");
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(ctx.in_flight_rpcs(), 0);
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn load_head_or_shutdown_fails_fast_when_already_shutting_down() {
        let get_calls = Arc::new(AtomicUsize::new(0));
        let store = StallingGetStore {
            get_entered: Arc::new(Notify::new()),
            release_get: Arc::new(Notify::new()),
            get_calls: Arc::clone(&get_calls),
        };
        let (_tx, mut rx) = watch::channel(true);
        let status = load_head_or_shutdown(&store, "p0", &mut rx)
            .await
            .expect_err("already-shut-down must fail fast");
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(get_calls.load(Ordering::SeqCst), 0);
    }
}
