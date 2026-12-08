//! Live `strata.v1.StrataAdmin` gRPC service (`Health`, `GetRouting`, and fail-closed
//! control-plane placeholders for upcoming schema/index phases).

use std::sync::Weak;

use bytes::Bytes;
use strata_node::coord::{PartitionHead, load_head};
use strata_proto::v1;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use strata_substrate::{Env, ObjectStore, VersionToken};
use tokio::sync::watch;
use tonic::{Request, Response, Status};

use super::convert::ensure_hosted_keyspace;
use super::{ServerContext, map_coord_error, upgrade_active_ctx, wait_for_shutdown};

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

fn resolve_node_addr(ctx: &ServerContext, node_id: &str) -> String {
    if node_id == ctx.node_id {
        return ctx.advertise_addr.clone();
    }
    ctx.env
        .transport()
        .peer_addr(node_id)
        .unwrap_or_else(|| node_id.to_owned())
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
        ensure_hosted_keyspace(
            req.keyspace.as_ref(),
            &tracked.ctx.namespace,
            &tracked.ctx.keyspace,
        )?;
        let (head, _token) = load_head_or_shutdown(
            tracked.ctx.env.primary_store(),
            &tracked.ctx.partition_id,
            &mut shutdown_rx,
        )
        .await?;
        let routing_version = head.revision;
        if req.known_version == Some(routing_version) {
            return Ok(Response::new(v1::GetRoutingResponse {
                routing_version,
                unchanged: true,
                partitions: Vec::new(),
            }));
        }
        let owner_addr = resolve_node_addr(&tracked.ctx, &head.owner);
        let replica_addrs = head
            .replicas
            .iter()
            .map(|id| resolve_node_addr(&tracked.ctx, id))
            .collect();
        let route = v1::PartitionRoute {
            partition_id: head.partition_id,
            start_key: Bytes::new(),
            end_key: Bytes::new(),
            epoch: head.epoch.0,
            owner_node_id: head.owner,
            owner_addr,
            replica_addrs,
            sealed: false,
            child_partition_ids: Vec::new(),
        };
        Ok(Response::new(v1::GetRoutingResponse {
            routing_version,
            unchanged: false,
            partitions: vec![route],
        }))
    }

    async fn create_keyspace(
        &self,
        _request: Request<v1::CreateKeyspaceRequest>,
    ) -> Result<Response<v1::CreateKeyspaceResponse>, Status> {
        Err(Status::unimplemented(
            "CreateKeyspace is not yet implemented",
        ))
    }

    async fn describe_keyspace(
        &self,
        _request: Request<v1::DescribeKeyspaceRequest>,
    ) -> Result<Response<v1::DescribeKeyspaceResponse>, Status> {
        Err(Status::unimplemented(
            "DescribeKeyspace is not yet implemented",
        ))
    }

    async fn list_keyspaces(
        &self,
        _request: Request<v1::ListKeyspacesRequest>,
    ) -> Result<Response<v1::ListKeyspacesResponse>, Status> {
        Err(Status::unimplemented(
            "ListKeyspaces is not yet implemented",
        ))
    }

    async fn apply_schema(
        &self,
        _request: Request<v1::ApplySchemaRequest>,
    ) -> Result<Response<v1::ApplySchemaResponse>, Status> {
        Err(Status::unimplemented("ApplySchema is not yet implemented"))
    }

    async fn get_index_advice(
        &self,
        _request: Request<v1::GetIndexAdviceRequest>,
    ) -> Result<Response<v1::GetIndexAdviceResponse>, Status> {
        Err(Status::unimplemented(
            "GetIndexAdvice is not yet implemented",
        ))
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
