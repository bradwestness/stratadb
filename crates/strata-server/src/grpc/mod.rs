//! Live gRPC service implementations (`strata.peer.v1.PeerReplication`,
//! `strata.v1.StrataData`, and `strata.v1.StrataAdmin`) and error-to-status mapping.

pub mod admin_service;
pub mod convert;
pub mod data_service;
pub mod peer_service;

use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use strata_node::coord::CoordError;
use strata_node::doc::{DocError, PartitionDocumentStore, PatchError};
use strata_node::repl::{ReplError, ReplicaState};
use strata_proto::ProtoError;
use strata_proto::peer::v1::peer_replication_server::PeerReplicationServer;
use strata_proto::peer_codec::MAX_PEER_MESSAGE_BYTES;
use strata_proto::v1::strata_admin_server::StrataAdminServer;
use strata_proto::v1::strata_data_server::StrataDataServer;
use strata_substrate::StoreError;
use tokio::sync::{Mutex, RwLock, mpsc, watch};
use tonic::Status;
use tonic::transport::server::Router;

use crate::env::ServerEnv;

use self::admin_service::StrataAdminService;
use self::data_service::StrataDataService;
use self::peer_service::PeerReplicationService;

/// Maximum serialized client data-plane gRPC message size (8 MiB).
pub const MAX_DATA_MESSAGE_BYTES: usize = 8 * 1024 * 1024;

/// Maximum serialized admin control-plane gRPC message size (4 MiB).
pub const MAX_ADMIN_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// Maximum concurrent HTTP/2 streams permitted per client or peer connection.
pub const MAX_CONCURRENT_STREAMS_PER_CONNECTION: u32 = 256;

/// Maximum concurrent in-flight unary RPC executions per connection.
const CONCURRENCY_LIMIT_PER_CONNECTION: usize = 256;

/// Server-side HTTP/2 PING keepalive interval to detect dead or half-open connections.
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Timeout waiting for an HTTP/2 PING ACK before closing a dead connection.
const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// TCP keepalive interval for detecting silently dropped peer hosts.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// RAII handle binding an in-flight unary or streaming RPC to [`ServerContext`].
///
/// Field declaration order guarantees `ctx` (`Arc<ServerContext>` -> `ServerEnv` ->
/// `FormattedJournal`) is dropped *before* `_guard`, so [`ServerContext::drain_rpcs`]
/// only resolves once every in-flight RPC has released its context handle.
pub(crate) struct TrackedRpcContext {
    pub(crate) ctx: Arc<ServerContext>,
    _guard: mpsc::Sender<()>,
}

/// Upgrades a weak service context handle and registers an in-flight RPC guard,
/// failing closed with `Status::unavailable` once graceful shutdown begins.
pub(crate) fn upgrade_active_ctx(weak: &Weak<ServerContext>) -> Result<TrackedRpcContext, Status> {
    let ctx = weak
        .upgrade()
        .ok_or_else(|| Status::unavailable("server shutting down"))?;
    ctx.track_rpc()
        .ok_or_else(|| Status::unavailable("server shutting down"))
}

/// Waits until graceful shutdown is signaled on `shutdown_rx` (or its sender is dropped).
pub(crate) async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    while !*shutdown_rx.borrow() {
        if shutdown_rx.changed().await.is_err() {
            break;
        }
    }
}

/// Shared state mounted into all gRPC services on a live `strata-node`.
pub struct ServerContext {
    pub node_id: String,
    pub zone: String,
    pub advertise_addr: String,
    pub partition_id: String,
    pub namespace: String,
    pub keyspace: String,
    pub env: Arc<ServerEnv>,
    pub replica: Option<Arc<ReplicaState>>,
    pub store: RwLock<Option<Arc<Mutex<PartitionDocumentStore>>>>,
    ready: AtomicBool,
    shutdown_tx: watch::Sender<bool>,
    force_cancel_tx: watch::Sender<bool>,
    rpc_guard_tx: StdMutex<Option<mpsc::Sender<()>>>,
    rpc_drain_rx: Mutex<Option<mpsc::Receiver<()>>>,
}

impl ServerContext {
    /// Constructs a [`ServerContext`] initially marked `ready = false` until activation completes.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        node_id: String,
        zone: String,
        advertise_addr: String,
        partition_id: String,
        namespace: String,
        keyspace: String,
        env: Arc<ServerEnv>,
        replica: Option<Arc<ReplicaState>>,
    ) -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        let (force_cancel_tx, _) = watch::channel(false);
        let (rpc_guard_tx, rpc_drain_rx) = mpsc::channel(1);
        Self {
            node_id,
            zone,
            advertise_addr,
            partition_id,
            namespace,
            keyspace,
            env,
            replica,
            store: RwLock::new(None),
            ready: AtomicBool::new(false),
            shutdown_tx,
            force_cancel_tx,
            rpc_guard_tx: StdMutex::new(Some(rpc_guard_tx)),
            rpc_drain_rx: Mutex::new(Some(rpc_drain_rx)),
        }
    }

    /// Returns whether this node has completed startup activation and is ready to serve traffic.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// Updates node readiness status (published via `StrataAdmin::Health`).
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    /// Subscribes to the node's graceful shutdown signal.
    #[must_use]
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    /// Returns `true` once graceful shutdown has been initiated.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown_tx.borrow()
    }

    /// Signals all background listeners and active gRPC streams to terminate cleanly.
    pub(crate) fn trigger_shutdown(&self) {
        let _ = self.shutdown_tx.send_replace(true);
    }

    /// Subscribes to the post-drain force-cancellation signal used to cancel stalled
    /// in-flight mutations once the graceful shutdown grace period expires.
    #[must_use]
    pub fn subscribe_force_cancel(&self) -> watch::Receiver<bool> {
        self.force_cancel_tx.subscribe()
    }

    /// Force-cancels any remaining in-flight RPCs that exceeded the graceful shutdown
    /// drain window so [`Self::drain_rpcs`] and journal lock release remain strictly bounded.
    ///
    /// Also ensures graceful shutdown is active so no subsequent RPC can acquire the
    /// owner store mutex after a mutation is force-cancelled.
    pub(crate) fn trigger_force_cancel(&self) {
        self.trigger_shutdown();
        let _ = self.force_cancel_tx.send_replace(true);
    }

    /// Returns the number of currently tracked in-flight gRPC handlers.
    #[must_use]
    pub fn in_flight_rpcs(&self) -> usize {
        let guard = self
            .rpc_guard_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .as_ref()
            .map_or(0, |tx| tx.strong_count().saturating_sub(1))
    }

    /// Acquires a tracked in-flight RPC handle if the node is not shutting down.
    pub(crate) fn track_rpc(self: &Arc<Self>) -> Option<TrackedRpcContext> {
        if self.is_shutting_down() {
            return None;
        }
        let guard = self
            .rpc_guard_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()?;
        if self.is_shutting_down() {
            return None;
        }
        Some(TrackedRpcContext {
            ctx: Arc::clone(self),
            _guard: guard,
        })
    }

    /// Closes new RPC tracking and waits until all active unary and streaming RPCs exit
    /// and release their `Arc<ServerContext>` handles.
    pub(crate) async fn drain_rpcs(&self) {
        {
            let mut guard = self
                .rpc_guard_tx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.take();
        }
        let rx = self.rpc_drain_rx.lock().await.take();
        if let Some(mut rx) = rx {
            let _ = rx.recv().await;
        }
    }

    /// Installs the activated owner [`PartitionDocumentStore`] for serving `StrataData` requests.
    pub async fn set_owner_store(&self, store: PartitionDocumentStore) {
        let mut guard = self.store.write().await;
        *guard = Some(Arc::new(Mutex::new(store)));
    }

    /// Returns a cloned handle to the active owner [`PartitionDocumentStore`], if this node owns it.
    pub async fn owner_store(&self) -> Option<Arc<Mutex<PartitionDocumentStore>>> {
        self.store.read().await.clone()
    }
}

/// Builds a `tonic` gRPC [`Router`] with `PeerReplication`, `StrataData`, and `StrataAdmin`
/// wired with strict message-size, stream-concurrency, and keepalive bounds.
///
/// The router holds only weak references to `ctx` so stalled HTTP/2 connections cannot keep
/// `ServerEnv` / `FormattedJournal` alive past [`crate::RunningNode::shutdown`].
pub fn build_grpc_router(ctx: &Arc<ServerContext>) -> Router {
    let peer_svc = PeerReplicationServer::new(PeerReplicationService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_PEER_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_PEER_MESSAGE_BYTES);
    let data_svc = StrataDataServer::new(StrataDataService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_DATA_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_DATA_MESSAGE_BYTES);
    let admin_svc = StrataAdminServer::new(StrataAdminService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_ADMIN_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_ADMIN_MESSAGE_BYTES);

    tonic::transport::Server::builder()
        .tcp_nodelay(true)
        .tcp_keepalive(Some(TCP_KEEPALIVE))
        .http2_keepalive_interval(Some(HTTP2_KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(HTTP2_KEEPALIVE_TIMEOUT))
        .max_concurrent_streams(MAX_CONCURRENT_STREAMS_PER_CONNECTION)
        .concurrency_limit_per_connection(CONCURRENCY_LIMIT_PER_CONNECTION)
        .add_service(peer_svc)
        .add_service(data_svc)
        .add_service(admin_svc)
}

/// Maps wire validation [`ProtoError`]s into canonical gRPC statuses.
#[must_use]
pub fn map_proto_error(err: &ProtoError) -> Status {
    match err {
        ProtoError::PayloadTooLarge { .. } => Status::resource_exhausted(err.to_string()),
        ProtoError::MissingField { .. }
        | ProtoError::InvalidField { .. }
        | ProtoError::CountOutOfBounds { .. }
        | ProtoError::Decode(_) => Status::invalid_argument(err.to_string()),
    }
}

/// Maps object-store coordination [`CoordError`]s into canonical gRPC statuses.
#[must_use]
pub fn map_coord_error(err: &CoordError) -> Status {
    match err {
        CoordError::InvalidId { .. } | CoordError::Codec(_) => {
            Status::invalid_argument(err.to_string())
        }
        CoordError::HeadNotFound(_) => Status::not_found(err.to_string()),
        CoordError::HeadAlreadyExists(_) => Status::already_exists(err.to_string()),
        CoordError::EpochConflict { .. }
        | CoordError::InvalidTransition(_)
        | CoordError::OwnerStillLive { .. } => Status::failed_precondition(err.to_string()),
        CoordError::StormGuardOpen { .. } | CoordError::AmbiguousWrite(_) => {
            Status::unavailable(err.to_string())
        }
        CoordError::Store(store_err) => map_store_error(store_err),
        CoordError::Log(log_err) => Status::internal(log_err.to_string()),
    }
}

/// Maps replication [`ReplError`]s into canonical gRPC statuses.
#[must_use]
pub fn map_repl_error(err: &ReplError) -> Status {
    match err {
        ReplError::InvalidRequest(_) => Status::invalid_argument(err.to_string()),
        ReplError::Fenced { .. }
        | ReplError::NotOwner { .. }
        | ReplError::SteppedDown
        | ReplError::EpochNotActivated { .. } => Status::failed_precondition(err.to_string()),
        ReplError::QuorumFailed { .. } | ReplError::Transport(_) => {
            Status::unavailable(err.to_string())
        }
        ReplError::Coord(coord_err) => map_coord_error(coord_err),
        ReplError::Store(store_err) => map_store_error(store_err),
        ReplError::LogMismatch { .. }
        | ReplError::MissingLogDevice
        | ReplError::Log(_)
        | ReplError::Codec(_) => Status::internal(err.to_string()),
    }
}

/// Maps owner document engine [`DocError`]s into canonical gRPC statuses.
#[must_use]
pub fn map_doc_error(err: &DocError) -> Status {
    match err {
        DocError::InvalidDocument(_)
        | DocError::InvalidKey(_)
        | DocError::InvalidKeyBytes(_)
        | DocError::InvalidRequest(_)
        | DocError::CrossGroupBatch { .. } => Status::invalid_argument(err.to_string()),
        DocError::NotFound => Status::not_found(err.to_string()),
        DocError::VersionMismatch {
            expected: None,
            actual: Some(_),
        }
        | DocError::IdempotencyConflict { .. } => Status::already_exists(err.to_string()),
        DocError::VersionMismatch { .. } => Status::failed_precondition(err.to_string()),
        DocError::Patch(patch_err) => map_patch_error(patch_err),
        DocError::Repl(repl_err) => map_repl_error(repl_err),
        DocError::Codec(_) => Status::internal(err.to_string()),
    }
}

fn map_patch_error(err: &PatchError) -> Status {
    match err {
        PatchError::InvalidPointer(_) | PatchError::InvalidJson(_) => {
            Status::invalid_argument(err.to_string())
        }
        PatchError::PathNotFound(_)
        | PatchError::ParentNotFound(_)
        | PatchError::TypeMismatch(_)
        | PatchError::IndexOutOfBounds { .. } => Status::failed_precondition(err.to_string()),
        PatchError::DocumentTooLarge { .. } => Status::resource_exhausted(err.to_string()),
    }
}

fn map_store_error(err: &StoreError) -> Status {
    match err {
        StoreError::NotFound(_) => Status::not_found(err.to_string()),
        StoreError::AlreadyExists(_) => Status::already_exists(err.to_string()),
        StoreError::Precondition(_) => Status::failed_precondition(err.to_string()),
        StoreError::Unavailable(_) | StoreError::Indeterminate(_) => {
            Status::unavailable(err.to_string())
        }
        StoreError::Invalid(_) => Status::invalid_argument(err.to_string()),
    }
}
