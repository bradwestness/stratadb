//! Live gRPC service implementations (`strata.peer.v1.PeerReplication`,
//! `strata.v1.StrataData`, and `strata.v1.StrataAdmin`) and error-to-status mapping.

pub mod admin_service;
pub mod auth;
mod backpressure;
pub mod convert;
pub mod data_service;
pub mod feed_service;
mod mutation_durability;
mod owner_route;
pub mod peer_service;
pub mod status;
pub mod test_control;

use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use strata_node::backpressure::{
    BackpressureConfig, BackpressureConfigError, BackpressureDecision,
};
use strata_node::oblog::{CoalescedNodeEpochChecker, OblogOwner};
use strata_node::repl::ReplicaState;
use strata_node::{
    TierProfile,
    doc::{PartitionDocumentStore, ReplicaDocumentView},
};
use strata_proto::peer::v1::peer_replication_server::PeerReplicationServer;
use strata_proto::peer_codec::MAX_PEER_MESSAGE_BYTES;
use strata_proto::v1::strata_admin_server::StrataAdminServer;
use strata_proto::v1::strata_data_server::StrataDataServer;
use strata_proto::v1::strata_feed_server::StrataFeedServer;
use strata_substrate::{Clock, Env, MonoTime};
use tokio::sync::{Mutex, RwLock, RwLockWriteGuard, mpsc, watch};
use tonic::Status;
use tonic::transport::server::Router;

pub use self::status::{
    ERROR_DOMAIN, handoff_status, map_catalog_error, map_coord_error, map_doc_error,
    map_feed_error, map_proto_error, map_repl_error, map_security_error, map_split_error,
    moved_status, not_owner_status, permission_denied_status, position_expired_status,
    split_in_progress_status, unauthenticated_status,
};

use crate::archive_runtime::{
    ArchiveSource, BootstrapArchive, PreparedOwnerArchive, durability::ArchiveDurability,
};
use crate::config::{
    CloudJournalReclaim, JournalReclaim, default_cloud_journal_reclaim_authority_timeout_secs,
};
use crate::env::ServerEnv;
use crate::protected_takeover::ProtectedStreams;

use self::admin_service::StrataAdminService;
use self::data_service::StrataDataService;
use self::feed_service::StrataFeedService;
use self::owner_route::OwnerRoute;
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

/// Mounted stateless `object`/`memory-object` partition owner and coalesced read-index checker.
#[derive(Clone)]
pub struct StatelessRuntime {
    pub owner: Arc<Mutex<OblogOwner>>,
    pub epoch_checker: Arc<CoalescedNodeEpochChecker>,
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
    pub store: Arc<RwLock<Option<Arc<Mutex<PartitionDocumentStore>>>>>,
    pub stateless: Arc<RwLock<Option<StatelessRuntime>>>,
    pub(crate) auth: Arc<Mutex<auth::ServerAuth>>,
    read_rounds: data_service::ReadRounds,
    owner_route: watch::Sender<Option<Arc<OwnerRoute>>>,
    pub(crate) replica_documents: Option<ReplicaDocumentView>,
    pub(crate) archive_source: RwLock<Option<ArchiveSource>>,
    pub(crate) archive_durability: ArchiveDurability,
    backpressure: backpressure::BackpressureState,
    pub(crate) require_degraded_archive: bool,
    pub(crate) staged_a5: Option<ProtectedStreams>,
    pub(crate) shared_only_a5: bool,
    pub(crate) staged_a5_journal_reclaim: JournalReclaim,
    pub(crate) cloud_journal_reclaim: CloudJournalReclaim,
    pub(crate) cloud_journal_reclaim_authority_timeout: Duration,
    pub(crate) bootstrap_archive: Option<BootstrapArchive>,
    #[cfg(all(test, unix))]
    pub(crate) protected_install_unavailable: tokio::sync::Notify,
    pending_external_wall: StdMutex<Option<(u64, MonoTime)>>,
    ready: AtomicBool,
    draining: AtomicBool,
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
            store: Arc::new(RwLock::new(None)),
            stateless: Arc::new(RwLock::new(None)),
            auth: Arc::new(Mutex::new(auth::ServerAuth::disabled())),
            read_rounds: data_service::ReadRounds::default(),
            owner_route: watch::Sender::new(None),
            replica_documents: None,
            archive_source: RwLock::new(None),
            archive_durability: ArchiveDurability::default(),
            backpressure: backpressure::BackpressureState::default(),
            require_degraded_archive: false,
            staged_a5: None,
            shared_only_a5: false,
            staged_a5_journal_reclaim: JournalReclaim::Disabled,
            cloud_journal_reclaim: CloudJournalReclaim::Disabled,
            cloud_journal_reclaim_authority_timeout: Duration::from_secs(u64::from(
                default_cloud_journal_reclaim_authority_timeout_secs().get(),
            )),
            bootstrap_archive: None,
            #[cfg(all(test, unix))]
            protected_install_unavailable: tokio::sync::Notify::new(),
            pending_external_wall: StdMutex::new(None),
            ready: AtomicBool::new(false),
            draining: AtomicBool::new(false),
            shutdown_tx,
            force_cancel_tx,
            rpc_guard_tx: StdMutex::new(Some(rpc_guard_tx)),
            rpc_drain_rx: Mutex::new(Some(rpc_drain_rx)),
        }
    }

    /// Returns whether this node has completed startup activation and is ready to serve traffic.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && !self.is_shutting_down()
    }
    /// Updates node readiness status (published via `StrataAdmin::Health`).
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }
    /// Returns whether this node has been marked draining by an operator (`DrainNode`).
    #[must_use]
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// Updates this node's draining status.
    pub fn set_draining(&self, draining: bool) {
        self.draining.store(draining, Ordering::Release);
    }

    /// Updates this node's graduated backpressure thresholds (`I12`).
    pub fn set_backpressure_config(
        &self,
        config: BackpressureConfig,
    ) -> Result<(), BackpressureConfigError> {
        self.backpressure.set_config(config)
    }

    /// Records the latest observed archive upload lag for write backpressure evaluation.
    pub fn record_upload_lag(&self, lag: Duration) {
        self.backpressure.record_upload_lag(lag);
    }

    /// Records the latest observed retained local journal disk usage for write backpressure.
    pub fn record_retained_journal_bytes(&self, bytes: u64) {
        self.backpressure.record_retained_journal_bytes(bytes);
    }

    /// Evaluates graduated write backpressure against live owner and node signals (`I12`).
    pub(crate) fn check_write_backpressure(
        &self,
        store: &PartitionDocumentStore,
    ) -> BackpressureDecision {
        self.backpressure
            .evaluate_store(store, self.env.clock().now())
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

    /// Serializes a synchronous publication with the shutdown signal.
    pub(crate) fn publish_before_shutdown<T>(&self, publish: impl FnOnce() -> T) -> Option<T> {
        let shutdown = self.shutdown_tx.borrow();
        if *shutdown { None } else { Some(publish()) }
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
        let source = ArchiveSource::new(&store);
        *self.archive_source.write().await = source;
        self.publish_owner_store(store, self.store.write().await);
    }

    pub(crate) async fn install_recovered_store(
        &self,
        mut store: PartitionDocumentStore,
        archive: PreparedOwnerArchive<'_>,
    ) -> Result<(), (anyhow::Error, Box<strata_node::repl::PartitionOwner>)> {
        let mut source_slot = self.archive_source.write().await;
        let store_slot = self.store.write().await;
        let attached = async {
            if store.owner().head().tier_profile == TierProfile::Full {
                store.verify_recovered_authority(self.env.as_ref()).await?;
            }
            archive
                .attach(self, &store)
                .await?
                .finish(self, &mut store)
                .await
        }
        .await;
        let source = match attached {
            Ok(source) => source,
            Err(err) => return Err((err, Box::new(store.into_owner()))),
        };
        if self.require_degraded_archive {
            self.archive_durability
                .record_recovered_a5(store.owner().head(), store.last_mutation_position());
        }
        *source_slot = source;
        self.publish_owner_store(store, store_slot);
        Ok(())
    }

    fn publish_owner_store(
        &self,
        mut store: PartitionDocumentStore,
        mut slot: RwLockWriteGuard<'_, Option<Arc<Mutex<PartitionDocumentStore>>>>,
    ) {
        self.flush_pending_external_wall(&mut store);
        let owner = store.owner();
        let progress = owner.watch_progress();
        let promise = owner.local_replica().watch_promise();
        let handle = Arc::new(Mutex::new(store));
        *slot = Some(Arc::clone(&handle));
        self.owner_route.send_replace(Some(Arc::new(OwnerRoute::new(
            Arc::clone(&handle),
            progress,
            promise,
        ))));
        drop(slot);
        if let Ok(mut locked) = handle.try_lock() {
            self.flush_pending_external_wall(&mut locked);
        }
    }

    /// Returns a cloned handle to the active owner [`PartitionDocumentStore`], if this node owns it.
    pub async fn owner_store(&self) -> Option<Arc<Mutex<PartitionDocumentStore>>> {
        self.store.read().await.clone()
    }

    pub(crate) fn owner_route(&self) -> Option<Arc<OwnerRoute>> {
        self.owner_route.borrow().clone()
    }

    /// Records a validated external peer wall-clock sample for `H1` drift bounding without
    /// ever blocking on the data-plane `owner_store` mutex or shutdown.
    pub(crate) fn record_external_wall(&self, wall_us: u64, now: MonoTime) {
        if wall_us == 0 {
            return;
        }
        {
            let mut pending = self
                .pending_external_wall
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *pending = Some(match *pending {
                None => (wall_us, now),
                Some((prev_wall, prev_now)) if now.0 >= prev_now.0 => {
                    let current = prev_wall.saturating_add((now.0 - prev_now.0) / 1_000);
                    if wall_us >= current {
                        (wall_us, now)
                    } else {
                        (prev_wall, prev_now)
                    }
                }
                Some((prev_wall, prev_now)) => {
                    let projected = wall_us.saturating_add((prev_now.0 - now.0) / 1_000);
                    if projected >= prev_wall {
                        (projected, prev_now)
                    } else {
                        (prev_wall, prev_now)
                    }
                }
            });
        }
        if let Ok(store_guard) = self.store.try_read()
            && let Some(owner_store) = store_guard.as_ref()
            && let Ok(mut store) = owner_store.try_lock()
        {
            self.flush_pending_external_wall(&mut store);
        }
    }

    /// Flushes any deferred external wall-clock sample into `store`'s bounded HLC (`H1`).
    pub(crate) fn flush_pending_external_wall(&self, store: &mut PartitionDocumentStore) {
        let sample = {
            let mut pending = self
                .pending_external_wall
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.take()
        };
        if let Some((wall_us, now)) = sample {
            store.observe_external_wall_at(wall_us, now);
        }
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
    let feed_svc = StrataFeedServer::new(StrataFeedService::new(Arc::downgrade(ctx)))
        .max_decoding_message_size(MAX_DATA_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_DATA_MESSAGE_BYTES);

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
        .add_service(feed_svc)
}
