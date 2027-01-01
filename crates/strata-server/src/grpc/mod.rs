//! Live gRPC service implementations (`strata.peer.v1.PeerReplication`,
//! `strata.v1.StrataData`, and `strata.v1.StrataAdmin`) and error-to-status mapping.

pub mod admin_service;
mod advice_collector;
pub mod auth;
mod backpressure;
pub(crate) mod consume_service;
mod context_ops;
pub mod convert;
pub mod data_service;
pub(crate) mod feed_proto;
pub mod feed_service;
mod feed_stream;
mod index_cache;
mod mutation_durability;
mod owner_route;
pub mod partitions;
pub mod peer_service;
mod router;
mod rpc_guard;
mod snapshot_pins;
pub mod status;
pub mod test_control;
pub(crate) mod watch_service;

pub use router::{build_grpc_router, build_grpc_router_with_tls};
pub(crate) use rpc_guard::{TrackedRpcContext, upgrade_active_ctx, wait_for_shutdown};

use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use strata_node::backpressure::{
    BackpressureConfig, BackpressureConfigError, BackpressureDecision,
};
use strata_node::coord::LivenessRenewer;
use strata_node::repl::ReplicaState;
use strata_node::{
    TierProfile,
    doc::{PartitionDocumentStore, ReplicaDocumentView},
};
use strata_substrate::{Clock, Env, MonoTime};
use tokio::sync::{Mutex, RwLock, RwLockWriteGuard, mpsc, watch};

pub use self::data_service::oblog::idempotency::{
    OblogCachedOutcome, OblogIdemRecord, OblogIdempotencyCache, StatelessRuntime,
};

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

use self::owner_route::OwnerRoute;

/// Maximum serialized client data-plane gRPC message size (8 MiB).
pub const MAX_DATA_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
/// Maximum serialized admin control-plane gRPC message size (4 MiB).
pub const MAX_ADMIN_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum concurrent HTTP/2 streams permitted per client or peer connection.
pub const MAX_CONCURRENT_STREAMS_PER_CONNECTION: u32 = 256;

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
    pub(crate) oblog_uploaders: crate::runtime::oblog_runtime::OblogUploaderPool,
    pub(crate) partitions: partitions::PartitionRegistry,
    pub(crate) warm_followers: crate::runtime::warm_follower_runtime::WarmFollowerRegistry,
    pub(crate) dispatchers: consume_service::DispatcherRegistry,
    pub(crate) snapshot_pins: snapshot_pins::SnapshotPinRegistry,
    pub(crate) advice_collector: advice_collector::AdviceCollector,
    pub(crate) index_schemas: index_cache::KeyspaceSchemaCache,
    pub(crate) liveness_renewer: RwLock<Option<Arc<Mutex<LivenessRenewer>>>>,
    pub(crate) test_hooks: StdMutex<Option<test_control::TestHooksState>>,
    pub(crate) dr_mirror: Mutex<crate::runtime::dr_runtime::DrMirrorState>,
    pub(crate) dr_config: crate::config::DrConfig,
    pub(crate) read_replica: Option<Arc<RwLock<strata_node::dr::StandbyReadReplica>>>,
    pub(crate) peer_discovery: crate::runtime::discovery_runtime::PeerDiscoveryState,
    pub(crate) owner_lifecycle: Mutex<()>,
    pub(crate) enable_auto_membership: bool,
    pub web_ui: crate::config::WebUiMode,
    pub(crate) configured_group_depth: Option<usize>,
    pub(crate) auth: Arc<Mutex<auth::ServerAuth>>,
    pub(crate) auth_enabled: AtomicBool,
    read_rounds: data_service::ReadRounds,
    owner_route: watch::Sender<Option<Arc<OwnerRoute>>>,
    pub(crate) replica_documents: Option<ReplicaDocumentView>,
    pub(crate) archive_source: RwLock<Option<ArchiveSource>>,
    pub(crate) archive_durability: ArchiveDurability,
    pub(crate) backpressure: backpressure::BackpressureState,
    pub metrics: Arc<crate::observability::ServerMetrics>,
    pub(crate) require_degraded_archive: bool,
    pub(crate) staged_a5: Option<ProtectedStreams>,
    pub(crate) shared_only_a5: bool,
    pub(crate) staged_a5_journal_reclaim: JournalReclaim,
    pub(crate) cloud_journal_reclaim: CloudJournalReclaim,
    pub(crate) cloud_journal_reclaim_authority_timeout: Duration,
    pub(crate) bootstrap_archive: Option<BootstrapArchive>,
    #[cfg(all(test, unix))]
    pub(crate) protected_install_unavailable: tokio::sync::Notify,
    pub(crate) pending_external_wall: StdMutex<Option<(u64, MonoTime)>>,
    pub(crate) keyspace_drop_cache: StdMutex<data_service::routing_guard::KeyspaceDropCache>,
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
            oblog_uploaders: crate::runtime::oblog_runtime::OblogUploaderPool::default(),
            partitions: partitions::PartitionRegistry::default(),
            warm_followers: crate::runtime::warm_follower_runtime::WarmFollowerRegistry::default(),
            dispatchers: consume_service::DispatcherRegistry::default(),
            snapshot_pins: snapshot_pins::SnapshotPinRegistry::default(),
            advice_collector: advice_collector::AdviceCollector::default(),
            index_schemas: index_cache::KeyspaceSchemaCache::default(),
            liveness_renewer: RwLock::new(None),
            test_hooks: StdMutex::new(None),
            dr_mirror: Mutex::new(crate::runtime::dr_runtime::DrMirrorState::default()),
            dr_config: crate::config::DrConfig::default(),
            read_replica: None,
            peer_discovery: crate::runtime::discovery_runtime::PeerDiscoveryState::default(),
            owner_lifecycle: Mutex::new(()),
            enable_auto_membership: false,
            web_ui: crate::config::WebUiMode::Observability,
            configured_group_depth: None,
            auth: Arc::new(Mutex::new(auth::ServerAuth::disabled())),
            auth_enabled: AtomicBool::new(false),
            read_rounds: data_service::ReadRounds::default(),
            owner_route: watch::Sender::new(None),
            replica_documents: None,
            archive_source: RwLock::new(None),
            archive_durability: ArchiveDurability::default(),
            backpressure: backpressure::BackpressureState::default(),
            metrics: Arc::new(crate::observability::ServerMetrics::default()),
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
            keyspace_drop_cache: StdMutex::new(
                data_service::routing_guard::KeyspaceDropCache::default(),
            ),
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
        self.backpressure
            .record_partition_upload_lag(&self.partition_id, lag);
    }
    /// Records the latest observed retained local journal disk usage for write backpressure.
    pub fn record_retained_journal_bytes(&self, bytes: u64) {
        self.backpressure.record_retained_journal_bytes(bytes);
    }
    /// Updates the cached lock-free owner memtable byte gauge for `/metrics`.
    pub(crate) fn record_memtable_bytes(&self, bytes: u64) {
        self.backpressure.record_memtable_bytes(bytes);
    }

    /// Returns the active owner memtable bytes without ever blocking on the data-plane mutex.
    #[must_use]
    pub fn memtable_bytes_nonblocking(&self) -> u64 {
        if let Ok(slot) = self.store.try_read() {
            let Some(store_arc) = slot.as_ref() else {
                self.backpressure.record_memtable_bytes(0);
                return 0;
            };
            if let Ok(guard) = store_arc.try_lock() {
                let bytes = guard.memtable_bytes();
                self.backpressure.record_memtable_bytes(bytes);
                return bytes;
            }
        }
        self.backpressure.memtable_bytes()
    }

    /// Evaluates graduated write backpressure against live owner and node signals (`I12`).
    pub(crate) fn check_write_backpressure(
        &self,
        store: &PartitionDocumentStore,
    ) -> BackpressureDecision {
        let decision = self
            .backpressure
            .evaluate_store(store, self.env.clock().now());
        match decision {
            BackpressureDecision::Allow => {}
            BackpressureDecision::Throttle { .. } => self.metrics.record_backpressure_throttled(),
            BackpressureDecision::Reject { .. } => self.metrics.record_backpressure_rejected(),
        }
        decision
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
        Some(TrackedRpcContext::new(Arc::clone(self), guard))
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
        self.record_memtable_bytes(store.memtable_bytes());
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

    /// Detaches and clears the primary bootstrap owner store (e.g. after physical keyspace purge).
    pub(crate) async fn clear_owner_store(&self) {
        *self.store.write().await = None;
        *self.archive_source.write().await = None;
        self.owner_route.send_replace(None);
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
        self.push_external_wall_to_owners(wall_us, now);
    }

    fn push_external_wall_to_owners(&self, wall_us: u64, now: MonoTime) {
        if let Ok(store_guard) = self.store.try_read()
            && let Some(owner_store) = store_guard.as_ref()
            && let Ok(mut store) = owner_store.try_lock()
        {
            self.flush_pending_external_wall(&mut store);
        }
        if let Ok(stateless_guard) = self.stateless.try_read()
            && let Some(rt) = stateless_guard.as_ref()
            && let Ok(mut owner) = rt.owner.try_lock()
        {
            owner.observe_external_wall(wall_us, now);
        }
        for part in self.partitions.list_all_active_nonblocking() {
            if let Some(rt) = part.as_stateless()
                && let Ok(mut owner) = rt.owner.try_lock()
            {
                owner.observe_external_wall(wall_us, now);
            }
        }
    }
}
