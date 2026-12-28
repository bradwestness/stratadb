use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{create_head, head_path, load_head};
use strata_node::doc::{DocError, DocStoreConfig, PutRequest};
use strata_node::repl::ReplicaState;
use strata_proto::v1::strata_data_server::StrataData;
use strata_proto::v1::{GetRequest, KeyValue, KeyspaceRef, TupleKey, key_value};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore};
use strata_substrate::{
    ByteRange, LogPosition, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy,
    StoreError, Stored, Transport, TransportError,
};
use tokio::sync::Notify;

use crate::grpc::data_service::{StrataDataService, lock_mutation_store, run_mutation_op};

use crate::env::{ConfiguredLogDevice, ConfiguredObjectStore, ServerEnv};

use super::*;

pub(in crate::grpc) struct HeldHeadResponse {
    env: Arc<ServerEnv>,
    head: ObjectPath,
    peer: TestPeer,
    clock: ManualClock,
    hold_cas_after: AtomicUsize,
    hold_head_read_after: AtomicUsize,
    hold_activated_liveness: AtomicBool,
    read_started: Notify,
    persisted: Notify,
    deferred_update: Option<Arc<DeferredHeadUpdate>>,
}

#[derive(Default)]
pub(in crate::grpc) struct DeferredHeadUpdate {
    pub(in crate::grpc) submitted: Notify,
    pub(in crate::grpc) release: Notify,
    consumed: AtomicBool,
}

impl HeldHeadResponse {
    pub(in crate::grpc) fn defer_next_head_update(&mut self) -> Arc<DeferredHeadUpdate> {
        let update = Arc::new(DeferredHeadUpdate::default());
        self.deferred_update = Some(Arc::clone(&update));
        update
    }

    pub(in crate::grpc) fn disconnect_peer(&self) {
        self.peer.available.store(false, Ordering::Relaxed);
    }

    pub(in crate::grpc) fn hold_head_read_after(&self, reads: usize) -> &Notify {
        self.hold_head_read_after.store(reads, Ordering::Relaxed);
        &self.read_started
    }

    pub(in crate::grpc) fn hold_activated_liveness(&self) -> &Notify {
        self.hold_activated_liveness.store(true, Ordering::Relaxed);
        &self.read_started
    }

    pub(in crate::grpc) fn hold_peer_read_index(&self) -> &Notify {
        self.peer.hold_read_index.store(true, Ordering::Relaxed);
        &self.peer.read_index_started
    }
}

impl Env for HeldHeadResponse {
    type PrimaryStore = Self;
    type Log = <ServerEnv as Env>::Log;
    type PeerTransport = TestPeer;
    type EnvClock = ManualClock;
    type Rng = <ServerEnv as Env>::Rng;

    fn primary_store(&self) -> &Self {
        self
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.env.log_device()
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.peer
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<std::num::NonZeroU64> {
        self.env.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.env.with_rng(f)
    }
}

impl ObjectStore for HeldHeadResponse {
    fn redundancy(&self) -> Redundancy {
        self.env.primary_store().redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let hold_head = *path == self.head
            && self
                .hold_head_read_after
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                == Ok(1);
        let hold_liveness = path.as_str() == "cluster/nodes/node-a"
            && self.hold_activated_liveness.load(Ordering::Relaxed)
            && load_head(self.env.primary_store(), "p0")
                .await
                .is_ok_and(|(head, _)| head.degraded && head.activated)
            && self.hold_activated_liveness.swap(false, Ordering::Relaxed);
        if hold_head || hold_liveness {
            self.read_started.notify_one();
            pending::<()>().await;
        }
        self.env.primary_store().get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.env.primary_store().head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if *path == self.head
            && matches!(mode, PutMode::Update(_))
            && let Some(update) = &self.deferred_update
            && !update.consumed.swap(true, Ordering::Relaxed)
        {
            let update = Arc::clone(update);
            let env = Arc::clone(&self.env);
            let path = path.clone();
            update.submitted.notify_one();
            return tokio::spawn(async move {
                update.release.notified().await;
                env.primary_store().put(&path, body, mode).await
            })
            .await
            .unwrap();
        }
        let result = self.env.primary_store().put(path, body, mode).await?;
        if *path == self.head
            && self
                .hold_cas_after
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                == Ok(1)
        {
            self.persisted.notify_one();
            pending::<()>().await;
        }
        Ok(result)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.env.primary_store().list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.env.primary_store().delete(path).await
    }
}

pub(in crate::grpc) struct TestPeer {
    replica: ReplicaState,
    log: MemoryLogDevice,
    available: AtomicBool,
    hold_read_index: AtomicBool,
    read_index_started: Notify,
}

impl Transport for TestPeer {
    async fn call(
        &self,
        peer_id: &str,
        method: &str,
        payload: Bytes,
    ) -> Result<Bytes, TransportError> {
        if !self.available.load(Ordering::Relaxed) {
            return Err(TransportError::Unreachable(peer_id.to_owned()));
        }
        if method == strata_node::repl::METHOD_READ_INDEX
            && self.hold_read_index.load(Ordering::Relaxed)
        {
            self.read_index_started.notify_one();
            pending::<()>().await;
        }
        self.replica.dispatch_rpc(&self.log, method, &payload).await
    }
}

async fn setup(rf2: bool) -> (Arc<ServerContext>, HeldHeadResponse) {
    setup_with_config(rf2, DocStoreConfig::default()).await
}

pub(in crate::grpc) async fn setup_with_config(
    rf2: bool,
    config: DocStoreConfig,
) -> (Arc<ServerContext>, HeldHeadResponse) {
    let mut env = ServerEnv::new(
        ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
        Some(ConfiguredLogDevice::Memory(MemoryLogDevice::new())),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    );
    env.set_local_identity("node-a".into(), std::num::NonZeroU64::MIN);
    let env = Arc::new(env);
    let replica = Arc::new(
        ReplicaState::open("p0", env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let mut ctx = ServerContext::new(
        "node-a".into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        "p0".into(),
        "default".into(),
        "default".into(),
        Arc::clone(&env),
        Some(Arc::clone(&replica)),
    );
    ctx.require_degraded_archive = true;
    let mut replicas = std::collections::BTreeSet::from(["node-a".into()]);
    if rf2 {
        replicas.insert("node-b".into());
    }
    let head = PartitionHead::initial("p0", "node-a", replicas, 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let owner = PartitionOwner::new("node-a", head, token, replica).unwrap();
    let peer_log = MemoryLogDevice::new();
    let delayed_response = HeldHeadResponse {
        env,
        clock: ManualClock::default(),
        head: head_path("p0").unwrap(),
        peer: TestPeer {
            replica: ReplicaState::open("p0", &peer_log).await.unwrap(),
            log: peer_log,
            available: AtomicBool::new(true),
            hold_read_index: AtomicBool::new(false),
            read_index_started: Notify::new(),
        },
        hold_cas_after: AtomicUsize::new(0),
        hold_head_read_after: AtomicUsize::new(0),
        hold_activated_liveness: AtomicBool::new(false),
        persisted: Notify::new(),
        read_started: Notify::new(),
        deferred_update: None,
    };
    let store = PartitionDocumentStore::open_and_activate(owner, &delayed_response, config)
        .await
        .unwrap();
    ctx.set_owner_store(store).await;
    (Arc::new(ctx), delayed_response)
}

fn put(key: &str) -> PutRequest {
    PutRequest {
        key: encode_tuple(&[KeyElement::String(key.into())]).unwrap(),
        json: Bytes::from_static(b"{}"),
        if_version: None,
        if_not_exists: false,
        idempotency_key: Some(key.into()),
        expiry: None,
    }
}

#[tokio::test(start_paused = true)]
async fn cancelled_a5_cas_stalls_fresh_append_after_pending_tail_recovery() {
    let (ctx, delayed_response) = setup(false).await;
    delayed_response.hold_cas_after.store(1, Ordering::Relaxed);
    let handle = ctx.owner_store().await.unwrap();
    {
        let mut mutation = OwnerStore::new(&ctx, Arc::clone(&handle).lock_owned().await);
        let mut mutation_rpc = Box::pin(mutation.store.put(&delayed_response, put("original")));
        tokio::select! {
            biased;
            result = &mut mutation_rpc => panic!("CAS response should be held: {result:?}"),
            () = delayed_response.persisted.notified() => {}
        }
        drop(mutation_rpc);
        assert_eq!(mutation.store.owner().commit_index(), LogPosition(1));
        let (head, _) = load_head(&delayed_response, "p0").await.unwrap();
        assert_eq!(
            head.owner_history[&head.epoch.0].last_position,
            Some(LogPosition(2))
        );
    }

    expire_stall_budget().await;
    delayed_response.hold_head_read_after(1);
    assert_unkeyed_rejected(&ctx).await;
    assert!(handle.try_lock().is_ok());
    assert_stalled_keyed_retry_is_bounded(&ctx, &delayed_response).await;
    assert!(handle.try_lock().is_ok());
    let mut owner = handle.lock().await;
    let mut archive = MutationArchive::new(&ctx, Durability::Replicated)
        .await
        .unwrap();
    archive.admit_owner(owner.owner()).unwrap();
    let fresh = owner
        .put_with_owner_admission(&delayed_response, put("fresh"), |owner| {
            archive.admit_write(owner)
        })
        .await;
    assert!(matches!(fresh, Err(DocError::WriteAdmissionClosed)));
    assert_eq!(
        owner.owner().local_replica().last_point().await.position,
        LogPosition(2)
    );
    let retry = owner
        .put_with_owner_admission(&delayed_response, put("original"), |_| {
            panic!("retry must not append")
        })
        .await
        .unwrap();
    assert!(retry.deduplicated);
    assert_eq!(retry.version.position, LogPosition(2));
}

async fn expire_stall_budget() {
    tokio::time::advance(DEGRADED_WAIT_LIMIT + Duration::from_millis(10)).await;
}

async fn assert_unkeyed_rejected(ctx: &ServerContext) {
    use futures::poll;

    let request = lock_mutation_store(ctx, Durability::Replicated, false);
    tokio::pin!(request);
    let std::task::Poll::Ready(Err(status)) = poll!(&mut request) else {
        panic!("a closed gate must reject before network recovery");
    };
    assert_no_quorum(&status);
}

async fn assert_stalled_keyed_retry_is_bounded(ctx: &ServerContext, env: &HeldHeadResponse) {
    let (mut guard, mut archive) = lock_mutation_store(ctx, Durability::Replicated, true)
        .await
        .unwrap();
    let retry = run_mutation_op(
        ctx,
        archive.bounds_recovery(guard.store.owner()),
        guard
            .store
            .put_with_owner_admission(env, put("original"), |owner| archive.admit_write(owner)),
    );
    tokio::pin!(retry);
    tokio::select! {
        biased;
        result = &mut retry => panic!("head reconciliation must stall: {result:?}"),
        () = env.read_started.notified() => {}
    }
    expire_stall_budget().await;
    assert_no_quorum(&retry.await.unwrap_err());
}

fn assert_no_quorum(status: &Status) {
    assert_eq!(status.code(), tonic::Code::Unavailable);
    let detail = strata_proto::decode_error_detail(status.details()).unwrap();
    assert_eq!(detail.info.unwrap().reason, "NO_QUORUM");
}

async fn leave_rf2_tail(ctx: &ServerContext, env: &HeldHeadResponse) {
    let handle = ctx.owner_store().await.unwrap();
    let mut store = handle.lock().await;
    env.peer.available.store(false, Ordering::Relaxed);
    assert!(store.put(env, put("original")).await.is_err());
    assert_eq!(store.owner().commit_index(), LogPosition(1));
    assert_eq!(
        store.owner().local_replica().last_point().await.position,
        LogPosition(2)
    );
}

async fn cancel_shrink(ctx: &ServerContext, env: &HeldHeadResponse, hold_after: usize) {
    let handle = ctx.owner_store().await.unwrap();
    let mut store = handle.lock().await;
    env.hold_cas_after.store(hold_after, Ordering::Relaxed);
    let shrink = store.owner_mut().shrink_to_degraded(env);
    tokio::pin!(shrink);
    tokio::select! {
        biased;
        result = &mut shrink => panic!("shrink CAS response should be held: {result:?}"),
        () = env.persisted.notified() => {}
    }
}

#[tokio::test(start_paused = true)]
async fn cancelled_activation_cas_preserves_original_stall_deadline() {
    let (ctx, env) = setup(true).await;
    let _reporter = ctx.archive_durability.reporter();
    leave_rf2_tail(&ctx, &env).await;
    cancel_shrink(&ctx, &env, 2).await;
    let (head, _) = load_head(&env, "p0").await.unwrap();
    assert_eq!(
        head.owner_history[&head.epoch.0].last_position,
        Some(LogPosition(3))
    );

    expire_stall_budget().await;
    let (mut guard, _) = lock_mutation_store(&ctx, Durability::Replicated, true)
        .await
        .unwrap();
    let attempt = guard.store.owner().a5_attempt().unwrap();
    assert_eq!(guard.store.owner().commit_index(), LogPosition(1));
    let replay = guard
        .store
        .put_with_owner_admission(&env, put("original"), |_| panic!("replay appended"))
        .await
        .unwrap();
    assert!(replay.deduplicated);
    assert_eq!(guard.store.owner().commit_index(), LogPosition(3));
    assert_eq!(guard.store.owner().a5_attempt(), Some(attempt));
    drop(guard);
    assert_unkeyed_rejected(&ctx).await;
}

#[tokio::test(start_paused = true)]
async fn get_recovery_registers_a5_progress_before_unlocking() {
    let (ctx, env) = setup(true).await;
    let _reporter = ctx.archive_durability.reporter();
    leave_rf2_tail(&ctx, &env).await;
    cancel_shrink(&ctx, &env, 1).await;
    let (head, _) = load_head(&env, "p0").await.unwrap();
    assert!(head.degraded && !head.activated);

    let service = StrataDataService::new(Arc::downgrade(&ctx));
    let response = service
        .get(tonic::Request::new(GetRequest {
            keyspace: Some(KeyspaceRef {
                namespace: ctx.namespace.clone(),
                keyspace: ctx.keyspace.clone(),
            }),
            key: Some(TupleKey {
                components: vec![KeyValue {
                    value: Some(key_value::Value::StringValue("original".into())),
                }],
            }),
            ..GetRequest::default()
        }))
        .await
        .unwrap();
    assert!(response.into_inner().document.is_some());
    expire_stall_budget().await;
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    assert_unkeyed_rejected(&ctx).await;
}

#[tokio::test(start_paused = true)]
async fn live_shrink_stalls_admission_and_publishes_the_recovered_prefix() {
    let (ctx, env) = setup(true).await;
    let _reporter = ctx.archive_durability.reporter();
    leave_rf2_tail(&ctx, &env).await;
    let handle = ctx.owner_store().await.unwrap();
    let mut store = handle.lock().await;
    let prefix = store.subscribe_archive_prefix();
    store.owner_mut().shrink_to_degraded(&env).await.unwrap();
    assert_eq!(store.owner().commit_index(), LogPosition(3));
    assert_eq!(store.applied_position(), LogPosition(1));
    assert!(prefix.borrow().is_none());
    drop(store);

    expire_stall_budget().await;
    assert_unkeyed_rejected(&ctx).await;
    assert_eq!(prefix.borrow().as_ref().unwrap().applied, LogPosition(3));
    assert_eq!(
        handle
            .lock()
            .await
            .owner()
            .local_replica()
            .last_point()
            .await
            .position,
        LogPosition(3)
    );
}
