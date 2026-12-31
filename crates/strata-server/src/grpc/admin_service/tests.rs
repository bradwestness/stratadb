use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;

use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, Stored,
};
use tokio::sync::{Notify, watch};
use tonic::Code;

use crate::env::{ConfiguredObjectStore, ServerEnv};

use super::helpers::load_head_or_shutdown;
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
