use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_node::coord::LivenessRenewer;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};
use tokio::sync::{Notify, watch};

use crate::archive_runtime;
use crate::config::dev_config;
use crate::runtime::{RunningNode, spawn_liveness_task_with_interval};

#[tokio::test]
async fn archive_launch_and_shutdown_do_not_wait_for_owner_mutex() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.expect("start full owner");
    let ctx = node.context();
    let store = ctx.owner_store().await.expect("activated owner store");
    let mutation = store.lock().await;
    let timeout = Duration::from_secs(2);

    let task = tokio::time::timeout(timeout, archive_runtime::spawn(ctx))
        .await
        .expect("launch archive worker while a mutation holds the store")
        .expect("archive worker handle");
    tokio::time::timeout(timeout, node.shutdown())
        .await
        .expect("node shuts down while a mutation holds the store")
        .expect("shutdown node");
    tokio::time::timeout(timeout, task)
        .await
        .expect("join archive worker while a mutation holds the store")
        .expect("archive worker exited cleanly");

    drop(mutation);
}

struct StallingPutStore {
    inner: MemoryObjectStore,
    put_entered: Arc<Notify>,
    release_put: Arc<Notify>,
    put_completed: Arc<AtomicUsize>,
}

impl ObjectStore for StallingPutStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.put_entered.notify_waiters();
        self.release_put.notified().await;
        let stored = self.inner.put(path, body, mode).await?;
        self.put_completed.fetch_add(1, Ordering::SeqCst);
        Ok(stored)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

struct StallingEnv {
    store: StallingPutStore,
    clock: ManualClock,
    transport: NoopTransport,
    rng: Mutex<SmallRng>,
}

impl Env for StallingEnv {
    type PrimaryStore = StallingPutStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        None
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self
            .rng
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard)
    }
}

#[tokio::test]
async fn liveness_task_cancels_stalled_renewal_on_shutdown_and_releases_env() {
    let put_entered = Arc::new(Notify::new());
    let release_put = Arc::new(Notify::new());
    let put_completed = Arc::new(AtomicUsize::new(0));
    let env = Arc::new(StallingEnv {
        store: StallingPutStore {
            inner: MemoryObjectStore::default(),
            put_entered: Arc::clone(&put_entered),
            release_put: Arc::clone(&release_put),
            put_completed: Arc::clone(&put_completed),
        },
        clock: ManualClock::default(),
        transport: NoopTransport,
        rng: Mutex::new(SmallRng::seed_from_u64(42)),
    });
    let renewer = LivenessRenewer::new("node-1", "zone-a", "http://127.0.0.1:9000", 1)
        .expect("construct renewer");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let notified = put_entered.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let task = spawn_liveness_task_with_interval(
        Arc::clone(&env),
        renewer,
        shutdown_rx,
        Duration::from_millis(1),
    );

    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("liveness task must enter object-store put");
    assert_eq!(Arc::strong_count(&env), 2);

    let _ = shutdown_tx.send_replace(true);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("shutdown must cancel stalled liveness renewal promptly")
        .expect("liveness task joined cleanly");

    assert_eq!(
        Arc::strong_count(&env),
        1,
        "liveness task must drop Arc<Env> immediately on shutdown"
    );
    release_put.notify_waiters();
    assert_eq!(
        put_completed.load(Ordering::SeqCst),
        0,
        "cancelled liveness renewal must not publish a post-shutdown heartbeat"
    );
}

#[tokio::test]
async fn liveness_task_exits_immediately_when_already_shut_down() {
    let put_completed = Arc::new(AtomicUsize::new(0));
    let env = Arc::new(StallingEnv {
        store: StallingPutStore {
            inner: MemoryObjectStore::default(),
            put_entered: Arc::new(Notify::new()),
            release_put: Arc::new(Notify::new()),
            put_completed: Arc::clone(&put_completed),
        },
        clock: ManualClock::default(),
        transport: NoopTransport,
        rng: Mutex::new(SmallRng::seed_from_u64(7)),
    });
    let renewer = LivenessRenewer::new("node-1", "zone-a", "http://127.0.0.1:9000", 1)
        .expect("construct renewer");
    let (_shutdown_tx, shutdown_rx) = watch::channel(true);

    let task = spawn_liveness_task_with_interval(
        Arc::clone(&env),
        renewer,
        shutdown_rx,
        Duration::from_secs(60),
    );
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("already-shut-down liveness task must exit immediately")
        .expect("liveness task joined cleanly");
    assert_eq!(Arc::strong_count(&env), 1);
    assert_eq!(put_completed.load(Ordering::SeqCst), 0);
}
