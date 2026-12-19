//! Holds the reply to a head update or degraded upload after the store persists it.

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use strata_sim::SimEnv;
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};
use tokio::sync::Notify;

pub(super) struct PausedHeadEnv {
    sim: SimEnv,
    store: PausedHeadStore,
}

impl PausedHeadEnv {
    pub(super) fn new(sim: SimEnv) -> Self {
        Self {
            store: PausedHeadStore {
                inner: sim.primary_store().clone(),
                pause_update: AtomicBool::new(false),
                pause_upload: AtomicBool::new(false),
                release: Notify::new(),
            },
            sim,
        }
    }
}

impl Env for PausedHeadEnv {
    type PrimaryStore = PausedHeadStore;
    type Log = <SimEnv as Env>::Log;
    type PeerTransport = <SimEnv as Env>::PeerTransport;
    type EnvClock = <SimEnv as Env>::EnvClock;
    type Rng = <SimEnv as Env>::Rng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.sim.log_device()
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.sim.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.sim.clock()
    }

    fn local_node_epoch(&self, node: &str) -> Option<NonZeroU64> {
        self.sim.local_node_epoch(node)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.sim.with_rng(f)
    }
}

pub(super) struct PausedHeadStore {
    inner: <SimEnv as Env>::PrimaryStore,
    pause_update: AtomicBool,
    pause_upload: AtomicBool,
    release: Notify,
}

impl PausedHeadStore {
    pub(super) fn pause_next_update(&self) {
        self.pause_update.store(true, Ordering::Relaxed);
    }

    pub(super) fn pause_next_upload(&self) {
        self.pause_upload.store(true, Ordering::Relaxed);
    }

    pub(super) fn upload_is_paused(&self) -> bool {
        !self.pause_upload.load(Ordering::Relaxed)
    }

    pub(super) fn release_update(&self) {
        self.release.notify_one();
    }
}

impl ObjectStore for PausedHeadStore {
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
        let pause = match &mode {
            PutMode::Update(_) if path.as_str() == "partitions/p0/head" => Some(&self.pause_update),
            PutMode::Create if path.as_str().starts_with("partitions/p0/degraded/") => {
                Some(&self.pause_upload)
            }
            _ => None,
        };
        let stored = self.inner.put(path, body, mode).await?;
        if pause.is_some_and(|armed| armed.swap(false, Ordering::Relaxed)) {
            self.release.notified().await;
        }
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
