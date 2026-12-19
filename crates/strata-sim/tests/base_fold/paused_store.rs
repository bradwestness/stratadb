//! One-shot pauses around object writes using the simulator's normal durable store.

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use strata_node::sst::manifest::CurrentManifest;
use strata_sim::SimEnv;
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy,
    SharedPrimaryStore, StoreError, Stored,
};
use tokio::sync::Notify;

pub(super) fn is_sst(path: &ObjectPath) -> bool {
    path.as_str()
        .rsplit_once('.')
        .is_some_and(|(_, extension)| extension == "sst")
}

#[derive(Clone, Copy)]
pub(super) enum Pause {
    TableCreated,
    BeforeTableRead,
    HoldTableReadback,
    BeforeReservation,
    BeforeVisibility,
    AfterVisibility,
    LoseVisibilityReply,
}

pub(super) struct PausedEnv {
    sim: SimEnv,
    pub(super) store: Arc<PausedStore>,
}

impl PausedEnv {
    pub(super) fn new(sim: SimEnv) -> Self {
        Self {
            store: Arc::new(PausedStore {
                inner: sim.primary_store().clone(),
                next: Mutex::new(None),
                fail_current_readback: AtomicBool::new(false),
                table_readback: tokio::sync::Mutex::new(()),
                readback_busy: Notify::new(),
                reached: Notify::new(),
                release: Notify::new(),
                release_reservation: Notify::new(),
            }),
            sim,
        }
    }
}

impl SharedPrimaryStore for PausedEnv {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        Arc::clone(&self.store)
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        Arc::new(self.sim.clock().clone())
    }
}

impl Env for PausedEnv {
    type PrimaryStore = PausedStore;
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

pub(super) struct PausedStore {
    inner: <SimEnv as Env>::PrimaryStore,
    next: Mutex<Option<Pause>>,
    fail_current_readback: AtomicBool,
    table_readback: tokio::sync::Mutex<()>,
    pub(super) readback_busy: Notify,
    pub(super) reached: Notify,
    pub(super) release: Notify,
    pub(super) release_reservation: Notify,
}

impl PausedStore {
    pub(super) fn pause(&self, point: Pause) {
        *self.next.lock().unwrap() = Some(point);
    }

    fn take_pause(&self, path: &ObjectPath, body: &Bytes) -> Option<Pause> {
        let mut next = self.next.lock().unwrap();
        let matches = match *next {
            Some(Pause::TableCreated) => is_sst(path),
            Some(Pause::BeforeReservation) => {
                path.as_str().ends_with("/current")
                    && serde_json::from_slice::<CurrentManifest>(body)
                        .is_ok_and(|current| current.manifest_version < current.reserved_through)
            }
            Some(Pause::BeforeVisibility | Pause::AfterVisibility | Pause::LoseVisibilityReply) => {
                path.as_str().ends_with("/current")
                    && serde_json::from_slice::<CurrentManifest>(body).is_ok_and(|current| {
                        current.manifest_version != 0
                            && current.manifest_version == current.reserved_through
                    })
            }
            Some(Pause::BeforeTableRead | Pause::HoldTableReadback) | None => false,
        };
        if matches { next.take() } else { None }
    }

    async fn block(&self) {
        self.reached.notify_one();
        self.release.notified().await;
    }
}

impl ObjectStore for PausedStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let pause = {
            let mut next = self.next.lock().unwrap();
            if is_sst(path) && matches!(*next, Some(Pause::BeforeTableRead)) {
                next.take()
            } else {
                None
            }
        };
        if pause.is_some() {
            self.block().await;
        }
        if path.as_str().ends_with("/current")
            && self.fail_current_readback.swap(false, Ordering::Relaxed)
        {
            return Err(StoreError::Unavailable(
                "lost current pointer readback".into(),
            ));
        }
        self.inner.get(path, range).await
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        if !is_sst(path) {
            return self.get(path, range).await;
        }
        let Ok(_admission) = self.table_readback.try_lock() else {
            self.readback_busy.notify_one();
            return Err(StoreError::Unavailable(
                "table readback is already in progress".into(),
            ));
        };
        let pause = {
            let mut next = self.next.lock().unwrap();
            matches!(*next, Some(Pause::HoldTableReadback)).then(|| next.take())
        };
        if pause.is_some() {
            self.block().await;
        }
        self.get(path, range).await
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
        let pause = self.take_pause(path, &body);
        if matches!(pause, Some(Pause::LoseVisibilityReply)) {
            self.fail_current_readback.store(true, Ordering::Relaxed);
            return Err(StoreError::Indeterminate(path.to_string()));
        }
        if matches!(pause, Some(Pause::BeforeReservation)) {
            self.reached.notify_one();
            self.release_reservation.notified().await;
        }
        if matches!(pause, Some(Pause::BeforeVisibility)) {
            self.block().await;
        }
        let stored = self.inner.put(path, body, mode).await?;
        if matches!(pause, Some(Pause::TableCreated | Pause::AfterVisibility)) {
            self.block().await;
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
