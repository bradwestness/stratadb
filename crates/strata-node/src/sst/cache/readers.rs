//! Single-flight fills for verified SST readers.

use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{Arc, Mutex, Weak},
};

use strata_substrate::{Clock, ObjectPath, ObjectStore, StoreError};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use super::{Blocks, FillAdmission, Lru, locked};
use crate::sst::{
    SstReader, SstRecord, SstStoreError, TABLE_READ_TIMEOUT,
    manifest::{ManifestScope, SstRef},
    objects::TableReader,
};

mod requests;
mod signals;

use requests::{Pending, Requests};
use signals::Signals;

type Deadline = Pin<Box<dyn Future<Output = ()> + Send>>;

enum Access {
    Hit(Arc<SstReader>),
    Join(Pending),
    Fill(OwnedMutexGuard<()>),
}

pub(super) struct Readers {
    retained: Mutex<Lru<ObjectPath, SstReader>>,
    slot: Arc<AsyncMutex<()>>,
    signals: Signals,
    deadline: Box<dyn Fn() -> Deadline + Send + Sync>,
}

impl Readers {
    pub(super) fn new(clock: Arc<impl Clock + 'static>) -> Self {
        Self {
            retained: Mutex::new(Lru::new(128, 128 * 1024 * 1024)),
            slot: Arc::new(AsyncMutex::new(())),
            signals: Signals::default(),
            deadline: Box::new(move || {
                let clock = Arc::clone(&clock);
                Box::pin(async move { clock.sleep(TABLE_READ_TIMEOUT).await })
            }),
        }
    }

    pub(super) async fn get<S: ObjectStore + 'static>(
        self: &Arc<Self>,
        store: &Arc<S>,
        scope: &ManifestScope,
        table: &SstRef,
        key: &[u8],
        blocks: &Arc<Blocks>,
        admission: FillAdmission,
    ) -> Result<Option<SstRecord>, SstStoreError> {
        // An overlong key cannot occur in a validated table. Use the equally
        // unmatchable empty key to bound the worker's copy while still verifying.
        let key = if key.len() > strata_keys::MAX_ENCODED_KEY_BYTES {
            &[][..]
        } else {
            key
        };
        let access = match admission {
            FillAdmission::Wait => self.access(&table.path, key).await?,
            FillAdmission::Immediate => self.try_access(&table.path)?,
        };
        match access {
            Access::Hit(reader) => blocks.get(&reader, &table.path, key),
            Access::Join(pending) => pending.wait().await,
            Access::Fill(slot) => {
                let (requests, pending) = Requests::start(key);
                self.signals.start(&table.path, &requests);
                let fill = Fill {
                    readers: Arc::downgrade(self),
                    path: table.path.clone(),
                    requests,
                    _slot: slot,
                };
                tokio::spawn(fill.run(
                    Arc::clone(store),
                    scope.clone(),
                    table.clone(),
                    Arc::downgrade(blocks),
                    (self.deadline)(),
                ));
                pending.wait().await
            }
        }
    }

    fn cached(&self, path: &ObjectPath) -> Option<Arc<SstReader>> {
        locked(&self.retained, |cache| cache.get(path))
    }

    fn retain(&self, path: &ObjectPath, reader: &Arc<SstReader>) {
        let weight = reader.retained_bytes() + path.as_str().len();
        locked(&self.retained, |cache| {
            cache.insert(path.clone(), Arc::clone(reader), weight);
        });
    }

    fn try_access(&self, path: &ObjectPath) -> Result<Access, SstStoreError> {
        if let Some(reader) = self.cached(path) {
            return Ok(Access::Hit(reader));
        }
        let slot = Arc::clone(&self.slot).try_lock_owned();
        // The preceding fill may have published a reader during admission.
        if let Some(reader) = self.cached(path) {
            return Ok(Access::Hit(reader));
        }
        slot.map(Access::Fill)
            .map_err(|_| SstStoreError::ReaderFillBusy)
    }

    async fn access(&self, path: &ObjectPath, key: &[u8]) -> Result<Access, SstStoreError> {
        if let Some(reader) = self.cached(path) {
            return Ok(Access::Hit(reader));
        }
        let mut active = self.signals.subscribe(path);
        let mut slot = pin!(Arc::clone(&self.slot).lock_owned());
        loop {
            let same_table = active.current();
            if let Some(reader) = self.cached(path) {
                return Ok(Access::Hit(reader));
            }
            if let Some(fill) = same_table
                && let Some(pending) = fill.join(key)?
            {
                return Ok(Access::Join(pending));
            }
            // Keep FIFO admission for distinct misses. When a fill starts, any
            // queued caller for that table can leave the queue and join it.
            tokio::select! {
                biased;
                slot = &mut slot => {
                    return Ok(self.cached(path).map_or(Access::Fill(slot), Access::Hit));
                }
                () = active.changed() => {}
            }
        }
    }
}

struct Fill {
    readers: Weak<Readers>,
    path: ObjectPath,
    requests: Arc<Requests>,
    _slot: OwnedMutexGuard<()>,
}

impl Fill {
    async fn run<S: ObjectStore>(
        self,
        store: Arc<S>,
        scope: ManifestScope,
        table: SstRef,
        blocks: Weak<Blocks>,
        deadline: Deadline,
    ) {
        // The worker owns admission until the read finishes or times out.
        let source = TableReader::pinned(store.as_ref(), &scope);
        let opened = tokio::select! {
            biased;
            () = deadline => Err(StoreError::Unavailable(
                format!("SST reader fill timed out for {}", self.path)
            ).into()),
            result = source.open_retained(&table) => result,
        };
        let completed = match (opened, blocks.upgrade()) {
            (Ok(reader), Some(blocks)) => self.resolve(reader, &blocks),
            (Err(error), _) => self.requests.fail(error),
            (Ok(_), None) => return,
        };
        // An awakened mutation may immediately need to fill the next table.
        drop(self);
        completed.send();
    }

    fn resolve(&self, reader: SstReader, blocks: &Blocks) -> requests::Completed {
        let path = &self.path;
        let reader = Arc::new(reader);
        if let Some(readers) = self.readers.upgrade() {
            readers.retain(path, &reader);
        }
        self.requests.finish(|key| blocks.get(&reader, path, key))
    }
}

impl Drop for Fill {
    fn drop(&mut self) {
        self.requests.close();
        if let Some(readers) = self.readers.upgrade() {
            readers.signals.finish(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        sync::atomic::{AtomicBool, Ordering},
        task::{Context, Poll, Wake, Waker},
    };

    use super::*;

    #[derive(Default)]
    struct Woken(AtomicBool);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn fill_transitions_wake_only_same_table_lookups() {
        let readers = Readers::new(Arc::new(strata_substrate::memory::ManualClock::default()));
        let previous = readers.slot.lock().await;
        let path = ObjectPath::parse("next").unwrap();
        let unrelated_path = ObjectPath::parse("unrelated").unwrap();
        let mut head = pin!(readers.access(&path, b"a"));
        let mut join = pin!(readers.access(&path, b"a"));
        let mut unrelated = pin!(readers.access(&unrelated_path, b"b"));
        let join_woken = Arc::new(Woken::default());
        let unrelated_woken = Arc::new(Woken::default());
        let join_waker = Waker::from(Arc::clone(&join_woken));
        let unrelated_waker = Waker::from(Arc::clone(&unrelated_woken));
        let mut head_cx = Context::from_waker(Waker::noop());
        let mut join_cx = Context::from_waker(&join_waker);
        let mut unrelated_cx = Context::from_waker(&unrelated_waker);
        assert!(head.as_mut().poll(&mut head_cx).is_pending());
        assert!(join.as_mut().poll(&mut join_cx).is_pending());
        assert!(unrelated.as_mut().poll(&mut unrelated_cx).is_pending());

        drop(previous);
        let Poll::Ready(Ok(Access::Fill(slot))) = head.as_mut().poll(&mut head_cx) else {
            panic!("first queued lookup must acquire admission");
        };
        let (requests, _pending) = Requests::start(b"a");
        readers.signals.start(&path, &requests);
        assert!(join_woken.0.load(Ordering::Relaxed));
        assert!(matches!(
            join.as_mut().poll(&mut join_cx),
            Poll::Ready(Ok(Access::Join(_)))
        ));
        readers.signals.finish(&path);
        assert!(!unrelated_woken.0.load(Ordering::Relaxed));
        drop(slot);
        assert!(unrelated_woken.0.load(Ordering::Relaxed));
        assert!(matches!(
            unrelated.as_mut().poll(&mut unrelated_cx),
            Poll::Ready(Ok(Access::Fill(_)))
        ));
    }
}
