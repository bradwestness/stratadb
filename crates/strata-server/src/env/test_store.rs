use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use strata_substrate::{ObjectPath, memory::MemoryObjectStore};
use tokio::sync::oneshot;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Operation {
    Read,
    AdmittedWrite,
    WriteReceipt,
}

#[derive(Default)]
pub struct PausedMemoryStore {
    pub(super) inner: MemoryObjectStore,
    next: Mutex<Option<Pause>>,
    read_delay_ms: AtomicU64,
    head_delay_ms: AtomicU64,
}

struct Pause {
    path: ObjectPath,
    operation: Operation,
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

impl PausedMemoryStore {
    pub(crate) fn set_read_delay_ms(&self, delay: u64) {
        self.read_delay_ms.store(delay, Ordering::Relaxed);
    }

    pub(super) async fn delay_read(&self) {
        let delay = self.read_delay_ms.load(Ordering::Relaxed);
        if delay != 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    }

    pub(crate) fn set_head_delay_ms(&self, delay: u64) {
        self.head_delay_ms.store(delay, Ordering::Relaxed);
    }

    pub(super) async fn delay_head(&self) {
        let delay = self.head_delay_ms.load(Ordering::Relaxed);
        if delay != 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    }

    pub(crate) fn pause_next(
        &self,
        path: ObjectPath,
        operation: Operation,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        let mut next = self.next.lock().unwrap();
        assert!(next.is_none());
        *next = Some(Pause {
            path,
            operation,
            entered,
            resume,
        });
        (waiting, release)
    }

    pub(super) async fn pause(&self, path: &ObjectPath, operation: Operation) {
        let pause = {
            let mut next = self.next.lock().unwrap();
            if next
                .as_ref()
                .is_some_and(|p| p.path == *path && p.operation == operation)
            {
                next.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            pause.resume.await.unwrap();
        }
    }
}
