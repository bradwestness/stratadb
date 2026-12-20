use std::sync::Mutex;

use strata_substrate::{ObjectPath, memory::MemoryObjectStore};
use tokio::sync::oneshot;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Operation {
    Read,
    AdmittedWrite,
}

#[derive(Default)]
pub struct PausedMemoryStore {
    pub(super) inner: MemoryObjectStore,
    next: Mutex<Option<Pause>>,
}

struct Pause {
    path: ObjectPath,
    operation: Operation,
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

impl PausedMemoryStore {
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
