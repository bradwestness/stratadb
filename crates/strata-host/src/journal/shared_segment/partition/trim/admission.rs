//! Transfers cut authority to the writer only while the queue admission is live.

use std::future::pending;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::time::sleep_until;

#[derive(Clone)]
pub(super) struct Revocation {
    shutdown: Option<watch::Receiver<bool>>,
    // The journal writer runs on its own thread, outside the async runtime.
    deadline: Option<Instant>,
}

impl Revocation {
    pub(super) fn new(shutdown: Option<watch::Receiver<bool>>, budget: Option<Duration>) -> Self {
        Self {
            shutdown,
            deadline: budget.map(|budget| Instant::now() + budget),
        }
    }

    fn is_revoked(&self) -> bool {
        self.shutdown
            .as_ref()
            .is_some_and(|shutdown| *shutdown.borrow() || shutdown.has_changed().is_err())
            || self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub(super) async fn wait(self) {
        let deadline = async {
            match self.deadline {
                Some(deadline) => sleep_until(deadline.into()).await,
                None => pending().await,
            }
        };
        tokio::select! {
            biased;
            () = wait_for_shutdown(self.shutdown) => {},
            () = deadline => {},
        }
    }
}

pub(super) async fn wait_for_shutdown(shutdown: Option<watch::Receiver<bool>>) {
    if let Some(mut shutdown) = shutdown {
        let _ = shutdown.wait_for(|cancelled| *cancelled).await;
    } else {
        pending::<()>().await;
    }
}

// The queued operation owns the authority guards. Revoking it releases them
// without waiting for the journal writer to make progress.
pub(super) struct TrimAdmission<T>(Arc<Mutex<Option<T>>>);

impl<T> TrimAdmission<T> {
    pub(super) fn new(operation: T) -> Self {
        Self(Arc::new(Mutex::new(Some(operation))))
    }

    pub(super) fn writer_claim(
        &self,
        revocation: Revocation,
    ) -> impl FnOnce() -> Option<T> + use<T> {
        let pending = Arc::clone(&self.0);
        move || {
            let (revoked, operation) = {
                let mut pending = pending.lock().unwrap_or_else(PoisonError::into_inner);
                (revocation.is_revoked(), pending.take())
            };
            if revoked { None } else { operation }
        }
    }

    pub(super) fn revoke(&self) -> bool {
        let operation = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        operation.is_some()
    }
}

impl<T> Drop for TrimAdmission<T> {
    fn drop(&mut self) {
        self.revoke();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_rejects_an_expired_cut_without_the_waiter_running() {
        let authority = Arc::new(());
        let admission = TrimAdmission::new(Arc::clone(&authority));
        let claim = admission.writer_claim(Revocation {
            shutdown: None,
            deadline: Some(Instant::now()),
        });

        assert!(claim().is_none());
        assert_eq!(Arc::strong_count(&authority), 1);
    }
}
