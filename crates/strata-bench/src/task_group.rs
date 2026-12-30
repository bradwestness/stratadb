//! Cancellation-safe spawned task group guard shared across `strata-bench` workloads.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use tokio::task::JoinSet;

/// Owns a group of spawned benchmark tasks and guarantees stop-signaling plus task abortion
/// on early return, task error, panic, or caller cancellation.
pub(crate) struct TaskGroupGuard<T: 'static> {
    stop: Arc<AtomicBool>,
    tasks: JoinSet<T>,
}

impl<T: 'static> TaskGroupGuard<T> {
    /// Creates an empty task group bound to the shared `stop` signal.
    pub(crate) fn new(stop: Arc<AtomicBool>) -> Self {
        Self {
            stop,
            tasks: JoinSet::new(),
        }
    }

    /// Spawns `task` into the managed task group.
    pub(crate) fn spawn<F>(&mut self, task: F)
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.tasks.spawn(task);
    }

    /// Signals `stop`, aborts all remaining tasks, and awaits their completion.
    pub(crate) async fn abort_and_drain(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
    }

    /// Awaits all spawned tasks, immediately aborting and draining remaining siblings on the
    /// first task panic or join error.
    pub(crate) async fn join_all(&mut self) -> Result<Vec<T>> {
        let mut outputs = Vec::with_capacity(self.tasks.len());
        while let Some(res) = self.tasks.join_next().await {
            match res {
                Ok(val) => outputs.push(val),
                Err(err) => {
                    self.abort_and_drain().await;
                    return Err(err.into());
                }
            }
        }
        Ok(outputs)
    }
}

impl<U: 'static> TaskGroupGuard<Result<U>> {
    /// Awaits all fallible tasks, immediately aborting and draining remaining siblings on the
    /// first task `Err` or panic.
    pub(crate) async fn try_join_all(&mut self) -> Result<Vec<U>> {
        let mut outputs = Vec::with_capacity(self.tasks.len());
        while let Some(res) = self.tasks.join_next().await {
            match res {
                Ok(Ok(val)) => outputs.push(val),
                Ok(Err(err)) => {
                    self.abort_and_drain().await;
                    return Err(err);
                }
                Err(join_err) => {
                    self.abort_and_drain().await;
                    return Err(join_err.into());
                }
            }
        }
        Ok(outputs)
    }
}

impl<T: 'static> Drop for TaskGroupGuard<T> {
    fn drop(&mut self) {
        if !self.tasks.is_empty() {
            self.stop.store(true, Ordering::Release);
            self.tasks.abort_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use anyhow::bail;

    use super::*;

    struct ActiveCounterGuard {
        active: Arc<AtomicUsize>,
    }

    impl ActiveCounterGuard {
        fn enter(active: Arc<AtomicUsize>) -> Self {
            active.fetch_add(1, Ordering::AcqRel);
            Self { active }
        }
    }

    impl Drop for ActiveCounterGuard {
        fn drop(&mut self) {
            self.active.fetch_sub(1, Ordering::AcqRel);
        }
    }

    struct NotifyDrop(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for NotifyDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    #[tokio::test]
    async fn join_all_aborts_and_drains_siblings_on_panic() {
        let stop = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let mut guard = TaskGroupGuard::new(Arc::clone(&stop));

        let active_c = Arc::clone(&active);
        let stop_c = Arc::clone(&stop);
        guard.spawn(async move {
            let _counter = ActiveCounterGuard::enter(active_c);
            let _ = started_tx.send(());
            while !stop_c.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });
        guard.spawn(async move {
            panic!("simulated worker panic");
        });

        started_rx.await.expect("sibling started");
        let res = guard.join_all().await;
        assert!(res.is_err());
        assert!(stop.load(Ordering::Acquire));
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn try_join_all_aborts_and_drains_siblings_immediately_on_error() {
        let stop = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (fail_gate_tx, fail_gate_rx) = tokio::sync::oneshot::channel::<()>();
        let mut guard = TaskGroupGuard::new(Arc::clone(&stop));

        let active_c = Arc::clone(&active);
        let stop_c = Arc::clone(&stop);
        guard.spawn(async move {
            let _counter = ActiveCounterGuard::enter(active_c);
            let _ = started_tx.send(());
            while !stop_c.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            Ok(())
        });

        guard.spawn(async move {
            let _ = fail_gate_rx.await;
            bail!("simulated preload failure");
        });

        started_rx.await.expect("sibling started");
        assert_eq!(active.load(Ordering::Acquire), 1);
        let _ = fail_gate_tx.send(());

        let err = tokio::time::timeout(Duration::from_secs(2), guard.try_join_all())
            .await
            .expect("try_join_all must return promptly after first error")
            .expect_err("error from failing task must propagate");
        assert!(
            err.to_string().contains("simulated preload failure"),
            "unexpected error: {err}"
        );
        assert!(stop.load(Ordering::Acquire));
        assert_eq!(active.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn drop_sets_stop_and_aborts_tasks_on_cancellation() {
        let stop = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let mut guard = TaskGroupGuard::new(Arc::clone(&stop));

        let active_c = Arc::clone(&active);
        let stop_c = Arc::clone(&stop);
        guard.spawn(async move {
            let _counter = ActiveCounterGuard::enter(active_c);
            let _notify = NotifyDrop(Some(dropped_tx));
            let _ = started_tx.send(());
            while !stop_c.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });

        started_rx.await.expect("task started");
        assert_eq!(active.load(Ordering::Acquire), 1);

        drop(guard);
        assert!(stop.load(Ordering::Acquire));
        tokio::time::timeout(Duration::from_secs(2), dropped_rx)
            .await
            .expect("dropped task should exit promptly")
            .expect("drop signal sent");
        assert_eq!(active.load(Ordering::Acquire), 0);
    }
}
