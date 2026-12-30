use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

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

#[tokio::test]
async fn await_initial_syncs_tracks_partial_failures_accurately() {
    let (tx1, rx1) = tokio::sync::oneshot::channel();
    let (tx2, rx2) = tokio::sync::oneshot::channel();
    let (tx3, rx3) = tokio::sync::oneshot::channel();
    let (tx4, rx4) = tokio::sync::oneshot::channel();

    let _ = tx1.send(Ok(Duration::from_millis(12)));
    let _ = tx2.send(Err("watch open failed".to_owned()));
    let _ = tx3.send(Ok(Duration::from_millis(24)));
    drop(tx4);

    let (hist, errs) = await_initial_syncs(vec![rx1, rx2, rx3, rx4], Duration::from_secs(2))
        .await
        .expect("partial sync should succeed");
    assert_eq!(hist.count(), 2);
    assert_eq!(errs, 2);
}

#[tokio::test]
async fn await_initial_syncs_fails_when_zero_subscribers_sync() {
    let (tx1, rx1) = tokio::sync::oneshot::channel();
    let (tx2, rx2) = tokio::sync::oneshot::channel();
    let _ = tx1.send(Err("partition not hosted".to_owned()));
    drop(tx2);

    let err = await_initial_syncs(vec![rx1, rx2], Duration::from_secs(2))
        .await
        .expect_err("zero synced subscribers must fail");
    let msg = err.to_string();
    assert!(msg.contains("zero watch subscribers"), "unexpected: {msg}");
    assert!(msg.contains("partition not hosted"), "unexpected: {msg}");
}

#[tokio::test]
async fn sync_timeout_aborts_and_drains_subscriber_tasks() {
    let stop = Arc::new(AtomicBool::new(false));
    let active = Arc::new(AtomicUsize::new(0));
    let mut guard = TaskGroupGuard::new(Arc::clone(&stop));
    let mut ready_rxs = Vec::new();
    let mut started_rxs = Vec::new();

    for _ in 0..2 {
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<ReadyOutcome>();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        ready_rxs.push(ready_rx);
        started_rxs.push(started_rx);
        let active_c = Arc::clone(&active);
        let stop_c = Arc::clone(&stop);
        guard.spawn(async move {
            let _counter = ActiveCounterGuard::enter(active_c);
            let _ = started_tx.send(());
            let _keep_alive = ready_tx;
            while !stop_c.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });
    }

    for rx in started_rxs {
        rx.await.expect("task started");
    }
    assert_eq!(active.load(Ordering::Acquire), 2);

    let err = await_initial_syncs(ready_rxs, Duration::from_millis(50))
        .await
        .expect_err("stalled subscriber must time out");
    assert!(err.to_string().contains("timed out"), "unexpected: {err}");

    guard.abort_and_drain().await;
    assert!(stop.load(Ordering::Acquire));
    assert_eq!(active.load(Ordering::Acquire), 0);
}
