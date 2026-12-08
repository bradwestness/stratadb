//! Integration and concurrency tests for in-memory substrate adapters (`OS1`–`OS11`,
//! `LD1`–`LD4`, `CK1`–`CK3`, and `ManualClock` wakeup races).

use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore};
use strata_substrate::testkit::{
    ObjectStoreSuiteConfig, run_clock_suite, run_log_device_suite, run_object_store_suite,
};
use strata_substrate::{
    Clock, Epoch, LogDevice, LogEntry, LogPosition, ObjectPath, ObjectStore, PutMode, ReplicaMeta,
    StoreError,
};

#[tokio::test]
async fn memory_object_store_passes_conformance_suite() {
    let store = Arc::new(MemoryObjectStore::default());
    run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
        .await
        .expect("memory object store must pass OS1-OS11");
}

#[tokio::test]
async fn memory_log_device_passes_conformance_suite() {
    let device = MemoryLogDevice::new();
    run_log_device_suite(&device)
        .await
        .expect("memory log device must pass LD1-LD4");
}

#[tokio::test]
async fn manual_clock_passes_conformance_suite() {
    let clock = Arc::new(ManualClock::default());
    let driver = Arc::clone(&clock);
    let handle = tokio::spawn(async move {
        for _ in 0..10 {
            tokio::task::yield_now().await;
            driver.advance(Duration::from_millis(5));
        }
    });
    run_clock_suite(clock.as_ref(), Duration::from_millis(10))
        .await
        .expect("manual clock must pass CK1-CK3");
    handle.await.expect("clock driver task");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_clock_sleep_does_not_lose_concurrent_wakeup() {
    for _ in 0..200 {
        let clock = Arc::new(ManualClock::default());
        let driver = Arc::clone(&clock);
        let mut sleep_fut = Box::pin({
            let clock = Arc::clone(&clock);
            async move {
                clock.sleep(Duration::from_millis(10)).await;
            }
        });
        // Poll once at t=0 so `sleep` captures `target = 10ms` before `waker`
        // runs; otherwise `waker` could finish before `sleep` is ever polled.
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            sleep_fut.as_mut().poll(&mut cx).is_pending(),
            "sleep must be pending before clock advances"
        );

        let sleeper = tokio::spawn(sleep_fut);
        let waker = tokio::spawn(async move {
            // First advance wakes `sleeper` into a second loop iteration where
            // it races `notified.enable()` directly against the final advance.
            driver.advance(Duration::from_millis(1));
            driver.advance(Duration::from_millis(9));
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            sleeper.await.expect("sleeper task");
            waker.await.expect("waker task");
        })
        .await
        .expect("ManualClock::sleep must not deadlock on concurrent advance()");
    }
}

#[tokio::test]
async fn unpolled_memory_futures_do_not_mutate_state() {
    let store = MemoryObjectStore::default();
    let path = ObjectPath::parse("lazy/key").expect("path");
    tokio::select! {
        biased;
        () = std::future::ready(()) => {}
        _ = store.put(&path, Bytes::from_static(b"unpolled"), PutMode::Create) => {
            panic!("biased ready branch must win without polling put");
        }
    }
    assert!(matches!(
        store.head(&path).await,
        Err(StoreError::NotFound(_))
    ));

    store
        .put(&path, Bytes::from_static(b"committed"), PutMode::Create)
        .await
        .expect("create");
    drop(store.delete(&path));
    assert!(store.head(&path).await.is_ok());

    let log = MemoryLogDevice::new();
    let entry = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: Bytes::from_static(b"x"),
    };
    drop(log.append(None, std::slice::from_ref(&entry)));
    assert_eq!(log.read(LogPosition(1), 10).await.expect("read"), []);
    drop(log.save_meta(&ReplicaMeta {
        promised_epoch: Epoch(9),
        ..ReplicaMeta::default()
    }));
    assert!(log.load_meta().await.expect("meta").is_none());
}
