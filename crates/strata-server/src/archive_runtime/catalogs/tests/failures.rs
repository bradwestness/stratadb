use std::sync::atomic::{AtomicUsize, Ordering};

use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, Stored};

use super::*;

#[derive(Default)]
struct FaultStore {
    inner: MemoryObjectStore,
    stall_second_read: bool,
    second_read_delay: Duration,
    second_reads: AtomicUsize,
    fail_first_catalog_put: bool,
    catalog_put_delay: Duration,
    catalog_puts: AtomicUsize,
}

impl ObjectStore for FaultStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path.as_str().ends_with("/000000000002.stsg") {
            self.second_reads.fetch_add(1, Ordering::Relaxed);
            if self.stall_second_read {
                return pending().await;
            }
            if !self.second_read_delay.is_zero() {
                tokio::time::sleep(self.second_read_delay).await;
            }
        }
        self.inner.get(path, range).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if path.as_str().starts_with("gen-1/catalogs/") {
            let attempt = self.catalog_puts.fetch_add(1, Ordering::Relaxed);
            if self.fail_first_catalog_put && attempt == 0 {
                return Err(StoreError::Unavailable("catalog store recovering".into()));
            }
            if !self.catalog_put_delay.is_zero() {
                tokio::time::sleep(self.catalog_put_delay).await;
            }
        }
        self.inner.put(path, body, mode).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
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

fn landed_prefix(sequence: u64) -> LandedPrefix {
    LandedPrefix {
        sequence,
        upload_epoch: Epoch(1),
    }
}

async fn stalled_read_store(config: &UploaderConfig) -> ArchiveEnv<FaultStore> {
    let env = ArchiveEnv::with_store(FaultStore {
        stall_second_read: true,
        ..FaultStore::default()
    });
    activated_store(env.primary_store(), config).await;
    land(&env, config, 1).await;
    land(&env, config, 2).await;
    env.clock().set_wall(FIRST_MINUTE * 1000);
    env
}

async fn assert_first_segment_cataloged(env: &ArchiveEnv<FaultStore>, config: &UploaderConfig) {
    let catalog = load_catalog(
        env.primary_store(),
        config.generation,
        &config.node_id,
        config.node_epoch,
        FIRST_MINUTE,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(catalog.archived_hwm["p0"], LogPosition(1));
    assert_eq!(catalog.segments.len(), 1);
    assert_eq!(catalog.segments[0].seq, 1);
}

#[tokio::test]
async fn rollover_publishes_verified_bucket_while_next_read_is_stalled() {
    let config = config();
    let env = stalled_read_store(&config).await;
    let (_tx, rx) = watch::channel(landed_prefix(2));
    let mut publisher = Publisher::new(&config);
    let mut follow =
        std::pin::pin!(publisher.follow(env.primary_store(), env.clock(), "p0", rx, pending()));
    poll_pending(follow.as_mut()).await;
    assert_eq!(env.primary_store().second_reads.load(Ordering::Relaxed), 1);

    env.clock().set_wall(NEXT_MINUTE * 1000);
    env.clock().advance(WALL_CHECK);
    poll_pending(follow.as_mut()).await;
    assert_first_segment_cataloged(&env, &config).await;
    assert_eq!(env.primary_store().second_reads.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn watch_closure_bounds_stalled_read_and_flushes_verified_prefix() {
    let config = config();
    let env = stalled_read_store(&config).await;
    let (tx, rx) = watch::channel(landed_prefix(2));
    let mut publisher = Publisher::new(&config);
    let mut follow =
        std::pin::pin!(publisher.follow(env.primary_store(), env.clock(), "p0", rx, pending()));
    poll_pending(follow.as_mut()).await;
    assert_eq!(env.primary_store().second_reads.load(Ordering::Relaxed), 1);

    drop(tx);
    let err = tokio::time::timeout(Duration::from_secs(2), follow)
        .await
        .expect("publisher exits within its shutdown budget")
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "shutdown deadline reached while reading landed segments"
    );
    assert_eq!(env.primary_store().second_reads.load(Ordering::Relaxed), 1);
    assert_first_segment_cataloged(&env, &config).await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_preserves_the_in_flight_segment_read() {
    for close_watch in [false, true] {
        let config = config();
        let env = ArchiveEnv::with_store(FaultStore {
            second_read_delay: Duration::from_millis(850),
            ..FaultStore::default()
        });
        activated_store(env.primary_store(), &config).await;
        land(&env, &config, 1).await;
        land(&env, &config, 2).await;
        env.clock().set_wall(FIRST_MINUTE * 1000);
        let (tx, rx) = watch::channel(landed_prefix(2));
        let (stop, stopped) = oneshot::channel();
        let mut publisher = Publisher::new(&config);
        let mut follow =
            std::pin::pin!(
                publisher.follow(env.primary_store(), env.clock(), "p0", rx, async {
                    let _ = stopped.await;
                })
            );
        poll_pending(follow.as_mut()).await;
        assert_eq!(env.primary_store().second_reads.load(Ordering::Relaxed), 1);

        tokio::time::advance(SHUTDOWN_READ_BUDGET).await;
        if close_watch {
            drop(tx);
        } else {
            stop.send(()).unwrap();
            poll_pending(follow.as_mut()).await;
            drop(tx);
        }
        follow.await.unwrap();

        assert_eq!(env.primary_store().second_reads.load(Ordering::Relaxed), 1);
        let catalog = load_catalog(
            env.primary_store(),
            1,
            &config.node_id,
            config.node_epoch,
            FIRST_MINUTE,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(catalog.archived_hwm["p0"], LogPosition(2));
        assert_eq!(catalog.segments.len(), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_allows_rollover_put_past_the_segment_read_deadline() {
    let config = config();
    let env = ArchiveEnv::with_store(FaultStore {
        catalog_put_delay: Duration::from_millis(800),
        ..FaultStore::default()
    });
    activated_store(env.primary_store(), &config).await;
    land(&env, &config, 1).await;
    env.clock().set_wall(FIRST_MINUTE * 1000);
    let (_tx, rx) = watch::channel(landed_prefix(1));
    let (stop, stopped) = oneshot::channel();
    let mut publisher = Publisher::new(&config);
    let mut follow =
        std::pin::pin!(
            publisher.follow(env.primary_store(), env.clock(), "p0", rx, async {
                stopped.await.unwrap();
            })
        );
    poll_pending(follow.as_mut()).await;

    env.clock().set_wall(NEXT_MINUTE * 1000);
    env.clock().advance(WALL_CHECK);
    stop.send(()).unwrap();
    poll_pending(follow.as_mut()).await;
    assert_eq!(env.primary_store().catalog_puts.load(Ordering::Relaxed), 1);
    follow.await.unwrap();

    assert_eq!(env.primary_store().catalog_puts.load(Ordering::Relaxed), 1);
    assert_first_segment_cataloged(&env, &config).await;
}

#[tokio::test]
async fn shutdown_retries_final_catalog_after_transient_put_failure() {
    let config = config();
    let env = ArchiveEnv::with_store(FaultStore {
        fail_first_catalog_put: true,
        ..FaultStore::default()
    });
    activated_store(env.primary_store(), &config).await;
    land(&env, &config, 1).await;
    env.clock().set_wall(FIRST_MINUTE * 1000);
    let (tx, rx) = watch::channel(landed_prefix(1));
    drop(tx);

    let mut publisher = Publisher::new(&config);
    let mut follow =
        std::pin::pin!(publisher.follow(env.primary_store(), env.clock(), "p0", rx, pending()));
    poll_pending(follow.as_mut()).await;
    assert_eq!(env.primary_store().catalog_puts.load(Ordering::Relaxed), 1);
    env.clock().advance(Duration::from_millis(100));
    tokio::time::timeout(Duration::from_secs(2), follow)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(env.primary_store().catalog_puts.load(Ordering::Relaxed), 2);
    assert_first_segment_cataloged(&env, &config).await;
}

#[tokio::test(start_paused = true)]
async fn shutdown_shortens_a_live_catalog_retry_delay() {
    let config = config();
    let env = ArchiveEnv::with_store(FaultStore {
        fail_first_catalog_put: true,
        ..FaultStore::default()
    });
    activated_store(env.primary_store(), &config).await;
    land(&env, &config, 1).await;
    env.clock().set_wall(FIRST_MINUTE * 1000);
    let (tx, rx) = watch::channel(landed_prefix(1));
    let mut publisher = Publisher::new(&config);
    let mut follow =
        std::pin::pin!(publisher.follow(env.primary_store(), env.clock(), "p0", rx, pending()));
    poll_pending(follow.as_mut()).await;
    env.clock().set_wall(NEXT_MINUTE * 1000);
    env.clock().advance(WALL_CHECK);
    poll_pending(follow.as_mut()).await;
    assert_eq!(env.primary_store().catalog_puts.load(Ordering::Relaxed), 1);

    drop(tx);
    poll_pending(follow.as_mut()).await;
    assert_eq!(env.primary_store().catalog_puts.load(Ordering::Relaxed), 1);
    env.clock().advance(SHUTDOWN_RETRY_DELAY);
    follow.await.unwrap();

    assert_eq!(env.primary_store().catalog_puts.load(Ordering::Relaxed), 2);
    assert_first_segment_cataloged(&env, &config).await;
}
