use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_node::archive::{SegmentUploader, UploadError, UploaderConfig, segment_path};
use strata_node::coord::RetentionClass;
use strata_node::repl::{StleHeader, StleKind, encode_stle};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, NoopTransport};
use strata_substrate::{Env, Epoch, LogPosition};
use tempfile::TempDir;

use super::super::io::object_file_path;
use super::{FilesystemObjectStore, LOCK_FILE_NAME, open_lock_file};

#[derive(Debug)]
struct UploadEnv {
    store: FilesystemObjectStore,
    clock: ManualClock,
    transport: NoopTransport,
}

impl Env for UploadEnv {
    type PrimaryStore = FilesystemObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        None
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut SmallRng::seed_from_u64(0))
    }
}

async fn cancel_contended_upload(store: FilesystemObjectStore) {
    let env = Arc::new(UploadEnv {
        store,
        clock: ManualClock::default(),
        transport: NoopTransport,
    });
    let (handle, uploader) = SegmentUploader::new(
        Arc::clone(&env),
        UploaderConfig {
            generation: 1,
            retention_class: RetentionClass::Standard,
            node_id: "node-a".into(),
            node_epoch: 1,
            flush_tick: Duration::from_millis(25),
            max_in_flight: 1,
        },
    )
    .expect("create uploader");
    let epoch = Epoch(1);
    let frame = encode_stle(
        &StleHeader {
            version: 1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: 1,
            epoch,
            position: LogPosition(1),
            hlc_us: 0,
            prev_epoch: epoch,
        },
        b"payload",
    )
    .expect("encode frame");
    let receipt = handle.try_queue(epoch, frame).expect("queue frame");
    drop(handle); // Flush without advancing the uploader's manual clock.
    let worker = tokio::spawn(uploader.run());

    env.store.inner.lock.contended.notified().await;
    worker.abort();
    assert!(worker.await.expect_err("worker cancelled").is_cancelled());
    assert!(matches!(receipt.wait().await, Err(UploadError::Stopped)));
}

#[test]
fn cancelling_archive_upload_allows_runtime_shutdown_while_store_is_locked() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open store");
    let slot = segment_path(1, RetentionClass::Standard, "node-a", 1, 1).expect("path");
    let object = object_file_path(&store.inner.objects_root, &slot).expect("object file");
    let lock = open_lock_file(&dir.path().join(LOCK_FILE_NAME)).expect("open independent lock");
    lock.lock().expect("hold store lock");
    let (finished, shutdown) = mpsc::channel();
    let runner = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .max_blocking_threads(1)
            .build()
            .expect("runtime");
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), cancel_contended_upload(store))
                .await
                .expect("cancel contended upload");
        });
        drop(runtime);
        finished.send(()).expect("signal runtime shutdown");
    });

    // Let the runtime exit normally while the lock is still held. Release it before
    // joining the test thread so a regression can fail without hanging the suite.
    let stopped_while_locked = shutdown.recv_timeout(Duration::from_secs(10));
    drop(lock);
    runner.join().expect("join uploader thread");
    stopped_while_locked.expect("runtime shut down with store still locked");
    assert!(!object.exists(), "cancelled PUT never created the segment");
}
