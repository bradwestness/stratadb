use std::io;
use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};
use tempfile::TempDir;
use tokio::sync::oneshot;

use super::super::io::{child_object_page, read_payload_range, sync_dir};
use super::super::reads::ReadMode;
use super::FilesystemObjectStore;

const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub(in crate::filesystem) struct PayloadStall {
    entered: Option<oneshot::Sender<()>>,
    release: mpsc::Receiver<()>,
}

impl PayloadStall {
    fn new() -> (Self, oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (started, entered) = oneshot::channel();
        let (release, released) = mpsc::channel();
        (
            Self {
                entered: Some(started),
                release: released,
            },
            entered,
            release,
        )
    }

    pub(in crate::filesystem) fn wait_once(&mut self) {
        if let Some(entered) = self.entered.take() {
            entered.send(()).expect("signal start of filesystem stall");
            let _ = self.release.recv();
        }
    }
}

enum ReadStage {
    DirectorySync,
    Payload,
    CatalogScan,
    LegacyListing,
}

impl ReadStage {
    async fn read(
        self,
        store: FilesystemObjectStore,
        segment: ObjectPath,
        mut stall: PayloadStall,
    ) {
        match self {
            Self::DirectorySync => {
                let _ = store
                    .read_advisory_with(
                        &segment,
                        None,
                        move |dir| {
                            stall.wait_once();
                            sync_dir(dir)
                        },
                        |file, path, header, range| {
                            read_payload_range(file, path, header, range, ReadMode::Advisory)
                        },
                    )
                    .await;
            }
            Self::Payload => {
                *store.inner.payload_stall.lock().unwrap() = Some(stall);
                let _ = store.get_for_readback(&segment, None).await;
            }
            Self::CatalogScan => {
                let prefix = ObjectPath::parse("segments/node").expect("prefix");
                let directory = store.inner.objects_root.join(prefix.as_str());
                let _ = ReadMode::Advisory
                    .run(move |check_cancelled| {
                        // Stall between opening the directory iterator and
                        // reading its first entry, then observe cancellation.
                        let stall = std::cell::RefCell::new(stall);
                        child_object_page(&directory, &prefix, None, NonZeroUsize::MIN, &|| {
                            stall.borrow_mut().wait_once();
                            check_cancelled()
                        })
                    })
                    .await;
            }
            Self::LegacyListing => {
                *store.inner.listing_stall.lock().unwrap() = Some(stall);
                let prefix = ObjectPath::parse("segments/node").unwrap();
                let _ = store.list_for_readback(Some(&prefix), None).await;
            }
        }
    }
}

#[test]
fn cancelled_advisory_directory_sync_allows_put_and_runtime_teardown() {
    verify_cancelled_read(ReadStage::DirectorySync);
}

#[test]
fn cancelled_readback_payload_allows_put_and_runtime_teardown() {
    verify_cancelled_read(ReadStage::Payload);
}

#[tokio::test]
async fn cancelled_readback_keeps_same_object_admission_until_worker_finishes() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open fs store");
    let reopened = FilesystemObjectStore::open(dir.path()).expect("reopen fs store");
    let stalled = ObjectPath::parse("sst/stalled").unwrap();
    let healthy = ObjectPath::parse("sst/healthy").unwrap();
    let payload = Bytes::from_static(b"table");
    for path in [&stalled, &healthy] {
        store
            .put(path, payload.clone(), PutMode::Create)
            .await
            .unwrap();
    }

    let (stall, entered, release) = PayloadStall::new();
    let read = tokio::spawn(ReadStage::Payload.read(store.clone(), stalled.clone(), stall));
    tokio::time::timeout(DEADLINE, entered)
        .await
        .unwrap()
        .unwrap();
    read.abort();
    assert!(read.await.unwrap_err().is_cancelled());

    for _ in 0..8 {
        let retry = tokio::time::timeout(DEADLINE, reopened.get_for_readback(&stalled, None))
            .await
            .expect("duplicate admission returned while the worker remained stalled");
        assert!(matches!(
            retry,
            Err(StoreError::Unavailable(message)) if message.contains("already in progress")
        ));
    }
    let other = tokio::time::timeout(DEADLINE, reopened.get_for_readback(&healthy, None))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(other.bytes, payload);

    drop(release);
    let recovered = tokio::time::timeout(DEADLINE, async {
        loop {
            match reopened.get_for_readback(&stalled, None).await {
                Err(StoreError::Unavailable(message))
                    if message.contains("already in progress") =>
                {
                    tokio::task::yield_now().await;
                }
                result => break result.unwrap(),
            }
        }
    })
    .await
    .expect("worker released the object's admission");
    assert_eq!(recovered.bytes, payload);
}

#[test]
fn cancelled_advisory_catalog_scan_allows_runtime_teardown() {
    verify_cancelled_read(ReadStage::CatalogScan);
}

#[test]
fn cancelled_legacy_readback_listing_allows_put_and_runtime_teardown() {
    verify_cancelled_read(ReadStage::LegacyListing);
}

fn verify_cancelled_read(stage: ReadStage) {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open fs store");
    let segment = ObjectPath::parse("segments/node/1.stsg").expect("segment path");
    let (stall, entered, release) = PayloadStall::new();
    let (finished, shutdown) = mpsc::channel();
    let runner = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            store
                .put(&segment, Bytes::from_static(b"segment"), PutMode::Create)
                .await
                .expect("create segment");
            let read = tokio::spawn(stage.read(store.clone(), segment, stall));
            tokio::time::timeout(DEADLINE, entered)
                .await
                .expect("read reached stalled operation")
                .expect("read worker started");
            let liveness = ObjectPath::parse("liveness/node").expect("liveness path");
            let mut put = std::pin::pin!(store.put(&liveness, Bytes::new(), PutMode::Create));
            let polled = futures::poll!(&mut put);
            read.abort();
            assert!(read.await.expect_err("read cancelled").is_cancelled());
            match polled {
                std::task::Poll::Ready(result) => result,
                std::task::Poll::Pending => tokio::time::timeout(DEADLINE, put)
                    .await
                    .expect("queued PUT completes while the read remains stalled"),
            }
            .expect("create liveness object");
        });
        drop(runtime);
        finished.send(()).expect("signal runtime shutdown");
    });

    let stopped_while_stalled = shutdown.recv_timeout(DEADLINE * 3);
    drop(release);
    runner.join().expect("join runtime thread");
    stopped_while_stalled.expect("runtime shut down with filesystem read still stalled");
}

#[tokio::test]
async fn readback_preserves_permission_denied_during_directory_sync() {
    let dir = TempDir::new().expect("tempdir");
    let mut store = FilesystemObjectStore::open(dir.path()).expect("open fs store");
    let path = ObjectPath::parse("manifests/CURRENT").expect("manifest path");
    store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .expect("create manifest");
    store.read_mode = ReadMode::Readback;

    let error = store
        .read_advisory_with(
            &path,
            None,
            |_| {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "directory access denied",
                ))
            },
            |file, path, header, range| {
                read_payload_range(file, path, header, range, ReadMode::Readback)
            },
        )
        .await
        .expect_err("directory access was denied");
    assert!(matches!(
        error,
        StoreError::Unreadable { path: found, reason }
            if found == path && reason == "confirm object directory durability: directory access denied"
    ));
}

#[tokio::test]
async fn advisory_read_rechecks_the_link_after_directory_sync() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open fs store");
    let segment = ObjectPath::parse("segments/node/1.stsg").expect("segment path");
    store
        .put(&segment, Bytes::from_static(b"old"), PutMode::Create)
        .await
        .expect("create segment");
    let (mut stall, entered, release) = PayloadStall::new();
    let reader = store.with_advisory_reads();
    let path = segment.clone();
    let read = tokio::spawn(async move {
        reader
            .read_advisory_with(
                &path,
                None,
                move |dir| {
                    stall.wait_once();
                    sync_dir(dir)
                },
                |file, path, header, range| {
                    read_payload_range(file, path, header, range, ReadMode::Advisory)
                },
            )
            .await
    });
    tokio::time::timeout(DEADLINE, entered)
        .await
        .expect("read reached directory sync")
        .expect("read worker started");
    tokio::time::timeout(DEADLINE, async {
        store.delete(&segment).await.expect("unlink opened object");
        store
            .put(&segment, Bytes::from_static(b"new"), PutMode::Create)
            .await
            .expect("recreate object and its ancestors");
    })
    .await
    .expect("replace object while read is stalled");
    drop(release);

    assert!(matches!(
        read.await.expect("join reader"),
        Err(StoreError::Unavailable(message)) if message.contains("changed while confirming")
    ));
    let found = store
        .with_advisory_reads()
        .get(&segment, None)
        .await
        .unwrap();
    assert_eq!(found.bytes, Bytes::from_static(b"new"));
}

struct PromiseGuard<'a>(&'a crate::FormattedJournal);

impl strata_substrate::PutAdmission for PromiseGuard<'_> {
    type Error = StoreError;

    fn dispatch<T>(self, submit: impl FnOnce() -> T) -> Result<T, StoreError> {
        use strata_substrate::{Epoch, LogDevice};

        let mut dispatched = None;
        self.0
            .with_promised_epoch(Epoch(1), || {
                dispatched = Some(submit());
                true
            })
            .map_err(|error| StoreError::Unavailable(error.to_string()))?;
        dispatched.ok_or_else(|| StoreError::Invalid("stale journal promise".into()))
    }
}

#[tokio::test]
async fn guarded_put_checks_the_durable_promise_after_the_file_lock_wait() {
    verify_promise_after_lock_wait(false).await;
    verify_promise_after_lock_wait(true).await;
}

async fn verify_promise_after_lock_wait(background: bool) {
    use strata_substrate::{Epoch, LogDevice, ReplicaMeta};

    use super::super::lock::{LOCK_FILE_NAME, open_lock_file};

    let dir = TempDir::new().unwrap();
    let root = dir.path().join("objects");
    let store = FilesystemObjectStore::open(&root).unwrap();
    let journal = crate::FormattedJournal::open_local(dir.path().join("journal")).unwrap();
    let path = ObjectPath::parse("manifests/current").unwrap();
    let bytes = Bytes::from_static(b"original");
    let original = store
        .put(&path, bytes.clone(), PutMode::Create)
        .await
        .unwrap();
    let mut meta = ReplicaMeta {
        promised_epoch: Epoch(1),
        ..ReplicaMeta::default()
    };
    journal.save_meta(&meta).await.unwrap();

    let lock = open_lock_file(&root.join(LOCK_FILE_NAME)).unwrap();
    lock.lock().unwrap();
    let mut put = std::pin::pin!(async {
        let body = Bytes::from_static(b"stale update");
        let mode = PutMode::Update(original.token.clone());
        let guard = PromiseGuard(&journal);
        if background {
            store
                .put_admitted_background(&path, body, mode, guard)
                .await
        } else {
            store.put_admitted(&path, body, mode, guard).await
        }
    });
    tokio::time::timeout(DEADLINE, async {
        tokio::select! {
            biased;
            () = store.inner.lock.contended.notified() => {}
            result = &mut put => panic!("put finished while the file lock was held: {result:?}"),
        }
    })
    .await
    .unwrap();

    meta.promised_epoch = Epoch(2);
    journal.save_meta(&meta).await.unwrap();
    drop(lock);
    assert!(matches!(
        tokio::time::timeout(DEADLINE, put).await.unwrap(),
        Err(StoreError::Invalid(message)) if message == "stale journal promise"
    ));
    let after = store.get(&path, None).await.unwrap();
    assert_eq!(after.token, original.token);
    assert_eq!(after.bytes, bytes);
}

#[tokio::test]
async fn cancelled_background_cas_keeps_the_lock_and_allows_runtime_teardown() {
    use std::fs::TryLockError;

    use strata_substrate::UnguardedPut;

    use super::super::lock::{LOCK_FILE_NAME, open_lock_file};

    let dir = TempDir::new().unwrap();
    let store = FilesystemObjectStore::open(dir.path()).unwrap();
    let path = ObjectPath::parse("manifests/current").unwrap();
    let original = store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    let next = Bytes::from_static(b"reserved");
    let (stall, entered, release) = PayloadStall::new();
    *store.inner.cas_stall.lock().unwrap() = Some(stall);
    let (cancel, cancelled) = oneshot::channel();
    let (finished, shutdown) = oneshot::channel();
    let runner_store = store.clone();
    let (cas_path, body, token) = (path.clone(), next.clone(), original.token.clone());
    let runner = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            tokio::select! {
                biased;
                result = runner_store.put_admitted_background(
                    &cas_path, body, PutMode::Update(token), UnguardedPut
                ) => panic!("CAS returned before cancellation: {result:?}"),
                result = cancelled => result.unwrap(),
            }
        });
        drop(runtime);
        let _ = finished.send(());
    });

    let reached = tokio::time::timeout(DEADLINE, entered).await;
    let _ = cancel.send(());
    let stopped_while_stalled = tokio::time::timeout(DEADLINE, shutdown).await;
    let lock = open_lock_file(&dir.path().join(LOCK_FILE_NAME)).unwrap();
    let held = lock.try_lock();
    drop(lock);
    drop(release);
    runner.join().unwrap();
    reached.expect("CAS reached the header read").unwrap();
    assert!(matches!(held, Err(TryLockError::WouldBlock)));
    stopped_while_stalled
        .expect("runtime shut down with CAS stalled")
        .unwrap();

    // A competing foreground CAS must still use its original token after the
    // dispatched background CAS finishes and releases the exclusive lock.
    let competing = tokio::time::timeout(
        DEADLINE,
        store.put(&path, Bytes::new(), PutMode::Update(original.token)),
    )
    .await
    .unwrap();
    assert!(matches!(competing, Err(StoreError::Precondition(_))));
    assert_eq!(store.get(&path, None).await.unwrap().bytes, next);
}
