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

struct Stall {
    entered: Option<oneshot::Sender<()>>,
    release: mpsc::Receiver<()>,
}

impl Stall {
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

    fn wait_once(&mut self) {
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
}

impl ReadStage {
    async fn read(self, store: FilesystemObjectStore, segment: ObjectPath, mut stall: Stall) {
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
                        read_payload_range,
                    )
                    .await;
            }
            Self::Payload => {
                let _ = store
                    .read_advisory_with(
                        &segment,
                        None,
                        sync_dir,
                        move |file, path, header, range| {
                            stall.wait_once();
                            read_payload_range(file, path, header, range)
                        },
                    )
                    .await;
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
        }
    }
}

#[test]
fn cancelled_advisory_directory_sync_allows_put_and_runtime_teardown() {
    verify_cancelled_read(ReadStage::DirectorySync);
}

#[test]
fn cancelled_advisory_payload_read_allows_put_and_runtime_teardown() {
    verify_cancelled_read(ReadStage::Payload);
}

#[test]
fn cancelled_advisory_catalog_scan_allows_runtime_teardown() {
    verify_cancelled_read(ReadStage::CatalogScan);
}

fn verify_cancelled_read(stage: ReadStage) {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open fs store");
    let segment = ObjectPath::parse("segments/node/1.stsg").expect("segment path");
    let (stall, entered, release) = Stall::new();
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
            let read = tokio::spawn(stage.read(store.with_advisory_reads(), segment, stall));
            tokio::time::timeout(DEADLINE, entered)
                .await
                .expect("read reached stalled operation")
                .expect("read worker started");
            read.abort();
            assert!(read.await.expect_err("read cancelled").is_cancelled());

            let liveness = ObjectPath::parse("liveness/node").expect("liveness path");
            tokio::time::timeout(
                DEADLINE,
                store.put(&liveness, Bytes::new(), PutMode::Create),
            )
            .await
            .expect("unrelated PUT completes while the read remains stalled")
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
async fn advisory_read_rechecks_the_link_after_directory_sync() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open fs store");
    let segment = ObjectPath::parse("segments/node/1.stsg").expect("segment path");
    store
        .put(&segment, Bytes::from_static(b"old"), PutMode::Create)
        .await
        .expect("create segment");
    let (mut stall, entered, release) = Stall::new();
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
                read_payload_range,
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
