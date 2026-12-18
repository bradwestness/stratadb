use std::fs;
use std::os::fd::OwnedFd;
use std::path::Path;
use std::thread;

use rustix::fs::{CWD, Mode, OFlags, mkfifoat, open};
use rustix::io::Errno;
use strata_host::{FilesystemObjectStore, TonicPeerTransport, TonicTransportConfig};
use tokio::time::timeout;

use super::*;
use crate::archive_runtime::ArchiveUploadEnv;
use crate::env::{ConfiguredObjectStore, ServerEnv};

const DEADLINE: Duration = Duration::from_secs(5);

fn context(store: FilesystemObjectStore, config: &UploaderConfig) -> ServerContext {
    let env = Arc::new(ServerEnv::new(
        ConfiguredObjectStore::Filesystem(store),
        None,
        TonicPeerTransport::new(TonicTransportConfig::default()),
    ));
    ServerContext::new(
        config.node_id.clone(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        "p0".into(),
        "default".into(),
        "default".into(),
        env,
        None,
    )
}

async fn connect_writer(segment: &Path) -> OwnedFd {
    loop {
        match open(segment, OFlags::WRONLY | OFlags::NONBLOCK, Mode::empty()) {
            Ok(writer) => return writer,
            // Opening the writer succeeds only once the publisher reaches the FIFO.
            Err(Errno::NXIO) => tokio::task::yield_now().await,
            Err(err) => panic!("open stalled suffix segment writer: {err}"),
        }
    }
}

#[tokio::test]
async fn stalled_suffix_verification_allows_put_and_runtime_teardown() {
    let dir = tempfile::tempdir().unwrap();
    let store = FilesystemObjectStore::open(dir.path()).unwrap();
    let config = config();
    activated_store(&store, &config).await;
    let ctx = Arc::new(context(store.clone(), &config));
    let segment = dir
        .path()
        .join("objects/gen-1/segments/p0/standard/_4e6f64652d41/9/000000000001.stsg@obj");
    fs::create_dir_all(segment.parent().unwrap()).unwrap();
    mkfifoat(CWD, &segment, Mode::RUSR | Mode::WUSR).unwrap();

    let (_landed, rx) = watch::channel(LandedPrefix {
        sequence: 1,
        upload_epoch: Epoch(1),
    });
    let (done, mut stopped) = oneshot::channel();
    let runner_ctx = Arc::clone(&ctx);
    let runner = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(run(&runner_ctx, &config, rx, LogPosition(1)));
        drop(runtime);
        done.send(()).unwrap();
    });

    // Keep the writer open without sending bytes, stalling the framed header read.
    let writer = timeout(DEADLINE, connect_writer(&segment))
        .await
        .expect("publisher reached suffix verification GET");
    let liveness = ObjectPath::parse("liveness/node").unwrap();
    let put = timeout(
        DEADLINE,
        store.put(&liveness, Bytes::new(), PutMode::Create),
    )
    .await;
    ctx.trigger_shutdown();
    let shutdown = timeout(DEADLINE, &mut stopped).await;

    drop(writer);
    runner.join().unwrap();
    assert!(
        matches!(&put, Ok(Ok(_))) && matches!(shutdown, Ok(Ok(()))),
        "PUT and runtime teardown must complete while suffix verification is stalled: \
         PUT {put:?}, teardown {shutdown:?}"
    );
}

#[tokio::test]
async fn stalled_segment_readback_allows_put_and_runtime_teardown() {
    let dir = tempfile::tempdir().unwrap();
    let store = FilesystemObjectStore::open(dir.path()).unwrap();
    let config = config();
    let ctx = Arc::new(context(store.clone(), &config));
    let segment = dir
        .path()
        .join("objects/gen-1/segments/p0/standard/_4e6f64652d41/9/000000000001.stsg@obj");
    fs::create_dir_all(segment.parent().unwrap()).unwrap();
    mkfifoat(CWD, &segment, Mode::RUSR | Mode::WUSR).unwrap();

    let (stop, shutdown) = oneshot::channel();
    let (done, mut stopped) = oneshot::channel();
    let runner = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let (handle, uploader) = SegmentUploader::new_for_partition(
            Arc::new(ArchiveUploadEnv::new(Arc::clone(&ctx.env))),
            config,
            ArchivePartition::P0,
        )
        .unwrap();
        let receipt = handle.try_queue(Epoch(1), frame(1)).unwrap();
        drop(handle);
        runtime.block_on(async {
            uploader
                .run_until(async { shutdown.await.unwrap() })
                .await
                .unwrap();
            assert!(matches!(receipt.wait().await, Err(UploadError::Stopped)));
        });
        drop(runtime);
        done.send(()).unwrap();
    });

    // Hold the FIFO open through both the collision read and shutdown reconciliation.
    let writer = timeout(DEADLINE, connect_writer(&segment))
        .await
        .expect("uploader reached collision readback");
    let liveness = ObjectPath::parse("liveness/node").unwrap();
    let put = timeout(
        DEADLINE,
        store.put(&liveness, Bytes::new(), PutMode::Create),
    )
    .await;
    stop.send(()).unwrap();
    let shutdown = timeout(DEADLINE, &mut stopped).await;

    drop(writer);
    runner.join().unwrap();
    assert!(
        matches!(&put, Ok(Ok(_))) && matches!(shutdown, Ok(Ok(()))),
        "PUT and runtime teardown must complete while segment readback is stalled: \
         PUT {put:?}, teardown {shutdown:?}"
    );
}
