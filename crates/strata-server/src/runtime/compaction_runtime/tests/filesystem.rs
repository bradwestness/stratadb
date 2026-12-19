use std::fs;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::thread;

use rustix::fs::{CWD, Mode, OFlags, mkfifoat, open};
use rustix::io::Errno;
use strata_host::FilesystemObjectStore;
use strata_node::coord::{head_path, liveness_path};
use strata_substrate::{ObjectPath, memory::MemoryLogDevice};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::*;
use crate::env::{ConfiguredLogDevice, ConfiguredObjectStore};
use crate::runtime::fold_runtime::tests::owner_with_storage;

const DEADLINE: Duration = Duration::from_secs(5);
const VALUE: &[u8] = br#"{"value":1}"#;

#[tokio::test]
async fn promotion_reuses_the_reference_and_a_concurrent_cold_read_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, key, table) = folded_owner(dir.path()).await;
    let owner = ctx.owner_store().await.unwrap();
    let documents = owner.lock().await;
    let capture = documents.capture_fold().unwrap();
    let cold_read = documents.capture_eventual(&key).unwrap();
    drop(documents);

    // A promotion must be preparable even while a new open of the table would
    // stall. The writer keeps a reader blocked in the framed header read.
    let stalled = StalledObject::new(dir.path(), &table);
    let writer = open(
        &stalled.path,
        OFlags::RDWR | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .unwrap();
    let plan = timeout(
        DEADLINE,
        capture.prepare_compaction_promotion(ctx.env.as_ref()),
    )
    .await;
    drop(writer);
    stalled.restore();
    let mut promotion = plan
        .expect("promotion must not open the source SST")
        .unwrap()
        .unwrap()
        .reserve()
        .await
        .unwrap();

    let (published, read) = tokio::join!(promotion.publish(), cold_read.resolve());
    assert_eq!(read.unwrap().unwrap().json, VALUE);
    let published = published.unwrap();
    assert_eq!(
        published
            .try_adopt(ctx.env.as_ref(), &mut *owner.lock().await)
            .unwrap(),
        FoldAdoption::Installed
    );
}

#[tokio::test]
async fn stalled_compaction_head_read_allows_runtime_teardown() {
    verify_teardown(|ctx, _| head_path(&ctx.partition_id).unwrap()).await;
}

#[tokio::test]
async fn stalled_compaction_boot_read_allows_runtime_teardown() {
    verify_teardown(|ctx, _| liveness_path(&ctx.node_id).unwrap()).await;
}

#[tokio::test]
async fn stalled_compaction_grant_read_allows_runtime_teardown() {
    verify_teardown(|ctx, head| {
        ObjectPath::parse(format!(
            "cluster/manifest-boots/{}/grants/{}/{}/{}/{}",
            ctx.node_id, head.owner_node_epoch, head.generation, head.partition_id, head.epoch.0
        ))
        .unwrap()
    })
    .await;
}

async fn verify_teardown(
    path: impl FnOnce(&ServerContext, &strata_node::coord::PartitionHead) -> ObjectPath,
) {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, _, _) = folded_owner(dir.path()).await;
    let owner = ctx.owner_store().await.unwrap();
    let path = path(&ctx, owner.lock().await.owner().head());
    let stalled = StalledObject::new(dir.path(), &path);
    let (done, stopped) = oneshot::channel();
    let runner_ctx = Arc::clone(&ctx);
    let runner = thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(run(&runner_ctx, &Mutex::new(()))).unwrap();
        drop(runtime);
        done.send(()).unwrap();
    });

    let writer = timeout(DEADLINE, stalled.connect_writer()).await;
    ctx.trigger_shutdown();
    let shutdown = timeout(DEADLINE, stopped).await;

    let reached = writer.is_ok();
    drop(writer);
    stalled.restore();
    runner.join().unwrap();
    assert!(reached, "worker did not reach the stalled read of {path}");
    shutdown
        .expect("runtime exited while the read was still stalled")
        .unwrap();
}

async fn folded_owner(root: &Path) -> (Arc<ServerContext>, Bytes, ObjectPath) {
    let ctx = owner_with_storage(
        ConfiguredObjectStore::Filesystem(FilesystemObjectStore::open(root).unwrap()),
        ConfiguredLogDevice::Memory(MemoryLogDevice::new()),
    )
    .await;
    strata_node::coord::LivenessRenewer::new(&ctx.node_id, &ctx.zone, &ctx.advertise_addr, 1)
        .unwrap()
        .renew(ctx.env.as_ref())
        .await
        .unwrap();
    let owner = ctx.owner_store().await.unwrap();
    let key = encode_tuple(&[KeyElement::str("cold")]).unwrap();
    put_value(&ctx, &mut *owner.lock().await, &key, VALUE).await;
    let capture = owner.lock().await.capture_fold().unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), capture.scope().unwrap()).unwrap();
    let receipt = capture
        .publish_for_adoption(ctx.env.as_ref())
        .await
        .unwrap()
        .unwrap();
    let table = visible_manifest(&metadata).await.levels[0][0].path.clone();
    assert_eq!(
        receipt
            .try_adopt(ctx.env.as_ref(), &mut *owner.lock().await)
            .unwrap(),
        FoldAdoption::Installed
    );
    (ctx, key, table)
}

struct StalledObject {
    path: PathBuf,
    saved: PathBuf,
}

impl StalledObject {
    fn new(root: &Path, object: &ObjectPath) -> Self {
        let path = root.join("objects").join(format!("{object}@obj"));
        let saved = path.with_extension("saved");
        fs::rename(&path, &saved).unwrap();
        mkfifoat(CWD, &path, Mode::RUSR | Mode::WUSR).unwrap();
        Self { path, saved }
    }

    async fn connect_writer(&self) -> OwnedFd {
        loop {
            match open(&self.path, OFlags::WRONLY | OFlags::NONBLOCK, Mode::empty()) {
                Ok(writer) => return writer,
                // A writer can connect only once the worker opens the FIFO.
                Err(Errno::NXIO) => tokio::task::yield_now().await,
                Err(err) => panic!("open writer for {}: {err}", self.path.display()),
            }
        }
    }

    fn restore(self) {
        fs::rename(&self.saved, &self.path).unwrap();
    }
}
