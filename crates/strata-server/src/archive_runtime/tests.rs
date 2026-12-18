use std::future::pending;

use bytes::Bytes;
use futures::poll;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_keys::{KeyElement, encode_tuple};
use strata_node::archive::{Segment, segment_path};
use strata_node::coord::RetentionClass;
use strata_node::doc::{
    CommittedMutation, DocLogRecord, DocRecordKind, DocumentVersion, PutRequest,
};
use strata_node::repl::{LogRecord, STLE_VERSION_JOURNAL, StleHeader, StleKind, encode_stle};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, Stored,
};
use tokio::sync::Notify;

use super::*;
use crate::{RunningNode, dev_config};

pub(super) struct ArchiveEnv<S = MemoryObjectStore> {
    store: S,
    clock: ManualClock,
    transport: NoopTransport,
}

impl Default for ArchiveEnv {
    fn default() -> Self {
        Self::with_store(MemoryObjectStore::default())
    }
}

impl<S> ArchiveEnv<S> {
    pub(super) fn with_store(store: S) -> Self {
        Self {
            store,
            clock: ManualClock::default(),
            transport: NoopTransport,
        }
    }
}

impl<S: ObjectStore + 'static> Env for ArchiveEnv<S> {
    type PrimaryStore = S;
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

async fn seed_journal(node: &RunningNode, writes: usize) -> UploaderConfig {
    let ctx = node.context();
    let store = ctx.owner_store().await.unwrap();
    let mut store = store.lock().await;
    for i in 0..writes {
        store
            .put(
                node.env().as_ref(),
                PutRequest {
                    key: encode_tuple(&[KeyElement::String(format!("doc-{i}"))]).unwrap(),
                    json: Bytes::from_static(b"{}"),
                    if_version: None,
                    if_not_exists: false,
                    idempotency_key: None,
                },
            )
            .await
            .unwrap();
    }
    let head = store.owner().head();
    UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: ctx.node_id.clone(),
        node_epoch: node.env().local_node_epoch(&ctx.node_id).unwrap().get(),
        flush_tick: FLUSH_TICK,
        max_in_flight: 1,
    }
}

#[tokio::test]
async fn first_flush_spans_multiple_journal_pages_while_owner_mutex_is_held() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let writes = 96;
    let config = seed_journal(&node, writes).await;
    let path = segment_path(
        config.generation,
        RetentionClass::Standard,
        &config.node_id,
        config.node_epoch,
        1,
    )
    .unwrap();
    // Keep the archive clock stopped until the source has crossed three journal pages.
    let env = Arc::new(ArchiveEnv::default());
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config.clone()).unwrap();
    let worker = tokio::spawn(uploader.run());
    let mut cursor = ArchiveCursor::default();
    let timeout = Duration::from_secs(5);
    let (receipts, mut pending) = mpsc::channel(MAX_PENDING_RECEIPTS);
    let owner = node.context().owner_store().await.unwrap();
    // A subsequent mutation can keep the store locked across peer I/O.
    let locked = owner.lock().await;
    let applied = locked.subscribe_archive_prefix();
    tokio::time::timeout(
        timeout,
        cursor.queue_committed(node.context(), &config, &handle, &receipts, &applied),
    )
    .await
    .expect("queue all available journal pages before the first flush")
    .unwrap();
    assert_eq!(pending.len(), writes + 1);

    env.clock.advance(FLUSH_TICK);
    tokio::time::timeout(timeout, pending.recv().await.unwrap().receipt.wait())
        .await
        .unwrap()
        .unwrap();
    let object = env.store.get(&path, None).await.unwrap();
    let segment = Segment::decode(&object.bytes).unwrap();
    let [run] = segment.runs() else {
        panic!("expected a single contiguous run")
    };
    assert_eq!(run.index().first_pos, LogPosition(1));
    assert!(run.index().last_pos.0 > 32);

    drop(handle);
    tokio::time::timeout(timeout, worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        cursor.queued.position,
        LogPosition(u64::try_from(writes + 1).unwrap())
    );
    drop(locked);
    node.shutdown().await.unwrap();
}

pub(super) fn test_context() -> ServerContext {
    ServerContext::new(
        "node-a".into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        "p0".into(),
        "default".into(),
        "default".into(),
        Arc::new(ServerEnv::new(
            ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
            None,
            TonicPeerTransport::new(TonicTransportConfig::default()),
        )),
        None,
    )
}

#[derive(Default)]
struct HeldUploads {
    store: MemoryObjectStore,
    first_created: Notify,
    release_first: Notify,
    second_started: Notify,
}

impl ObjectStore for HeldUploads {
    fn redundancy(&self) -> Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.store.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.store.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if path.as_str().ends_with("/000000000001.stsg") {
            let stored = self.store.put(path, body, mode).await?;
            self.first_created.notify_one();
            self.release_first.notified().await;
            Ok(stored)
        } else {
            self.second_started.notify_one();
            pending().await
        }
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.store.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.store.delete(path).await
    }
}

const BARRIER: DocumentVersion = DocumentVersion {
    epoch: Epoch(1),
    position: LogPosition(1),
};

fn held_uploader() -> (
    Arc<ArchiveEnv<HeldUploads>>,
    UploadHandle,
    SegmentUploader<ArchiveEnv<HeldUploads>>,
    UploaderConfig,
) {
    let env = Arc::new(ArchiveEnv::with_store(HeldUploads::default()));
    let config = UploaderConfig {
        generation: 1,
        retention_class: RetentionClass::Standard,
        node_id: "node-a".into(),
        node_epoch: 1,
        flush_tick: FLUSH_TICK,
        max_in_flight: 1,
    };
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config.clone()).unwrap();
    (env, handle, uploader, config)
}

fn journal_frames(mut after: LogPoint, through: u64) -> Vec<ArchiveJournalFrame> {
    let data = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 0,
        request_fingerprint: 1,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: Bytes::from_static(b"missing"),
        }],
    }
    .encode()
    .unwrap();
    (after.position.0 + 1..=through)
        .map(|position| {
            let point = LogPoint {
                epoch: BARRIER.epoch,
                position: LogPosition(position),
            };
            let (kind, record) = if point.position == BARRIER.position {
                (
                    StleKind::Barrier,
                    LogRecord::Barrier {
                        epoch: BARRIER.epoch,
                    },
                )
            } else {
                (
                    StleKind::Write,
                    LogRecord::Data {
                        payload: data.clone(),
                    },
                )
            };
            let header = StleHeader {
                version: STLE_VERSION_JOURNAL,
                partition_id: 0,
                epoch: point.epoch,
                position: point.position,
                prev_epoch: after.epoch,
                hlc_us: 0,
                flags: 0,
                kind,
            };
            let bytes = encode_stle(&header, &record.encode().unwrap()).unwrap();
            let frame = ArchiveJournalFrame {
                after,
                point,
                bytes,
            };
            after = point;
            frame
        })
        .collect()
}

async fn queue_barrier(
    cursor: &mut ArchiveCursor,
    handle: &UploadHandle,
    receipts: &mpsc::Sender<PendingReceipt>,
) {
    let frames = journal_frames(LogPoint::default(), 1);
    cursor
        .queue_frames(BARRIER.epoch, frames, handle, receipts)
        .await
        .unwrap();
}

#[tokio::test]
async fn landed_receipts_are_delivered_while_later_upload_blocks_the_source() {
    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let (env, handle, uploader, config) = held_uploader();
    let mut landed = uploader.subscribe_landed();
    let mut worker = Box::pin(uploader.run());
    let (receipts, pending) = mpsc::channel(MAX_PENDING_RECEIPTS);
    let mut cursor = ArchiveCursor::default();
    queue_barrier(&mut cursor, &handle, &receipts).await;
    assert!(poll!(&mut worker).is_pending());
    env.clock.advance(FLUSH_TICK);
    assert!(poll!(&mut worker).is_pending());
    let worker = tokio::spawn(worker);
    let frames = journal_frames(cursor.queued, 128);
    let backlog = cursor.queue_frames(BARRIER.epoch, frames, &handle, &receipts);
    tokio::pin!(backlog);
    tokio::time::timeout(Duration::from_secs(2), async {
        env.store.first_created.notified().await;
        assert!(poll!(&mut backlog).is_pending());
        env.store.release_first.notify_one();
        landed.changed().await.unwrap();
        // Drive the producer until the uploader has installed the next batch's timer.
        // Its 32-frame channel must have drained at least once by then.
        while receipts.capacity() > MAX_PENDING_RECEIPTS - 40 {
            assert!(poll!(&mut backlog).is_pending());
            tokio::task::yield_now().await;
        }
        env.clock.advance(FLUSH_TICK);
        env.store.second_started.notified().await;
        assert!(poll!(&mut backlog).is_pending());
        let collect = collect_receipts(&ctx, pending, reporter, &config);
        tokio::pin!(collect);
        assert!(poll!(&mut collect).is_pending());
        assert!(ctx.archive_durability.has_slot(BARRIER.position));
    })
    .await
    .unwrap();
    worker.abort();
    let _ = worker.await;
}

#[tokio::test]
async fn graceful_shutdown_drains_receipts_confirmed_by_durable_readback() {
    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let (env, handle, uploader, config) = held_uploader();
    let mut shutdown = ctx.subscribe_shutdown();
    let mut worker = Box::pin(uploader.run_until(wait_for_shutdown(&mut shutdown)));
    let (receipts, pending) = mpsc::channel(MAX_PENDING_RECEIPTS);
    let mut cursor = ArchiveCursor::default();
    queue_barrier(&mut cursor, &handle, &receipts).await;
    assert!(poll!(&mut worker).is_pending());
    env.clock.advance(FLUSH_TICK);
    assert!(poll!(&mut worker).is_pending());
    tokio::time::timeout(Duration::from_secs(2), async {
        env.store.first_created.notified().await;
        ctx.trigger_shutdown();
        drop(handle);
        drop(receipts);
        let (result, ()) = tokio::join!(worker, collect_receipts(&ctx, pending, reporter, &config));
        result.unwrap();
        assert!(ctx.archive_durability.has_slot(BARRIER.position));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn last_source_exit_closes_admission_before_pending_receipts_drain() {
    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let (env, handle, uploader, config) = held_uploader();
    reporter.start(resume::ResumePlan::default(), handle.admission());
    let (receipts, pending) = mpsc::channel(MAX_PENDING_RECEIPTS);
    queue_barrier(&mut ArchiveCursor::default(), &handle, &receipts).await;

    let other_producer = handle.clone();
    drop(other_producer);
    assert!(ctx.archive_durability.accepts_new_writes());
    drop(handle);
    drop(receipts);
    assert!(!ctx.archive_durability.accepts_new_writes());
    assert!(!ctx.archive_durability.has_slot(BARRIER.position));

    // Producer exit still lets the uploader and collector deliver queued receipts.
    env.store.release_first.notify_one();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            uploader.run(),
            collect_receipts(&ctx, pending, reporter, &config)
        )
    })
    .await
    .unwrap();
    result.unwrap();
    assert!(ctx.archive_durability.has_slot(BARRIER.position));
}

#[tokio::test]
async fn uploader_collision_closes_admission_before_the_receipt_collector_exits() {
    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let (env, handle, uploader, config) = held_uploader();
    reporter.start(resume::ResumePlan::default(), handle.admission());
    let (receipts, pending) = mpsc::channel(MAX_PENDING_RECEIPTS);
    let mut cursor = ArchiveCursor::default();
    queue_barrier(&mut cursor, &handle, &receipts).await;
    let slot = segment_path(1, RetentionClass::Standard, "node-a", 1, 1).unwrap();
    env.store
        .store
        .put(&slot, Bytes::from_static(b"collision"), PutMode::Create)
        .await
        .unwrap();

    let mut worker = Box::pin(uploader.run());
    assert!(poll!(&mut worker).is_pending());
    assert!(ctx.archive_durability.accepts_new_writes());
    env.clock.advance(FLUSH_TICK);
    let error = tokio::time::timeout(Duration::from_secs(2), worker)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error,
        strata_node::archive::UploadError::SlotOccupied(_)
    ));

    // Withhold the collector while the owner tries to append a fresh write.
    let collector = collect_receipts(&ctx, pending, reporter, &config);
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let owner = node.context().owner_store().await.unwrap();
    let mut owner = owner.lock().await;
    let before = owner.applied_position();
    let result = owner
        .put_with_admission(
            node.env().as_ref(),
            PutRequest {
                key: encode_tuple(&[KeyElement::String("fresh".into())]).unwrap(),
                json: Bytes::from_static(b"{}"),
                if_version: None,
                if_not_exists: false,
                idempotency_key: Some("fresh".into()),
            },
            || ctx.archive_durability.accepts_new_writes(),
        )
        .await;
    assert!(matches!(
        result,
        Err(strata_node::doc::DocError::WriteAdmissionClosed)
    ));
    assert_eq!(owner.applied_position(), before);
    assert_eq!(
        owner.owner().local_replica().last_point().await.position,
        before
    );
    drop(owner);
    collector.await;
    node.shutdown().await.unwrap();
}
