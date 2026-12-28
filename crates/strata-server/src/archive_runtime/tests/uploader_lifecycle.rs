use std::future::pending;

use futures::poll;
use strata_node::coord::{PartitionHead, RetentionClass};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind, DocumentVersion};
use strata_node::repl::{LogRecord, ReplicaState};
use strata_substrate::{
    ByteRange, Epoch, LogDevice, LogEntry, Object, ObjectMeta, ObjectPath, PutMode, Redundancy,
    StoreError, Stored,
};
use tokio::sync::Notify;

use super::*;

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
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::clone(&env), config.clone(), ArchivePartition::P0)
            .unwrap();
    (env, handle, uploader, config)
}

async fn local_journal(through: u64) -> (MemoryLogDevice, ReplicaState) {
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
    let entries = (1..=through)
        .map(|position| {
            let record = if position == BARRIER.position.0 {
                LogRecord::Barrier {
                    epoch: BARRIER.epoch,
                }
            } else {
                LogRecord::Data {
                    payload: data.clone(),
                }
            };
            LogEntry {
                position: LogPosition(position),
                epoch: BARRIER.epoch,
                payload: record.encode().unwrap(),
            }
        })
        .collect::<Vec<_>>();
    let log = MemoryLogDevice::default();
    log.append(None, &entries).await.unwrap();
    let replica = ReplicaState::open("p0", &log).await.unwrap();
    replica.fence_epoch(&log, BARRIER.epoch).await.unwrap();
    replica.advance_commit_index(LogPosition(through)).await;
    (log, replica)
}

#[tokio::test]
async fn shutdown_during_a_proof_poll_leaves_coverage_untouched() {
    let (log, replica) = local_journal(1).await;
    let mut env = ServerEnv::new(
        ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
        Some(crate::ConfiguredLogDevice::Memory(log)),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    );
    let head = PartitionHead::initial("p0", "node-a", ["node-a".to_owned()].into(), 1).unwrap();
    env.set_local_identity(head.owner.clone(), NonZeroU64::MIN);
    let ctx = ServerContext::new(
        head.owner.clone(),
        "zone-a".into(),
        String::new(),
        head.partition_id.clone(),
        "default".into(),
        "default".into(),
        Arc::new(env),
        Some(Arc::new(replica)),
    );
    let resumed = resume::find(&ctx, &head, BARRIER.position, None)
        .await
        .unwrap()
        .unwrap();
    let result = ArchiveWorker::open_committed(&ctx, &head, resumed, || async {
        // Run after the biased select has already polled its shutdown branch.
        ctx.trigger_shutdown();
        Ok(())
    })
    .await;
    assert!(matches!(result, Err(err) if err.is::<ProofCancelled>()));
    assert!(ctx.archive_durability.accepts_new_writes());
}

fn prefix(config: &UploaderConfig, through: u64) -> ArchivePrefix {
    ArchivePrefix {
        partition_id: Arc::from("p0"),
        generation: config.generation,
        retention_class: config.retention_class,
        node_id: Arc::from(config.node_id.as_str()),
        node_epoch: config.node_epoch,
        epoch: BARRIER.epoch,
        barrier: BARRIER.position,
        applied: LogPosition(through),
        owner_history: Arc::default(),
    }
}

async fn queue_barrier(queue: &mut JournalUploadQueue, config: &UploaderConfig) {
    let (log, replica) = local_journal(1).await;
    assert!(
        queue
            .queue_batch(
                &log,
                &replica,
                &ArchiveJournal::committed(&prefix(config, 1))
            )
            .await
            .unwrap()
    );
}

async fn queue_all(
    queue: &mut JournalUploadQueue,
    config: &UploaderConfig,
    log: &MemoryLogDevice,
    replica: &ReplicaState,
    through: u64,
) {
    let prefix = prefix(config, through);
    let source = ArchiveJournal::committed(&prefix);
    while queue.queue_batch(log, replica, &source).await.unwrap() {}
}

#[tokio::test]
async fn landed_receipts_are_delivered_while_later_upload_blocks_the_source() {
    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let (env, handle, uploader, config) = held_uploader();
    let mut landed = uploader.subscribe_landed();
    let mut worker = Box::pin(uploader.run());
    let (mut queue, pending) = journal_queue(handle);
    queue_barrier(&mut queue, &config).await;
    assert!(poll!(&mut worker).is_pending());
    env.clock.advance(FLUSH_TICK);
    assert!(poll!(&mut worker).is_pending());
    let (log, replica) = local_journal(128).await;
    let backlog = queue_all(&mut queue, &config, &log, &replica, 128);
    tokio::pin!(backlog);
    tokio::time::timeout(Duration::from_secs(2), async {
        env.store.first_created.notified().await;
        assert!(poll!(&mut backlog).is_pending());
        env.store.release_first.notify_one();
        tokio::select! {
            biased;
            changed = landed.changed() => changed.unwrap(),
            result = &mut worker => panic!("uploader exited before publishing: {result:?}"),
        }
        let started = env.store.second_started.notified();
        tokio::pin!(started);
        while poll!(&mut started).is_pending() {
            assert!(poll!(&mut backlog).is_pending());
            assert!(poll!(&mut worker).is_pending());
            env.clock.advance(FLUSH_TICK);
            tokio::task::yield_now().await;
        }
        assert!(poll!(&mut backlog).is_pending());
        let collect = collect_receipts(&ctx, pending, reporter, &config, ctx.subscribe_shutdown());
        tokio::pin!(collect);
        assert!(poll!(&mut collect).is_pending());
        assert!(ctx.archive_durability.has_slot(BARRIER.position));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn graceful_shutdown_drains_receipts_confirmed_by_durable_readback() {
    let ctx = test_context();
    let reporter = ctx.archive_durability.reporter();
    let (env, handle, uploader, config) = held_uploader();
    let mut shutdown = ctx.subscribe_shutdown();
    let mut worker = Box::pin(uploader.run_until(wait_for_shutdown(&mut shutdown)));
    let (mut queue, pending) = journal_queue(handle);
    queue_barrier(&mut queue, &config).await;
    assert!(poll!(&mut worker).is_pending());
    env.clock.advance(FLUSH_TICK);
    assert!(poll!(&mut worker).is_pending());
    tokio::time::timeout(Duration::from_secs(2), async {
        env.store.first_created.notified().await;
        ctx.trigger_shutdown();
        drop(queue);
        let (result, ()) = tokio::join!(
            worker,
            collect_receipts(&ctx, pending, reporter, &config, ctx.subscribe_shutdown())
        );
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
    let (mut queue, pending) = journal_queue(handle);
    queue_barrier(&mut queue, &config).await;
    reporter.start(resume::ResumePlan::default(), queue.admission());

    assert!(ctx.archive_durability.accepts_new_writes());
    drop(queue);
    assert!(!ctx.archive_durability.accepts_new_writes());
    assert!(!ctx.archive_durability.has_slot(BARRIER.position));

    // Producer exit still lets the uploader and collector deliver queued receipts.
    env.store.release_first.notify_one();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            uploader.run(),
            collect_receipts(&ctx, pending, reporter, &config, ctx.subscribe_shutdown())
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
    let (mut queue, pending) = journal_queue(handle);
    queue_barrier(&mut queue, &config).await;
    let slot = ObjectPath::parse("gen-1/segments/p0/standard/node-a/1/000000000001.stsg").unwrap();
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
    let collector = collect_receipts(&ctx, pending, reporter, &config, ctx.subscribe_shutdown());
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
                expiry: None,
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
