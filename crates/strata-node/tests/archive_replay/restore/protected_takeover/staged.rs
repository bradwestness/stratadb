use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::archive::{
    ArchivePartition, ArchiveReader, ArchiveStep, SegmentUploader, UploadError, UploaderConfig,
};
use strata_node::doc::{JournalReceiptCollector, JournalUploadError, JournalUploadQueue};
use strata_node::repl::{STLE_FLAG_STAGED_A5, takeover_and_activate_protected_staged};
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, Stored, VersionToken};
use tokio::sync::{Mutex, Notify, Semaphore, oneshot};

use super::*;

#[path = "staged/admission.rs"]
mod admission;
#[path = "staged/configured.rs"]
mod configured;
#[path = "staged/log_binding.rs"]
mod log_binding;
#[path = "staged/publication.rs"]
mod publication;
#[path = "staged/shared.rs"]
mod shared;

const BARRIER: LogPosition = LogPosition(3);
const TICK: Duration = Duration::from_millis(25);
const LIMIT: Duration = Duration::from_secs(5);

type UploadQueue<S> = (
    Arc<Mutex<JournalUploadQueue>>,
    JournalReceiptCollector,
    SegmentUploader<RecoveryEnv<S>>,
);

fn config(boot: u64) -> UploaderConfig {
    UploaderConfig {
        generation: GENERATION,
        retention_class: CLASS,
        node_id: SECOND.into(),
        node_epoch: boot,
        flush_tick: TICK,
        max_in_flight: 1,
    }
}

fn queue<S: ObjectStore + 'static>(env: &Arc<RecoveryEnv<S>>, boot: u64) -> UploadQueue<S> {
    queue_from(env, boot, LogPoint::default())
}

fn queue_from<S: ObjectStore + 'static>(
    env: &Arc<RecoveryEnv<S>>,
    boot: u64,
    start: LogPoint,
) -> UploadQueue<S> {
    let partition = ArchivePartition::parse(PARTITION).unwrap();
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::clone(env), config(boot), partition.clone())
            .unwrap();
    let (queue, receipts) =
        JournalUploadQueue::new(handle, partition, start, NonZeroUsize::new(8).unwrap()).unwrap();
    (Arc::new(Mutex::new(queue)), receipts, uploader)
}

async fn staged_takeover<E: Env>(
    env: &E,
    request: ProtectedArchiveTakeover<'_, E::PrimaryStore>,
    queue: Arc<Mutex<JournalUploadQueue>>,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    takeover_and_activate_protected_staged(
        env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        request,
        |_, _| FenceRetention::Protected(env.primary_store()),
        queue,
    )
    .await
}

#[tokio::test]
async fn protected_activation_retries_the_same_barrier_after_its_receipt_times_out() {
    let env = Arc::new(booted_env());
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    write_initial_archive_slot(&env.store, &head, &frames).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);

    let first = request(&env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&first.local_replica);
    let mut attempt = Box::pin(staged_takeover(&*env, first, Arc::clone(&queue)));
    wait_for_staged_attempt(&queue, &mut attempt).await;
    let (pending, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(pending.epoch, Epoch(2));
    assert_eq!(pending.owner_node_epoch, SECOND_STAMP);
    assert!(pending.sealed_recovery_required && !pending.activated);
    let legacy = degraded_segment_path(PARTITION, pending.epoch, LogPosition(1), BARRIER).unwrap();
    assert!(matches!(
        env.store.get(&legacy, None).await,
        Err(StoreError::NotFound(_))
    ));

    assert_receipt_timeout(&env, attempt).await;
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (pending, token)
    );

    let (stop, worker, collector) = land_barrier(&env, receipts, uploader).await;
    let sealed = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let retry = retry_request(&sealed, &replica);
    let outcome = tokio::time::timeout(LIMIT, staged_takeover(&*env, retry, Arc::clone(&queue)))
        .await
        .unwrap()
        .unwrap();
    let FailoverOutcome::AlreadyOwner {
        owner,
        commit_index,
    } = outcome
    else {
        panic!("the original sealed successor must activate")
    };
    assert_eq!(commit_index, BARRIER);
    assert_eq!(owner.head().owner_history[&2].last_position, Some(BARRIER));
    assert_eq!(env.log.read(LogPosition(1), 4).await.unwrap().len(), 3);
    assert!(env.store.get(&legacy, None).await.is_ok());
    verify_archived_journal(&env).await;
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    tokio::time::timeout(LIMIT, worker).await.unwrap().unwrap();
    tokio::time::timeout(LIMIT, collector)
        .await
        .unwrap()
        .unwrap();
}

async fn wait_for_staged_attempt(
    queue: &Mutex<JournalUploadQueue>,
    attempt: impl Future<Output = Result<FailoverOutcome, ProtectedTakeoverError>>,
) {
    wait_for_staged_position(queue, BARRIER, attempt).await;
}

async fn wait_for_staged_position(
    queue: &Mutex<JournalUploadQueue>,
    position: LogPosition,
    attempt: impl Future<Output = Result<FailoverOutcome, ProtectedTakeoverError>>,
) {
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            result = attempt => match result {
                Ok(_) => panic!("takeover completed without a shared archive receipt"),
                Err(err) => panic!("takeover failed before a shared archive receipt: {err:?}"),
            },
            () = wait_for_queued_position(queue, position) => {}
        }
    })
    .await
    .unwrap();
}

async fn assert_receipt_timeout<S: ObjectStore + 'static>(
    env: &RecoveryEnv<S>,
    attempt: impl Future<Output = Result<FailoverOutcome, ProtectedTakeoverError>>,
) {
    env.clock().advance(Duration::from_secs(2));
    assert!(matches!(
        tokio::time::timeout(LIMIT, attempt).await.unwrap(),
        Err(ProtectedTakeoverError::Restore(
            FencedRestoreError::Replica(ReplError::StagedArchiveTimeout { position: BARRIER })
        ))
    ));
}

fn retry_request<'a, S>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    replica: &Arc<ReplicaState>,
) -> ProtectedArchiveTakeover<'a, S> {
    ProtectedArchiveTakeover {
        snapshot,
        local_replica: Arc::clone(replica),
        historical_classes: BTreeMap::new(),
        base_stagger: Duration::ZERO,
    }
}

async fn wait_for_queued_position(queue: &Mutex<JournalUploadQueue>, position: LogPosition) {
    while queue.lock().await.queued().position < position {
        tokio::task::yield_now().await;
    }
}

async fn land_barrier<S: ObjectStore + 'static>(
    env: &RecoveryEnv<S>,
    receipts: JournalReceiptCollector,
    uploader: SegmentUploader<RecoveryEnv<S>>,
) -> (
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
) {
    land_through_sequence(env, receipts, uploader, 1).await
}

async fn land_through_sequence<S: ObjectStore + 'static>(
    env: &RecoveryEnv<S>,
    mut receipts: JournalReceiptCollector,
    uploader: SegmentUploader<RecoveryEnv<S>>,
    sequence: u64,
) -> (
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
) {
    let (stop, stopped) = oneshot::channel();
    let progress = uploader.subscribe_landed();
    let worker = tokio::spawn(async move {
        uploader
            .run_until(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    let collector = tokio::spawn(async move { while receipts.next().await.unwrap().is_some() {} });
    tokio::time::timeout(LIMIT, async {
        while progress.borrow().sequence < sequence {
            env.clock().advance(TICK);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    (stop, worker, collector)
}

async fn verify_archived_journal(env: &RecoveryEnv) {
    let mut reader = ArchiveReader::open(&env.store, PARTITION, CLASS, SECOND, SECOND_STAMP)
        .await
        .unwrap();
    let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
        panic!("expected the staged successor segment")
    };
    let entries: Vec<_> = segment
        .runs()
        .iter()
        .flat_map(|run| {
            assert_eq!(run.index().upload_epoch, Epoch(2));
            run.frames().map(|frame| {
                let (header, entry) = stle_to_log_entry(&frame).unwrap();
                assert_eq!(header.flags, STLE_FLAG_STAGED_A5);
                entry
            })
        })
        .collect();
    assert_eq!(entries, env.log.read(LogPosition(1), 3).await.unwrap());
}

#[tokio::test]
async fn same_boot_retry_consumes_the_resumed_scan_after_its_first_deadline() {
    let slot = segment_path(GENERATION, CLASS, SECOND, SECOND_STAMP, 1).unwrap();
    let env = paused_env(slot);
    let replica = leave_landed_barrier(&env).await;
    let partition = ArchivePartition::parse(PARTITION).unwrap();
    let (handle, _uploader) = SegmentUploader::resume(
        Arc::clone(&env),
        config(SECOND_STAMP),
        Some(partition.clone()),
    )
    .await
    .unwrap();
    let (queue, _receipts) = JournalUploadQueue::new(
        handle,
        partition,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let queue = Arc::new(Mutex::new(queue));
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    env.store.hold_reads.store(true, Ordering::Release);
    let first = retry_request(&snapshot, &replica);
    let mut attempt = Box::pin(staged_takeover(&*env, first, Arc::clone(&queue)));
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            _ = &mut attempt => panic!("activation finished without verifying the resumed slot"),
            () = env.store.reading.notified() => {}
        }
    })
    .await
    .unwrap();
    assert_receipt_timeout(&env, attempt).await;
    assert!(!load_head(&env.store, PARTITION).await.unwrap().0.activated);

    // Permit only the read already in flight. A restarted scan would block.
    env.store.release.add_permits(1);
    let retry = retry_request(&snapshot, &replica);
    assert!(matches!(
        tokio::time::timeout(LIMIT, staged_takeover(&*env, retry, queue))
            .await
            .unwrap()
            .unwrap(),
        FailoverOutcome::AlreadyOwner {
            commit_index: BARRIER,
            ..
        }
    ));
}

async fn leave_landed_barrier(env: &Arc<RecoveryEnv<PausedReadStore>>) -> Arc<ReplicaState> {
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    create_head(&env.store, &head).await.unwrap();
    write_initial_archive_slot(
        &env.store,
        &head,
        &[barrier_frame(1, 1, 0), write_frame(2, 1, 1)],
    )
    .await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let first = request(env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&first.local_replica);
    let (queue, receipts, uploader) = queue(env, SECOND_STAMP);
    let mut attempt = Box::pin(staged_takeover(&**env, first, Arc::clone(&queue)));
    wait_for_staged_attempt(&queue, &mut attempt).await;
    assert_receipt_timeout(env, attempt).await;
    let (stop, worker, collector) = land_barrier(env, receipts, uploader).await;
    drop(queue);
    stop.send(()).unwrap();
    tokio::time::timeout(LIMIT, worker).await.unwrap().unwrap();
    tokio::time::timeout(LIMIT, collector)
        .await
        .unwrap()
        .unwrap();
    replica
}

fn paused_env(path: ObjectPath) -> Arc<RecoveryEnv<PausedReadStore>> {
    let mut env = RecoveryEnv::with_store(PausedReadStore {
        inner: MemoryObjectStore::default(),
        path,
        hold_reads: AtomicBool::new(false),
        lose_write_reply: AtomicBool::new(false),
        fail_readback: AtomicBool::new(false),
        staged_activation_read: std::sync::Mutex::new(None),
        reading: Notify::new(),
        release: Semaphore::new(0),
    });
    env.boot = NonZeroU64::new(SECOND_STAMP);
    Arc::new(env)
}

struct PausedReadStore {
    path: ObjectPath,
    inner: MemoryObjectStore,
    hold_reads: AtomicBool,
    lose_write_reply: AtomicBool,
    fail_readback: AtomicBool,
    staged_activation_read: std::sync::Mutex<Option<ActivationReadFault>>,
    reading: Notify,
    release: Semaphore,
}

enum ActivationReadFault {
    Pause,
    Unavailable,
}

impl PausedReadStore {
    fn take_activation_read_fault(
        &self,
        path: &ObjectPath,
        obj: &Object,
    ) -> Option<ActivationReadFault> {
        let mut fault = self.staged_activation_read.lock().unwrap();
        if path == &self.path && fault.is_some() {
            let head = PartitionHead::from_json_bytes(&obj.bytes).unwrap();
            if head.activated && head.a5_archive_mode() == strata_node::coord::A5ArchiveMode::Staged
            {
                return fault.take();
            }
        }
        None
    }
}

impl ObjectStore for PausedReadStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path == &self.path && self.fail_readback.swap(false, Ordering::AcqRel) {
            return Err(StoreError::Unavailable("injected readback outage".into()));
        }
        if path == &self.path && self.hold_reads.load(Ordering::Acquire) {
            self.reading.notify_one();
            self.release.acquire().await.unwrap().forget();
        }
        let obj = self.inner.get(path, range).await?;
        match self.take_activation_read_fault(path, &obj) {
            Some(ActivationReadFault::Pause) => {
                self.reading.notify_one();
                self.release.acquire().await.unwrap().forget();
            }
            Some(ActivationReadFault::Unavailable) => {
                return Err(StoreError::Unavailable(
                    "first read after staged activation".into(),
                ));
            }
            None => {}
        }
        Ok(obj)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let stored = self.inner.put(path, body, mode).await?;
        if path == &self.path && self.lose_write_reply.swap(false, Ordering::AcqRel) {
            self.fail_readback.store(true, Ordering::Release);
            return Err(StoreError::Indeterminate(
                "injected lost write response".into(),
            ));
        }
        Ok(stored)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
