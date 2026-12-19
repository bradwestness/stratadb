use rand::rngs::SmallRng;
use strata_substrate::memory::ManualClock;

use super::*;

struct SharedStoreEnv {
    base: Arc<RecoveryEnv<PausedReadStore>>,
    alternate_log: Option<MemoryLogDevice>,
}

impl Env for SharedStoreEnv {
    type PrimaryStore = PausedReadStore;
    type Log = MemoryLogDevice;
    type PeerTransport = <RecoveryEnv<PausedReadStore> as Env>::PeerTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.base.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.alternate_log.as_ref().or(Some(&self.base.log))
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.base.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.base.clock()
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.base.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.base.with_rng(f)
    }
}

#[tokio::test]
async fn resumed_uploader_cannot_import_a_promise_from_another_log_on_the_same_store() {
    let slot = segment_path(GENERATION, CLASS, SECOND, SECOND_STAMP, 1).unwrap();
    let base = paused_env(slot);
    let replica = leave_landed_barrier(&base).await;
    let env = Arc::new(SharedStoreEnv {
        base: Arc::clone(&base),
        alternate_log: None,
    });
    let alternate_log = MemoryLogDevice::default();
    alternate_log
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(9),
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    let foreign = Arc::new(SharedStoreEnv {
        base: Arc::clone(&base),
        alternate_log: Some(alternate_log),
    });
    let snapshot = TakeoverSnapshot::load(&base.store, PARTITION)
        .await
        .unwrap();
    let (queue, _receipts, _uploader) = resume(foreign).await;
    let candidate = retry_request(&snapshot, &replica);

    assert!(matches!(
        tokio::time::timeout(LIMIT, staged_takeover(&*env, candidate, queue))
            .await
            .unwrap(),
        Err(ProtectedTakeoverError::StagedArchive(
            JournalUploadError::LogDeviceMismatch
        ))
    ));
    assert_eq!(replica.promised_epoch().await, Epoch(2));
    assert!(!load_head(&base.store, PARTITION).await.unwrap().0.activated);

    let (queue, _receipts, _uploader) = resume(Arc::clone(&env)).await;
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

async fn resume(
    env: Arc<SharedStoreEnv>,
) -> (
    Arc<Mutex<JournalUploadQueue>>,
    JournalReceiptCollector,
    SegmentUploader<SharedStoreEnv>,
) {
    let partition = ArchivePartition::parse(PARTITION).unwrap();
    let (handle, uploader) =
        SegmentUploader::resume(env, config(SECOND_STAMP), Some(partition.clone()))
            .await
            .unwrap();
    let (queue, receipts) = JournalUploadQueue::new(
        handle,
        partition,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    (Arc::new(Mutex::new(queue)), receipts, uploader)
}
