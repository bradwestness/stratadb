use bytes::Bytes;
use std::sync::atomic::AtomicBool;
use strata_substrate::{ByteRange, Object, ObjectMeta, PutMode, Redundancy, StoreError, Stored};

use crate::archive::{CatalogDraft, publish_catalog};
use crate::coord::head::head_path;

use super::*;

#[tokio::test]
async fn reset_after_the_legacy_upload_prevents_activation() {
    let mut env = prepared_takeover().await;
    let upload =
        degraded_segment_path(PARTITION, Epoch(2), LogPosition(4), LogPosition(6)).unwrap();
    env.store.reset_after_put = Some(ResetAfterWrite::Upload(upload.clone()));

    let result = take_over(&env, 3).await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
    ));
    let fixture = env.fixture();
    assert!(fixture.store.head(&upload).await.is_ok());
    let (head, _) = load_head(&fixture.store, PARTITION).await.unwrap();
    assert_eq!(head.epoch, Epoch(2));
    assert!(!head.activated);
}

#[tokio::test]
async fn reset_during_head_publication_prevents_local_owner_admission() {
    assert_reset_rejects_activation(false).await;
}

#[tokio::test]
async fn reset_during_ambiguous_head_publication_prevents_local_owner_admission() {
    assert_reset_rejects_activation(true).await;
}

async fn assert_reset_rejects_activation(lose_receipt: bool) {
    let mut env = prepared_takeover().await;
    env.store.reset_after_put = Some(ResetAfterWrite::Activation(Epoch(2)));
    env.store.lose_reset_receipt = lose_receipt;

    let result = take_over(&env, 3).await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
    ));
    let (head, _) = load_head(&env.fixture().store, PARTITION).await.unwrap();
    assert_eq!(head.epoch, Epoch(2));
    assert!(head.activated);
    assert_eq!(
        env.fixture().log.read(LogPosition(1), 8).await.unwrap(),
        [] as [strata_substrate::LogEntry; 0]
    );
}

#[tokio::test]
async fn reset_before_fencing_does_not_advance_the_promise_or_publish_the_claim() {
    let env = prepared_takeover().await;
    let fixture = env.fixture();
    fixture.log.reset_before_save.store(true, Ordering::Relaxed);
    assert_reset_rejects_claim(&env, Epoch(1)).await;
    assert!(!fixture.log.reset_before_save.load(Ordering::Relaxed));
}

#[tokio::test]
async fn reset_during_final_checkpoint_head_read_rejects_claim_readiness() {
    let mut env = prepared_takeover().await;
    env.store.reset = Some(ResetOnRead::new(head_path(PARTITION).unwrap(), 3));
    let fixture = env.fixture();
    let cursor = seal(fixture, env.primary_store(), 3).await;
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let anchor = point(fixture.entries.last().unwrap());
    let plan = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();
    let prefix = Arc::new(
        verify_claim_coverage(
            &snapshot,
            plan.sources(),
            &fixture.local,
            &fixture.log,
            anchor,
            &snapshot.head().owner_history[&1],
        )
        .await
        .unwrap()
        .0,
    );
    let pin = prefix
        .capture_reclaimed_checkpoint(&fixture.log, &fixture.local, &snapshot, fixture.cut.point)
        .await
        .unwrap();
    let readiness = ClaimReadiness::new(prefix, Some(pin));
    let result = readiness
        .fence(&fixture.log, &fixture.local, &snapshot, Epoch(2))
        .await;
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
        ),
        "{result:?}"
    );
    assert_eq!(
        env.store.reset.unwrap().remaining.load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn reset_during_stream_fence_resolution_prevents_claim_publication() {
    let mut env = prepared_takeover().await;
    let fixture = env.fixture();
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let mut cursor = ArchiveFenceCursor::new(
        PARTITION,
        fixture.head.generation,
        fixture.head.retention_class,
        ArchiveIncarnation {
            node_id: fixture.head.owner.clone(),
            node_epoch: fixture.head.owner_node_epoch,
        },
        Epoch(2),
        120_000,
        &FenceRetention::Protected(&fixture.store),
    )
    .unwrap();
    for _ in 1..3 {
        assert!(matches!(
            cursor.next().await.unwrap(),
            FenceStep::Occupied { .. }
        ));
    }
    assert!(matches!(
        cursor
            .next_if_expired(
                &snapshot,
                fixture.head.epoch,
                &mut LivenessTracker::default(),
                &mut StormGuard::default(),
                &env.clock,
            )
            .await
            .unwrap(),
        FenceStep::Sealed { .. }
    ));
    assert_eq!(
        TakeoverSnapshot::load(&fixture.store, PARTITION)
            .await
            .unwrap()
            .token(),
        snapshot.token()
    );
    env.store.reset = Some(ResetOnRead::new(slot_path(fixture, 3), 1));
    assert_reset_rejects_claim(&env, Epoch(2)).await;
    assert_eq!(
        env.store.reset.unwrap().remaining.load(Ordering::Relaxed),
        0
    );
}

async fn prepared_takeover() -> ActivationEnv {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    put_upload(&fixture, &fixture.entries[..3]).await;
    activation_env(fixture)
}

async fn assert_reset_rejects_claim(env: &ActivationEnv, expected_promise: Epoch) {
    let fixture = env.fixture();
    let original = load_head(&fixture.store, PARTITION).await.unwrap();
    let result = take_over(env, 3).await;
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
        ),
        "{:?}",
        result.err()
    );
    assert_eq!(
        fixture
            .log
            .load_meta()
            .await
            .unwrap()
            .unwrap()
            .promised_epoch,
        expected_promise
    );
    assert_eq!(
        load_head(&fixture.store, PARTITION).await.unwrap(),
        original
    );
}

struct ResetOnRead {
    path: ObjectPath,
    remaining: AtomicU64,
}

impl ResetOnRead {
    fn new(path: ObjectPath, reads: u64) -> Self {
        Self {
            path,
            remaining: AtomicU64::new(reads),
        }
    }

    async fn triggers(&self, fixture: &Fixture, path: &ObjectPath) -> bool {
        path == &self.path
            && fixture
                .log
                .load_meta()
                .await
                .unwrap()
                .unwrap()
                .promised_epoch
                > fixture.head.epoch
            && self
                .remaining
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                    count.checked_sub(1)
                })
                .is_ok_and(|previous| previous == 1)
    }
}

pub(super) struct ActivationStore {
    pub(super) fixture: Fixture,
    pub(super) late_catalog: Mutex<Option<CatalogDraft>>,
    pub(super) late_segment: Mutex<Option<(u64, LogEntry)>>,
    pub(super) segment_at_fence_create: Mutex<Option<(u64, LogEntry)>>,
    reset: Option<ResetOnRead>,
    reset_after_put: Option<ResetAfterWrite>,
    lose_reset_receipt: bool,
    fail_head_read: AtomicBool,
}

enum ResetAfterWrite {
    Upload(ObjectPath),
    Activation(Epoch),
}

impl ResetAfterWrite {
    fn triggers(&self, path: &ObjectPath, body: &[u8]) -> bool {
        match self {
            Self::Upload(upload) => path == upload,
            Self::Activation(epoch) => {
                path == &head_path(PARTITION).unwrap()
                    && PartitionHead::from_json_bytes(body)
                        .is_ok_and(|head| head.activated && head.epoch == *epoch)
            }
        }
    }
}

impl ActivationStore {
    pub(super) fn new(fixture: Fixture) -> Self {
        Self {
            fixture,
            late_catalog: Mutex::new(None),
            late_segment: Mutex::new(None),
            segment_at_fence_create: Mutex::new(None),
            reset: None,
            reset_after_put: None,
            lose_reset_receipt: false,
            fail_head_read: AtomicBool::new(false),
        }
    }

    async fn publish_late_segment(
        &self,
        path: &ObjectPath,
        pending: &Mutex<Option<(u64, LogEntry)>>,
    ) {
        let segment = {
            let mut pending = pending.lock().unwrap();
            pending
                .as_ref()
                .is_some_and(|(sequence, _)| path == &slot_path(&self.fixture, *sequence))
                .then(|| pending.take().unwrap())
        };
        if let Some((sequence, entry)) = segment {
            self.fixture
                .persist_slot(
                    &self.fixture.head,
                    self.fixture.head.retention_class,
                    sequence,
                    &[entry],
                )
                .await;
        }
    }
}

impl ObjectStore for ActivationStore {
    fn redundancy(&self) -> Redundancy {
        self.fixture.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path == &head_path(PARTITION).unwrap()
            && self.fail_head_read.swap(false, Ordering::Relaxed)
        {
            return Err(StoreError::Unavailable(
                "activation readback unavailable".into(),
            ));
        }
        let result = self.fixture.store.get(path, range).await;
        if matches!(result, Err(StoreError::NotFound(_))) {
            self.publish_late_segment(path, &self.late_segment).await;
        }
        let object = result?;
        if let Some(reset) = &self.reset
            && reset.triggers(&self.fixture, path).await
        {
            self.fixture
                .log
                .reset(self.fixture.cut.point)
                .await
                .unwrap();
        }
        Ok(object)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.fixture.store.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if matches!(mode, PutMode::Create) {
            self.publish_late_segment(path, &self.segment_at_fence_create)
                .await;
        }
        let reset = self
            .reset_after_put
            .as_ref()
            .is_some_and(|reset| reset.triggers(path, &body));
        let written = self.fixture.store.put(path, body, mode).await?;
        if path == &head_path(PARTITION).unwrap() {
            let draft = self.late_catalog.lock().unwrap().take();
            if let Some(draft) = draft {
                publish_catalog(&self.fixture.store, self.fixture.head.generation, &draft)
                    .await
                    .unwrap()
                    .unwrap();
            }
        }
        if reset {
            self.fixture
                .log
                .reset(self.fixture.cut.point)
                .await
                .unwrap();
        }
        if reset && self.lose_reset_receipt {
            self.fail_head_read.store(true, Ordering::Relaxed);
            return Err(StoreError::Indeterminate("activation receipt lost".into()));
        }
        Ok(written)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.fixture.store.list(prefix, after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.fixture.store.delete(path).await
    }
}
