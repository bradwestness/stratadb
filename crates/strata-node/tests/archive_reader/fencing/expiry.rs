use std::time::Duration;

use strata_node::archive::{FencedReplayError, TakeoverSnapshot};
use strata_node::coord::{
    CoordError, LivenessRecord, LivenessTracker, NodeCapabilities, StormGuard, StormGuardConfig,
    liveness_path, load_head,
};
use strata_substrate::Clock;
use strata_substrate::memory::ManualClock;

use super::*;

#[path = "expiry_writes.rs"]
mod writes;

async fn protected_head(
    store: &impl ObjectStore,
) -> (PartitionHead, strata_substrate::VersionToken) {
    let mut head = head();
    head.retention_class = CLASS;
    let token = create_head(store, &head).await.unwrap();
    (head, token)
}

async fn heartbeat(store: &MemoryObjectStore, incarnation: u64, heartbeat_seq: u64) {
    let path = liveness_path(NODE).unwrap();
    let record = LivenessRecord {
        node_id: NODE.to_owned(),
        zone: "zone-a".to_owned(),
        advertise_addr: "http://127.0.0.1:9000".to_owned(),
        incarnation,
        heartbeat_seq,
        write_nonce: heartbeat_seq,
        wall_us: 0,
        renewed_at_ms: heartbeat_seq,
        capabilities: NodeCapabilities::default(),
        degraded_owned: vec![PARTITION.to_owned()],
        degraded_owned_truncated: false,
        oblog_owned: Vec::new(),
        oblog_owned_truncated: false,
        warm_following: Vec::new(),
    };
    let mode = match store.head(&path).await {
        Ok(meta) => PutMode::Update(meta.token),
        Err(StoreError::NotFound(_)) => PutMode::Create,
        Err(err) => panic!("could not inspect liveness: {err}"),
    };
    store
        .put(&path, record.to_json_bytes().unwrap(), mode)
        .await
        .unwrap();
}

#[derive(Clone, Copy)]
enum Interruption {
    RenewOnHeadRead,
    PromoteBeforeIntent,
    PromoteBeforeRetirement,
    PromoteBeforeFence,
    RetirementUnavailable,
    RetirementNotApplied,
    RetirementApplied,
    FenceNotApplied,
    FenceApplied,
    CancelBeforeFence,
    CancelAfterFence,
}

struct InterruptedStore {
    store: MemoryObjectStore,
    interruption: Interruption,
    armed: AtomicBool,
}

impl InterruptedStore {
    fn new(interruption: Interruption) -> Self {
        Self {
            store: MemoryObjectStore::default(),
            interruption,
            armed: AtomicBool::new(false),
        }
    }
}

impl ObjectStore for InterruptedStore {
    fn redundancy(&self) -> Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if matches!(self.interruption, Interruption::RenewOnHeadRead)
            && *path == head_path(PARTITION).unwrap()
            && self.armed.swap(false, Ordering::SeqCst)
        {
            heartbeat(&self.store, NODE_EPOCH, 2).await;
        }
        self.store.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.store.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.interrupt_write(path).await?;
        if let Some(applied) = self.ambiguous_write(path)
            && self.armed.swap(false, Ordering::SeqCst)
        {
            if applied {
                self.store.put(path, bytes, mode).await?;
            }
            return Err(StoreError::Indeterminate("write response lost".into()));
        }
        if matches!(self.interruption, Interruption::CancelBeforeFence)
            && *path == slot(1)
            && self.armed.swap(false, Ordering::SeqCst)
        {
            return std::future::pending().await;
        }
        let result = self.store.put(path, bytes, mode).await?;
        if matches!(self.interruption, Interruption::CancelAfterFence)
            && *path == slot(1)
            && self.armed.swap(false, Ordering::SeqCst)
        {
            return std::future::pending().await;
        }
        Ok(result)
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

impl InterruptedStore {
    fn ambiguous_write(&self, path: &ObjectPath) -> Option<bool> {
        match self.interruption {
            Interruption::RetirementApplied | Interruption::RetirementNotApplied
                if *path == liveness_path(NODE).unwrap() =>
            {
                Some(matches!(self.interruption, Interruption::RetirementApplied))
            }
            Interruption::FenceApplied | Interruption::FenceNotApplied if *path == slot(1) => {
                Some(matches!(self.interruption, Interruption::FenceApplied))
            }
            _ => None,
        }
    }

    async fn interrupt_write(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let at_heartbeat = *path == liveness_path(NODE).unwrap();
        let promote = match self.interruption {
            Interruption::PromoteBeforeIntent => *path == head_path(PARTITION).unwrap(),
            Interruption::PromoteBeforeRetirement => at_heartbeat,
            Interruption::PromoteBeforeFence => *path == slot(1),
            _ => false,
        };
        if promote && self.armed.swap(false, Ordering::SeqCst) {
            let (head, token) = load_head(&self.store, PARTITION).await.unwrap();
            let next = head.next_promote_regrow("node-b", 6).unwrap();
            let promotion = cas_update_head(&self.store, &token, &next).await;
            if matches!(self.interruption, Interruption::PromoteBeforeFence) {
                assert!(matches!(
                    promotion,
                    Err(CoordError::InvalidTransition(reason)) if reason.contains("archive stream")
                ));
            } else {
                assert!(matches!(
                    promotion.unwrap(),
                    HeadCasOutcome::Committed { .. }
                ));
            }
        }
        if matches!(self.interruption, Interruption::RetirementUnavailable)
            && at_heartbeat
            && self.armed.load(Ordering::SeqCst)
        {
            return Err(StoreError::Unavailable(
                "heartbeat writes unavailable".into(),
            ));
        }
        Ok(())
    }
}

async fn observe_expired(store: &impl ObjectStore) -> (LivenessTracker, ManualClock) {
    let mut tracker = LivenessTracker::default();
    let clock = ManualClock::default();
    assert!(tracker.poll_node(store, NODE, &clock).await.unwrap());
    clock.advance(Duration::from_secs(15));
    (tracker, clock)
}

#[tokio::test]
async fn recovered_store_with_open_storm_guard_preserves_heartbeat_and_gap() {
    let store = InterruptedStore::new(Interruption::RetirementUnavailable);
    protected_head(&store).await;
    heartbeat(&store.store, NODE_EPOCH, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let (mut tracker, clock) = observe_expired(&store).await;
    let mut storm_guard = StormGuard::default();
    let path = liveness_path(NODE).unwrap();
    let before = store.head(&path).await.unwrap().token;
    store.armed.store(true, Ordering::SeqCst);
    for failures in 1..=3 {
        assert!(matches!(
            cursor
                .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
                .await,
            Err(FenceError::Coordination(CoordError::Store(
                StoreError::Unavailable(_)
            )))
        ));
        assert_eq!(storm_guard.consecutive_failures(), failures);
    }
    assert!(storm_guard.is_open(clock.now()));
    store.armed.store(false, Ordering::SeqCst);
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await,
        Err(FenceError::Coordination(CoordError::StormGuardOpen { .. }))
    ));
    assert_eq!(store.head(&path).await.unwrap().token, before);
    assert!(matches!(
        store.head(&slot(1)).await,
        Err(StoreError::NotFound(_))
    ));

    heartbeat(&store.store, NODE_EPOCH, 2).await;
    clock.advance(Duration::from_secs(15));
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await,
        Err(FenceError::UploaderStillLive { .. })
    ));
}

#[tokio::test]
async fn promotion_wins_before_head_reservation_or_heartbeat_retirement() {
    for interruption in [
        Interruption::PromoteBeforeIntent,
        Interruption::PromoteBeforeRetirement,
    ] {
        let store = InterruptedStore::new(interruption);
        let (head, token) = protected_head(&store).await;
        let head = head.next_add_learner("node-b", 5).unwrap();
        assert!(matches!(
            cas_update_head(&store, &token, &head).await.unwrap(),
            HeadCasOutcome::Committed { .. }
        ));
        heartbeat(&store.store, NODE_EPOCH, 1).await;
        let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
        let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
        let (mut tracker, clock) = observe_expired(&store).await;
        store.armed.store(true, Ordering::SeqCst);
        assert!(matches!(
            cursor
                .next_if_expired(
                    &snapshot,
                    Epoch(1),
                    &mut tracker,
                    &mut StormGuard::default(),
                    &clock
                )
                .await,
            Err(FenceError::Snapshot(FencedReplayError::HeadChanged))
        ));
        let (head, _) = load_head(&store, PARTITION).await.unwrap();
        assert_eq!(head.replicas.len(), 2);
        assert_eq!(head.owner_node_epoch, NODE_EPOCH);
        let heartbeat = store
            .get(&liveness_path(NODE).unwrap(), None)
            .await
            .unwrap();
        let record = LivenessRecord::from_json_bytes(&heartbeat.bytes).unwrap();
        assert_eq!((record.incarnation, record.heartbeat_seq), (NODE_EPOCH, 1));
        assert!(matches!(
            store.head(&slot(1)).await,
            Err(StoreError::NotFound(_))
        ));
    }
}

#[tokio::test]
async fn retirement_and_fence_share_one_mutating_attempt() {
    let store = MemoryObjectStore::default();
    protected_head(&store).await;
    heartbeat(&store, NODE_EPOCH, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let (mut tracker, clock) = observe_expired(&store).await;
    let mut guard = StormGuard::new(StormGuardConfig {
        max_takeovers_per_window: 1,
        ..StormGuardConfig::default()
    });
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut guard, &clock)
            .await
            .unwrap(),
        FenceStep::Sealed { .. }
    ));
    assert!(matches!(
        guard.check_allowed(clock.now()),
        Err(CoordError::StormGuardOpen {
            consecutive_failures: 0,
            ..
        })
    ));
}

#[tokio::test]
async fn renewal_during_head_verification_wins_against_retirement() {
    let store = InterruptedStore::new(Interruption::RenewOnHeadRead);
    protected_head(&store).await;
    heartbeat(&store.store, NODE_EPOCH, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let (mut tracker, clock) = observe_expired(&store).await;
    let mut storm_guard = StormGuard::default();
    store.armed.store(true, Ordering::SeqCst);

    assert_eq!(
        cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await
            .unwrap(),
        FenceStep::Retry { sequence: 1 }
    );
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await,
        Err(FenceError::UploaderStillLive {
            incarnation: NODE_EPOCH,
            ..
        })
    ));
    assert!(matches!(
        store.head(&slot(1)).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn renewed_uploader_blocks_a_new_fence_after_the_cursor_has_scanned_data() {
    let store = MemoryObjectStore::default();
    protected_head(&store).await;
    put(&store, 1, barrier()).await;
    heartbeat(&store, NODE_EPOCH, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let mut tracker = LivenessTracker::default();
    let clock = ManualClock::default();
    let mut storm_guard = StormGuard::default();
    assert!(tracker.poll_node(&store, NODE, &clock).await.unwrap());
    clock.advance(Duration::from_secs(15));
    let occupied = cursor
        .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
        .await
        .unwrap();
    assert_eq!(occupied, FenceStep::Occupied { sequence: 1 });

    heartbeat(&store, NODE_EPOCH, 2).await;
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await,
        Err(FenceError::UploaderStillLive {
            incarnation: NODE_EPOCH,
            ..
        })
    ));
    assert!(matches!(
        store.head(&slot(2)).await,
        Err(StoreError::NotFound(_))
    ));

    clock.advance(Duration::from_secs(15));
    assert!(matches!(
        cursor.next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock).await.unwrap(),
        FenceStep::Sealed { fence, .. } if fence.sequence == 2
    ));
}

#[tokio::test]
async fn a_newer_boot_can_stay_live_while_the_old_stream_is_sealed() {
    let store = MemoryObjectStore::default();
    protected_head(&store).await;
    heartbeat(&store, NODE_EPOCH + 1, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let mut tracker = LivenessTracker::default();
    let clock = ManualClock::default();
    let mut storm_guard = StormGuard::default();
    let sealed = cursor
        .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
        .await
        .unwrap();
    assert!(matches!(
        sealed,
        FenceStep::Sealed { fence, .. } if fence.fenced_node_epoch == NODE_EPOCH
    ));
    assert!(
        tracker
            .live_peers(strata_substrate::MonoTime(0))
            .contains_key(NODE)
    );
}

#[tokio::test]
async fn a_changed_head_or_unrelated_store_cannot_authorize_a_fence() {
    let store = MemoryObjectStore::default();
    let (head, token) = protected_head(&store).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let other = MemoryObjectStore::default();
    let mut wrong_store = fence_cursor(2, &FenceRetention::Protected(&other)).unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let mut tracker = LivenessTracker::default();
    let clock = ManualClock::default();
    let mut storm_guard = StormGuard::default();
    assert!(matches!(
        wrong_store
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await,
        Err(FenceError::HeadMismatch)
    ));
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, Epoch(2), &mut tracker, &mut storm_guard, &clock)
            .await,
        Err(FenceError::ActivationMismatch(Epoch(2)))
    ));
    let next = head.next_add_learner("node-b", 5).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &next).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await,
        Err(FenceError::Snapshot(FencedReplayError::HeadChanged))
    ));
    assert!(matches!(
        store.head(&slot(1)).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        other.head(&slot(1)).await,
        Err(StoreError::NotFound(_))
    ));
}
