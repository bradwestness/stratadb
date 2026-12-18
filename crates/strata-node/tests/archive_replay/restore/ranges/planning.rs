use std::sync::atomic::{AtomicUsize, Ordering};

use strata_node::archive::{SealedPlanningStep, SealedRecoveryPlanner};
use strata_node::coord::CoordError;
use strata_substrate::{ByteRange, Object, ObjectMeta, ObjectPath, Redundancy, StoreError, Stored};

use super::*;

#[tokio::test]
async fn a5_recovery_keeps_its_retention_class_until_activation() {
    let store = MemoryObjectStore::default();
    let mut active = initial_head();
    active.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let token = create_head(&store, &active).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let seal = write_and_seal(&store, &active, &frames).await;

    assert_class_update_blocked(&store, &active, &token, &seal).await;
    let (pending, token) = claim(&store, &active, &token, SECOND, SECOND_STAMP).await;
    assert_class_update_blocked(&store, &pending, &token, &seal).await;
    let active = activate_a5(&pending, pending.revision + 1, LogPosition(3));
    let mut switched = active.clone();
    switched.retention_class = RetentionClass::Hot;
    assert!(matches!(
        cas_update_head(&store, &token, &switched).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert!(matches!(
        cas_update_head(&store, &token, &active).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
}

async fn assert_class_update_blocked(
    store: &MemoryObjectStore,
    head: &PartitionHead,
    token: &VersionToken,
    seal: &ArchiveFenceCursor<'_, MemoryObjectStore>,
) {
    let mut switched = head.clone();
    switched.revision += 1;
    switched.write_nonce += 1;
    switched.retention_class = RetentionClass::Hot;
    assert!(matches!(
        cas_update_head(store, token, &switched).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert_eq!(
        load_head(store, PARTITION).await.unwrap(),
        (head.clone(), token.clone())
    );
    let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[seal])
        .await
        .unwrap();
    assert_eq!(plan.sources().len(), 1);
    assert_eq!(plan.sources()[0].retention_class, CLASS);
}

#[derive(Default)]
struct CheckpointCountingStore {
    inner: MemoryObjectStore,
    checkpoint_reads: AtomicUsize,
}

impl ObjectStore for CheckpointCountingStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path.as_str().contains("/history/") {
            self.checkpoint_reads.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.inner.put(path, bytes, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[tokio::test]
async fn restore_reaches_the_activation_on_the_sixty_fifth_checkpoint() {
    check_checkpoint_continuation(false).await;
    check_checkpoint_continuation(true).await;
}

async fn check_checkpoint_continuation(change_head: bool) {
    let store = CheckpointCountingStore::default();
    let mut head = initial_head();
    let mut token = create_head(&store, &head).await.unwrap();
    let sealed = write_and_seal(&store, &head, &[barrier_frame(1, 1, 0)]).await;
    while head.epoch < Epoch(129) {
        (head, token) = claim(&store, &head, &token, SECOND, SECOND_STAMP).await;
    }
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    assert_eq!(
        snapshot.head().owner_history.first_key_value().unwrap().0,
        &66
    );
    let seals = [&sealed];
    let classes = BTreeMap::new();
    let mut planner = SealedRecoveryPlanner::new(&snapshot, LogPoint::default())
        .await
        .unwrap();
    assert_eq!(store.checkpoint_reads.load(Ordering::Relaxed), 0);
    for step in 1..=8 {
        let SealedPlanningStep::Pending(next) = planner.step(&seals, &classes).await.unwrap()
        else {
            panic!("expected another checkpoint step");
        };
        assert_eq!(store.checkpoint_reads.load(Ordering::Relaxed), step * 8);
        planner = next;
    }
    if change_head {
        claim(&store, &head, &token, SECOND, SECOND_STAMP).await;
        assert!(matches!(
            planner.step(&seals, &classes).await,
            Err(SealedPlanError::Replay(FencedReplayError::HeadChanged))
        ));
        return;
    }
    let SealedPlanningStep::Ready(plan) = planner.step(&seals, &classes).await.unwrap() else {
        panic!("expected a plan after checkpoint 65");
    };
    assert_eq!(store.checkpoint_reads.load(Ordering::Relaxed), 65);
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        plan.sources(),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert_eq!(result.archived_through, point(1));
    assert_eq!(result.barrier, LogPosition(2));
}

#[tokio::test]
async fn planning_charges_a_shared_seal_for_every_range_and_pass() {
    let store = MemoryObjectStore::default();
    let mut head = initial_head();
    let mut token = create_head(&store, &head).await.unwrap();
    for position in 2..=8 {
        let (claim, claimed) = claim(&store, &head, &token, NODE, NODE_EPOCH).await;
        (head, token) = activate(&store, &claim, &claimed, position).await;
    }
    let frames: Vec<_> = (1..=8)
        .map(|epoch| barrier_frame(epoch, epoch, epoch - 1))
        .collect();
    let (mut header, entry) = stle_to_log_entry(&frames[0]).unwrap();
    header.partition_id += 1;
    let other_partition = [encode_stle(&header, &entry.payload).unwrap()];
    let mut slots: Vec<_> = frames
        .iter()
        .enumerate()
        .map(|(index, frame)| (Epoch(index as u64 + 1), std::slice::from_ref(frame)))
        .collect();
    slots.resize(4_096, (Epoch(1), &other_partition));
    let seal = seal_shared_stream(&store, &slots).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    assert!(matches!(
        plan_sealed_recovery(&snapshot, LogPoint::default(), &[&seal]).await,
        Err(SealedPlanError::SlotLimit {
            required: 65_552,
            limit: 65_536
        })
    ));
    let anchor = LogPoint {
        position: LogPosition(1),
        epoch: Epoch(1),
    };
    let plan = plan_sealed_recovery(&snapshot, anchor, &[&seal])
        .await
        .unwrap();
    assert_eq!(plan.sources().len(), 7);
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), (head, token));
}
