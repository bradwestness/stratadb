use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, FenceError, FenceRetention, FenceStep,
};
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, StoreError, Stored};

use super::*;

#[path = "fencing/expiry.rs"]
mod expiry;

fn fence_cursor<'a, S: ObjectStore>(
    epoch: u64,
    retention: &FenceRetention<'a, S>,
) -> Result<ArchiveFenceCursor<'a, S>, FenceError> {
    ArchiveFenceCursor::new(
        PARTITION,
        GENERATION,
        CLASS,
        ArchiveIncarnation {
            node_id: NODE.into(),
            node_epoch: NODE_EPOCH,
        },
        Epoch(epoch),
        123,
        retention,
    )
}

fn barrier() -> Bytes {
    segment(
        1,
        NODE_EPOCH,
        &[(Epoch(1), frame_with_kind(1, 1, 1, StleKind::Barrier))],
    )
}

#[tokio::test]
async fn seals_the_first_gap_and_reuses_the_winning_fence() {
    let store = MemoryObjectStore::default();
    create_head(&store, &head()).await.unwrap();
    put(&store, 1, barrier()).await;
    put(
        &store,
        3,
        segment(3, NODE_EPOCH, &[(Epoch(1), frame(1, 1, 3))]),
    )
    .await;

    let mut winner = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    assert_eq!(
        winner.next().await.unwrap(),
        FenceStep::Occupied { sequence: 1 }
    );
    let seal = winner.next().await.unwrap();
    let FenceStep::Sealed { path, fence } = &seal else {
        panic!("expected the first gap to be sealed");
    };
    assert_eq!(path, &slot(2));
    assert_eq!(fence.sequence, 2);
    assert_eq!(fence.fenced_by_epoch, 2);
    let token = store.head(path).await.unwrap().token;
    assert!(matches!(
        store
            .put(path, segment(2, NODE_EPOCH, &[]), PutMode::Create)
            .await,
        Err(StoreError::AlreadyExists(_))
    ));
    let mut contender = fence_cursor(3, &FenceRetention::Protected(&store)).unwrap();
    assert_eq!(
        contender.next().await.unwrap(),
        FenceStep::Occupied { sequence: 1 }
    );
    assert_eq!(contender.next().await.unwrap(), seal);
    assert_eq!(winner.next().await.unwrap(), seal);
    assert_eq!(store.head(path).await.unwrap().token, token);

    let mut reader = reader(&store).await;
    assert!(matches!(
        reader.next().await.unwrap(),
        ArchiveStep::Segment(_)
    ));
    for _ in 0..2 {
        assert!(
            matches!(reader.next().await.unwrap(), ArchiveStep::Fenced(observed) if observed == *fence)
        );
    }
}

#[tokio::test]
async fn refuses_to_fence_an_expired_slot_before_retained_data() {
    let store = MemoryObjectStore::default();
    create_head(&store, &head()).await.unwrap();
    put(&store, 1, barrier()).await;
    let retained = segment(2, NODE_EPOCH, &[(Epoch(1), frame(1, 1, 2))]);
    put(&store, 2, retained.clone()).await;
    let mut before_expiry = reader(&store).await;
    for sequence in [1, 2] {
        let ArchiveStep::Segment(segment) = before_expiry.next().await.unwrap() else {
            panic!("expected published segment {sequence}");
        };
        assert_eq!(segment.header.sequence, sequence);
    }
    store.delete(&slot(1)).await.unwrap();

    assert!(matches!(
        fence_cursor(2, &FenceRetention::<MemoryObjectStore>::Unverified),
        Err(FenceError::RetentionUnverified)
    ));
    assert!(matches!(
        reader(&store).await.next().await.unwrap(),
        ArchiveStep::Gap { sequence: 1 }
    ));
    assert_eq!(store.get(&slot(2), None).await.unwrap().bytes, retained);
}

#[tokio::test]
async fn rejects_a_mismatched_slot_without_creating_a_fence_after_it() {
    let store = MemoryObjectStore::default();
    put(&store, 1, segment(1, NODE_EPOCH + 1, &[])).await;
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            cursor.next().await,
            Err(FenceError::Read(ArchiveReadError::Format(_)))
        ));
    }
    assert!(matches!(
        store.head(&slot(2)).await,
        Err(StoreError::NotFound(_))
    ));
}

struct RacingStore {
    store: MemoryObjectStore,
    raced: AtomicBool,
}

impl ObjectStore for RacingStore {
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
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if path == &slot(1) && !self.raced.swap(true, Ordering::SeqCst) {
            self.store.put(path, barrier(), PutMode::Create).await?;
        }
        self.store.put(path, bytes, mode).await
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

#[tokio::test]
async fn data_create_racing_the_fence_is_included_before_the_seal() {
    let store = RacingStore {
        store: MemoryObjectStore::default(),
        raced: AtomicBool::new(false),
    };
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    assert_eq!(
        cursor.next().await.unwrap(),
        FenceStep::Occupied { sequence: 1 }
    );
    assert_eq!(store.get(&slot(1), None).await.unwrap().bytes, barrier());
    assert!(
        matches!(cursor.next().await.unwrap(), FenceStep::Sealed { fence, .. } if fence.sequence == 2)
    );
}
