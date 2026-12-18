use std::sync::Mutex;

use serde::Serialize;
use strata_node::archive::MAX_SEGMENT_BYTES;
use strata_node::repl::crc32c;
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, StoreError, Stored};

use super::*;

#[derive(Default)]
struct CountingStore {
    inner: MemoryObjectStore,
    checkpoint_reads: Mutex<Vec<ObjectPath>>,
    fail_once: Mutex<Option<ObjectPath>>,
}

impl ObjectStore for CountingStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        assert!(range.is_some());
        if path.as_str().contains("/segments/") {
            assert_eq!(range, Some(0..MAX_SEGMENT_BYTES as u64 + 1));
        }
        if path.as_str().contains("/history/") {
            self.checkpoint_reads.lock().unwrap().push(path.clone());
            let mut failure = self.fail_once.lock().unwrap();
            if failure.as_ref() == Some(path) {
                *failure = None;
                return Err(StoreError::NotFound(path.clone()));
            }
        }
        self.inner.get(path, range).await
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
        self.inner.put(path, body, mode).await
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

fn checkpoint(epoch: u64) -> ObjectPath {
    ObjectPath::parse(format!(
        "gen-{GENERATION}/partitions/{PARTITION}/history/e-{epoch:012}.json"
    ))
    .unwrap()
}

fn first_checkpoint(first_position: u64) -> Bytes {
    #[derive(Serialize)]
    struct Payload {
        schema_version: u32,
        generation: u64,
        partition_id: &'static str,
        entries: [OwnerHistoryEntry; 1],
    }
    let payload = Payload {
        schema_version: 1,
        generation: GENERATION,
        partition_id: PARTITION,
        entries: [entry(1, NODE, NODE_EPOCH, Some(first_position))],
    };
    let checksum = crc32c(&serde_json::to_vec(&payload).unwrap());
    let mut body = serde_json::to_value(payload).unwrap();
    body["checksum_crc32c"] = checksum.into();
    Bytes::from(body.to_string())
}

#[tokio::test]
async fn rejects_zero_activation_position_in_checkpoint_and_retries_same_slot() {
    let store = MemoryObjectStore::default();
    let path = checkpoint(1);
    let mut head = head().next_shrink_degraded(NODE, 2).unwrap();
    head.owner_history.remove(&1);
    head.history_checkpoint = Some(path.clone());
    create_head(&store, &head).await.unwrap();
    let invalid = store
        .put(&path, first_checkpoint(0), PutMode::Create)
        .await
        .unwrap();

    let barrier = frame_with_kind(1, 1, 2, StleKind::Barrier);
    let frames = [(Epoch(1), frame(1, 1, 1)), (Epoch(1), barrier.clone())];
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    let mut reader = reader(&store).await;
    assert!(matches!(
        reader.next().await,
        Err(ArchiveReadError::Coordination(CoordError::Codec(message)))
            if message.contains("first_position must be >= 1")
    ));

    store
        .put(&path, first_checkpoint(2), PutMode::Update(invalid.token))
        .await
        .unwrap();
    let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
        panic!("expected to retry segment 1");
    };
    assert_eq!(result.header.sequence, 1);
    let [run] = result.runs() else {
        panic!("expected one trusted run");
    };
    assert_eq!(run.frames().collect::<Vec<_>>(), [barrier]);
}

async fn spill_three_epochs(store: &CountingStore) {
    let mut head = head();
    for epoch in 1..=MAX_OWNER_HISTORY as u64 {
        head.owner_history
            .insert(epoch, entry(epoch, NODE, NODE_EPOCH, Some(epoch * 10)));
    }
    head.epoch = Epoch(MAX_OWNER_HISTORY as u64);
    let mut token = create_head(store, &head).await.unwrap();
    for nonce in 2..=4 {
        let next = head.next_shrink_degraded(NODE, nonce).unwrap();
        let HeadCasOutcome::Committed {
            head: committed,
            token: updated,
        } = cas_update_head(store, &token, &next).await.unwrap()
        else {
            panic!("expected committed head");
        };
        head = committed;
        token = updated;
    }
    assert_eq!(head.history_checkpoint, Some(checkpoint(3)));
    assert!(store.checkpoint_reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn reuses_checkpoint_evidence_across_segments() {
    let store = CountingStore::default();
    spill_three_epochs(&store).await;
    let mut reader = reader(&store).await;
    for epoch in 1..=3 {
        let trusted = frame_with_kind(1, epoch, epoch * 10, StleKind::Barrier);
        let frames = [(Epoch(epoch), trusted.clone())];
        put(&store, epoch, segment(epoch, NODE_EPOCH, &frames)).await;
        let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
            panic!("expected segment {epoch}");
        };
        assert_eq!(result.header.sequence, epoch);
        assert_eq!(result.runs()[0].frames().collect::<Vec<_>>(), [trusted]);
    }
    assert_eq!(
        *store.checkpoint_reads.lock().unwrap(),
        [checkpoint(3), checkpoint(2), checkpoint(1)]
    );
}

#[tokio::test]
async fn checkpoint_retry_resumes_progress_even_with_many_upload_epochs() {
    let store = CountingStore::default();
    spill_three_epochs(&store).await;
    let mut reader = reader(&store).await;
    // Fill the prior cache with 63 distinct inline epochs before alternating the oldest two.
    let mut frames: Vec<_> = (4..(MAX_OWNER_HISTORY as u64 + 3))
        .map(|epoch| {
            (
                Epoch(epoch),
                frame_with_kind(1, epoch, epoch * 10, StleKind::Barrier),
            )
        })
        .collect();
    frames.extend((1..=2).cycle().take(20).map(|epoch| {
        (
            Epoch(epoch),
            frame_with_kind(1, epoch, epoch * 10, StleKind::Barrier),
        )
    }));
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    *store.fail_once.lock().unwrap() = Some(checkpoint(2));
    assert!(matches!(
        reader.next().await,
        Err(ArchiveReadError::Coordination(CoordError::Store(
            StoreError::NotFound(_)
        )))
    ));
    let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
        panic!("expected to retry segment 1");
    };
    assert_eq!(result.header.sequence, 1);
    // Epochs 65 and 66 never activated. All alternating runs survive.
    assert_eq!(result.runs().len(), frames.len() - 2);
    assert_eq!(
        *store.checkpoint_reads.lock().unwrap(),
        [checkpoint(3), checkpoint(2), checkpoint(2), checkpoint(1)]
    );
}
