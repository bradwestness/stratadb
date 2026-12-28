//! Unit tests for pull-model change-feed decoding, retention expiry, and archived + live reading.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPosition, ObjectStore, PutMode, Redundancy,
};

use crate::archive::{ArchivePartition, SegmentBuilder, SegmentHeader, segment_path_in};
use crate::catalog::FeedImagePolicy;
use crate::coord::{PartitionHead, create_head};
use crate::doc::{
    BatchMutation, BatchRequest, DeleteReason, DeleteRequest, DocStoreConfig,
    PartitionDocumentStore, PutRequest,
};
use crate::feed::{
    DecodedFeedEntry, FeedChangeKind, FeedError, FeedItem, FeedReadRequest, FeedStart,
    decode_log_entry, read_feed_batch, resolve_start_position,
};
use crate::repl::{LogRecord, PartitionOwner, ReplicaState, StleKind, stle_from_log_entry};

struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(42)),
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }
    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        Some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut g = self.rng.lock().unwrap();
        f(&mut g)
    }
}

async fn open_single_node_store(env: &TestEnv) -> (Arc<ReplicaState>, PartitionDocumentStore) {
    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".into()]), 1).unwrap();
    let tok = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open("p0", &env.log).await.unwrap());
    let owner = PartitionOwner::new("n1", head, tok, Arc::clone(&replica)).unwrap();
    let store = PartitionDocumentStore::open_and_activate(owner, env, DocStoreConfig::default())
        .await
        .unwrap();
    (replica, store)
}

#[tokio::test]
async fn feed_decodes_upserts_batches_deletes_and_image_policies_in_order() {
    let env = TestEnv::new();
    let (replica, mut store) = open_single_node_store(&env).await;

    store
        .put(
            &env,
            PutRequest {
                key: Bytes::from_static(b"k1"),
                json: Bytes::from_static(br#"{"v":1}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    store
        .batch(
            &env,
            BatchRequest {
                ops: vec![
                    BatchMutation::Put(PutRequest {
                        key: Bytes::from_static(b"k1"),
                        json: Bytes::from_static(br#"{"v":2}"#),
                        ..PutRequest::default()
                    }),
                    BatchMutation::Delete(DeleteRequest {
                        key: Bytes::from_static(b"k1"),
                        if_version: None,
                        idempotency_key: None,
                    }),
                ],
                idempotency_key: None,
            },
        )
        .await
        .unwrap();

    // NewAndOld policy preserves old_json on upsert AND exact delete before-image (I14).
    let batch_full = read_feed_batch(
        &env,
        Some(store.owner().head()),
        Some(&replica),
        &FeedReadRequest {
            partition_id: "p0",
            after_position: LogPosition(0),
            max_entries: 64,
            feed_images: FeedImagePolicy::NewAndOld,
        },
    )
    .await
    .unwrap();
    assert!(!batch_full.sealed);
    assert_eq!(batch_full.items.len(), 3);
    assert!(matches!(
        &batch_full.items[1],
        FeedItem::Change(ch)
            if ch.op_index == 0
                && matches!(
                    &ch.kind,
                    FeedChangeKind::Upsert { old_json: Some(old), new_json, .. }
                    if old.as_ref() == br#"{"v":1}"# && new_json.as_ref() == br#"{"v":2}"#
                )
    ));
    assert!(matches!(
        &batch_full.items[2],
        FeedItem::Change(ch)
            if ch.op_index == 1
                && matches!(
                    &ch.kind,
                    FeedChangeKind::Delete { old_json, reason: DeleteReason::Write, .. }
                    if old_json.as_ref() == br#"{"v":2}"#
                )
    ));

    // FeedImagePolicy::New omits old_json on upserts while keeping delete before-images (I14).
    let batch_new_only = read_feed_batch(
        &env,
        Some(store.owner().head()),
        Some(&replica),
        &FeedReadRequest {
            partition_id: "p0",
            after_position: LogPosition(0),
            max_entries: 64,
            feed_images: FeedImagePolicy::New,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        &batch_new_only.items[1],
        FeedItem::Change(ch) if matches!(&ch.kind, FeedChangeKind::Upsert { old_json: None, .. })
    ));
    assert!(matches!(
        &batch_new_only.items[2],
        FeedItem::Change(ch)
            if matches!(&ch.kind, FeedChangeKind::Delete { old_json, .. } if old_json.as_ref() == br#"{"v":2}"#)
    ));

    assert_eq!(
        resolve_start_position(Some(&replica), FeedStart::Beginning).await,
        LogPosition(0)
    );
    assert_eq!(
        resolve_start_position(Some(&replica), FeedStart::Latest).await,
        replica.commit_index().await
    );
}

#[test]
fn decode_log_entry_emits_lineage_event_for_seal_record() {
    let seal_entry = LogEntry {
        position: LogPosition(9),
        epoch: Epoch(1),
        payload: LogRecord::Seal {
            split_key: Bytes::from_static(b"m"),
            left_child_id: "p1".into(),
            right_child_id: "p2".into(),
        }
        .encode()
        .unwrap(),
    };
    let decoded = decode_log_entry("p0", &seal_entry, FeedImagePolicy::NewAndOld).unwrap();
    assert!(matches!(
        decoded,
        DecodedFeedEntry::Sealed(ev)
        if ev.seal_position == LogPosition(9) && ev.child_partition_ids == vec!["p1", "p2"]
    ));
}

#[tokio::test]
async fn feed_stitches_archived_segments_before_live_tail_and_detects_position_expired() {
    let env = TestEnv::new();
    let (replica, mut store) = open_single_node_store(&env).await;

    for i in 1..=3 {
        store
            .put(
                &env,
                PutRequest {
                    key: Bytes::from(format!("k{i}")),
                    json: Bytes::from(format!(r#"{{"i":{i}}}"#)),
                    ..PutRequest::default()
                },
            )
            .await
            .unwrap();
    }

    // Upload committed entries 1..=4 (barrier + 3 puts) to object storage as an archive segment.
    let commit = replica.commit_index().await;
    let all_entries = replica.entries_from(LogPosition(1), 64).await;
    let mut seg_builder = SegmentBuilder::new(SegmentHeader {
        node_epoch: 1,
        sequence: 1,
        created_at_ms: 1_700_000_000_000,
    })
    .unwrap();
    let mut prev_epoch = Epoch(0);
    for entry in &all_entries {
        let kind = match LogRecord::decode(&entry.payload).unwrap() {
            LogRecord::Barrier { .. } | LogRecord::SplitChildBarrier { .. } => StleKind::Barrier,
            LogRecord::Data { .. } => StleKind::Write,
            LogRecord::Seal { .. } => StleKind::Seal,
            LogRecord::ProfileSeal { .. } => StleKind::ProfileSeal,
        };
        let frame = stle_from_log_entry(0, kind, prev_epoch, 1_700_000_000_000_000, entry).unwrap();
        prev_epoch = entry.epoch;
        seg_builder
            .push(store.owner().head().epoch, &frame)
            .unwrap();
    }
    let seg_bytes = seg_builder.finish();
    let path = segment_path_in(
        Some(&ArchivePartition::P0),
        1,
        store.owner().head().retention_class,
        "n1",
        1,
        1,
    )
    .unwrap();
    env.primary_store()
        .put(&path, seg_bytes, PutMode::Create)
        .await
        .unwrap();

    // Trim the local log past position 3 and reopen the replica so positions 1..=3 exist ONLY
    // in archived segments!
    env.log.trim_before(LogPosition(4)).await.unwrap();
    let trimmed_replica = Arc::new(ReplicaState::open("p0", &env.log).await.unwrap());
    trimmed_replica.advance_commit_index(commit).await;

    // Reading from position 0 with head + trimmed_replica seamlessly stitches archive (1..=3) + live (4)!
    let stitched = read_feed_batch(
        &env,
        Some(store.owner().head()),
        Some(&trimmed_replica),
        &FeedReadRequest {
            partition_id: "p0",
            after_position: LogPosition(0),
            max_entries: 64,
            feed_images: FeedImagePolicy::NewAndOld,
        },
    )
    .await
    .unwrap();
    assert_eq!(stitched.last_position, commit);
    assert_eq!(stitched.items.len(), 3);

    // Without archived segments (head = None), requesting position 0 returns PositionExpired!
    let err = read_feed_batch(
        &env,
        None,
        Some(&trimmed_replica),
        &FeedReadRequest {
            partition_id: "p0",
            after_position: LogPosition(0),
            max_entries: 64,
            feed_images: FeedImagePolicy::NewAndOld,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        FeedError::PositionExpired {
            earliest_available: LogPosition(4)
        }
    ));
}
