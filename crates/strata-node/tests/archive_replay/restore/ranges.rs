use super::*;

struct ReturningOwner<'a> {
    snapshot: TakeoverSnapshot<'a, MemoryObjectStore>,
    returning: ArchiveFenceCursor<'a, MemoryObjectStore>,
    intervening: ArchiveFenceCursor<'a, MemoryObjectStore>,
    entries: Vec<LogEntry>,
}

impl ReturningOwner<'_> {
    fn sources(&self) -> [FencedRecoverySource<'_, MemoryObjectStore>; 3] {
        let [mut first] = first_source(&self.returning);
        first.through = Some(LogPosition(2));
        let intervening = FencedRecoverySource {
            cursor: &self.intervening,
            retention_class: CLASS,
            incarnation: ArchiveIncarnation {
                node_id: SECOND.into(),
                node_epoch: SECOND_STAMP,
            },
            through: Some(LogPosition(4)),
        };
        let [last] = first_source(&self.returning);
        [first, intervening, last]
    }
}

async fn activate(
    store: &MemoryObjectStore,
    head: &PartitionHead,
    token: &VersionToken,
    position: u64,
) -> (PartitionHead, VersionToken) {
    let next = activate_a5(head, head.revision + 1, LogPosition(position));
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, token, &next).await.unwrap()
    else {
        panic!("expected activation");
    };
    (head, token)
}

async fn returning_owner(store: &MemoryObjectStore) -> ReturningOwner<'_> {
    let first = initial_head();
    let token = create_head(store, &first).await.unwrap();
    let (second, token) = claim(store, &first, &token, SECOND, SECOND_STAMP).await;
    let (second, token) = activate(store, &second, &token, 3).await;
    let (third, token) = claim(store, &second, &token, NODE, NODE_EPOCH).await;
    let (third, token) = activate(store, &third, &token, 5).await;
    claim(store, &third, &token, "node-c", SECOND_STAMP + 1).await;
    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let middle = [barrier_frame(3, 2, 1), write_frame(4, 2, 2)];
    let suffix = [barrier_frame(5, 3, 2), write_frame(6, 3, 3)];

    let returning = seal_returning_stream(store, &prefix, &suffix).await;
    let intervening = write_and_seal(store, &second, &middle).await;
    let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let entries = prefix
        .iter()
        .chain(&middle)
        .chain(&suffix)
        .map(|frame| stle_to_log_entry(frame).unwrap().1)
        .collect();
    ReturningOwner {
        snapshot,
        returning,
        intervening,
        entries,
    }
}

async fn seal_returning_stream<'a>(
    store: &'a MemoryObjectStore,
    prefix: &[Bytes],
    suffix: &[Bytes],
) -> ArchiveFenceCursor<'a, MemoryObjectStore> {
    for (sequence, epoch, frames) in [(1, Epoch(1), prefix), (2, Epoch(3), suffix)] {
        let mut segment = SegmentBuilder::new(SegmentHeader {
            sequence,
            node_epoch: NODE_EPOCH,
            created_at_ms: sequence * 60_000,
        })
        .unwrap();
        for frame in frames {
            segment.push(epoch, frame).unwrap();
        }
        let path = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, sequence).unwrap();
        store
            .put(&path, segment.finish(), PutMode::Create)
            .await
            .unwrap();
    }
    let mut cursor = ArchiveFenceCursor::new(
        PARTITION,
        GENERATION,
        CLASS,
        ArchiveIncarnation {
            node_id: NODE.into(),
            node_epoch: NODE_EPOCH,
        },
        Epoch(4),
        180_000,
        &FenceRetention::Protected(store),
    )
    .unwrap();
    for sequence in 1..=2 {
        assert_eq!(
            cursor.next().await.unwrap(),
            FenceStep::Occupied { sequence }
        );
    }
    assert!(matches!(
        cursor.next().await.unwrap(),
        FenceStep::Sealed { .. }
    ));
    cursor
}

#[tokio::test]
async fn restores_nonconsecutive_epochs_from_the_same_seal() {
    let store = MemoryObjectStore::default();
    let plan = returning_owner(&store).await;
    for committed in [0, 2, 4, 5] {
        let log = MemoryLogDevice::default();
        let mut anchor = LogPoint::default();
        if let Some(entry) = plan.entries[..committed].last() {
            log.append(None, &plan.entries[..committed]).await.unwrap();
            anchor = LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            };
        }
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        replica.advance_commit_index(anchor.position).await;
        for _ in 0..2 {
            let result =
                restore_fenced_journal(&plan.snapshot, &plan.sources(), &replica, &log, anchor)
                    .await
                    .unwrap();
            assert_eq!(
                result.archived_through,
                LogPoint {
                    position: LogPosition(6),
                    epoch: Epoch(3)
                }
            );
            assert_eq!(result.barrier, LogPosition(7));
        }
        let restored = log.read(LogPosition(1), 8).await.unwrap();
        assert_eq!(&restored[..6], plan.entries);
        assert_eq!(restored.len(), 7);
        assert_eq!(
            LogRecord::decode(&restored[6].payload).unwrap(),
            LogRecord::Barrier { epoch: Epoch(4) }
        );
        assert_eq!(replica.commit_index().await, anchor.position);
    }
}

#[tokio::test]
async fn preflight_checks_slots_beyond_the_first_ranges_journal_end() {
    let store = MemoryObjectStore::default();
    let plan = returning_owner(&store).await;
    let first_gap = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, 2).unwrap();
    let second_gap = segment_path(GENERATION, CLASS, SECOND, SECOND_STAMP, 1).unwrap();
    store.delete(&first_gap).await.unwrap();
    store.delete(&second_gap).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &plan.snapshot,
        &plan.sources(),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::MissingSlot {
            sequence: 2
        }))
    ));
    assert_empty_journal(&log).await;
}

#[tokio::test]
async fn preflight_rejects_incomplete_ranges_and_a_bounded_final_stream() {
    let store = MemoryObjectStore::default();
    let plan = returning_owner(&store).await;
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let mut sources = plan.sources();
    sources[0].through = Some(LogPosition(3));
    assert!(matches!(
        restore_fenced_journal(
            &plan.snapshot,
            &sources,
            &replica,
            &log,
            LogPoint::default(),
        )
        .await,
        Err(FencedRestoreError::IncompleteRange {
            required: LogPosition(3),
            actual: LogPosition(2),
        })
    ));
    let mut sources = plan.sources();
    sources[2].through = Some(LogPosition(5));
    assert!(matches!(
        restore_fenced_journal(
            &plan.snapshot,
            &sources,
            &replica,
            &log,
            LogPoint::default(),
        )
        .await,
        Err(FencedRestoreError::BoundedPreviousStream)
    ));
    assert_empty_journal(&log).await;
}
