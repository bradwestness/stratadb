use std::collections::BTreeMap;

use strata_node::archive::{
    SealedPlanError, plan_sealed_recovery, plan_sealed_recovery_with_classes,
};
use strata_node::coord::{MAX_OWNER_HISTORY, load_head};

use super::*;

#[path = "ranges/discovery.rs"]
mod discovery;
#[path = "ranges/planning.rs"]
mod planning;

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
        let intervening = FencedRecoverySource::new(
            &self.intervening,
            CLASS,
            ArchiveIncarnation {
                node_id: SECOND.into(),
                node_epoch: SECOND_STAMP,
            },
            Some(LogPosition(4)),
        );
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

    let returning = seal_shared_stream(store, &[(Epoch(1), &prefix), (Epoch(3), &suffix)]).await;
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

async fn seal_shared_stream<'a>(
    store: &'a MemoryObjectStore,
    slots: &[(Epoch, &[Bytes])],
) -> ArchiveFenceCursor<'a, MemoryObjectStore> {
    for (index, &(epoch, frames)) in slots.iter().enumerate() {
        let sequence = index as u64 + 1;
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
    for sequence in 1..=slots.len() as u64 {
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
async fn shared_stream_recovery_uses_original_uploads_in_both_passes() {
    for delayed in [false, true] {
        check_shared_stream_recovery(delayed).await;
    }
}

async fn check_shared_stream_recovery(delayed: bool) {
    let store = MemoryObjectStore::default();
    let first = initial_head();
    let token = create_head(&store, &first).await.unwrap();
    let (second, token) = claim(&store, &first, &token, NODE, NODE_EPOCH).await;
    let (second, token) = activate(&store, &second, &token, 3).await;
    claim(&store, &second, &token, SECOND, SECOND_STAMP).await;

    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let suffix = [
        prefix[1].clone(),
        barrier_frame(3, 2, 1),
        write_frame(4, 2, 2),
    ];
    // Position 3 from the first activation is superseded by the next barrier.
    let first_upload = [prefix[0].clone(), prefix[1].clone(), write_frame(3, 1, 1)];
    let slots: Vec<(Epoch, &[Bytes])> = if delayed {
        vec![
            (Epoch(1), &first_upload[..1]),
            (Epoch(2), &suffix),
            (Epoch(1), &first_upload[1..]),
        ]
    } else {
        vec![(Epoch(1), &first_upload), (Epoch(2), &suffix)]
    };
    let seal = seal_shared_stream(&store, &slots).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&seal])
        .await
        .unwrap();
    let mut expected = prefix.to_vec();
    expected.extend_from_slice(&suffix[1..]);
    assert_planned_restore(&snapshot, plan.sources(), &expected).await;
}

async fn assert_planned_restore(
    snapshot: &TakeoverSnapshot<'_, MemoryObjectStore>,
    sources: &[FencedRecoverySource<'_, MemoryObjectStore>],
    frames: &[Bytes],
) {
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let outcome = restore_fenced_journal(snapshot, sources, &replica, &log, LogPoint::default())
        .await
        .unwrap();
    assert_eq!(outcome.barrier, LogPosition(frames.len() as u64 + 1));
    let expected: Vec<_> = frames
        .iter()
        .map(|frame| stle_to_log_entry(frame).unwrap().1)
        .collect();
    assert_eq!(
        log.read(LogPosition(1), frames.len()).await.unwrap(),
        expected
    );
}

#[tokio::test]
async fn historical_streams_keep_their_retention_class() {
    for (node, stamp) in [(SECOND, SECOND_STAMP), (NODE, NODE_EPOCH)] {
        let store = MemoryObjectStore::default();
        let mut first = initial_head();
        first.replicas.insert(SECOND.into());
        first.degraded = false;
        first.owner_history.get_mut(&1).unwrap().last_position = None;
        let token = create_head(&store, &first).await.unwrap();
        let frames = [
            barrier_frame(1, 1, 0),
            write_frame(2, 1, 1),
            barrier_frame(3, 2, 1),
        ];
        let standard = write_and_seal(&store, &first, &frames[..2]).await;
        first.revision += 1;
        first.write_nonce += 1;
        first.retention_class = RetentionClass::Hot;
        let (second, token) = shrink_after_class_change(&store, &first, &token, node, stamp).await;
        let (second, token) = activate(&store, &second, &token, 3).await;
        let hot = write_and_seal(&store, &second, &frames[2..]).await;
        claim(&store, &second, &token, "node-c", SECOND_STAMP + 1).await;
        let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
        assert!(matches!(
            plan_sealed_recovery(&snapshot, LogPoint::default(), &[&standard]).await,
            Err(SealedPlanError::MissingSeal(incarnation)) if incarnation.node_id == node
        ));
        let seals = [&hot, &standard];
        let inferred = plan_sealed_recovery(&snapshot, LogPoint::default(), &seals).await;
        let plan = if node == NODE {
            assert!(matches!(
                inferred,
                Err(SealedPlanError::AmbiguousRetentionClass(Epoch(1)))
            ));
            plan_sealed_recovery_with_classes(
                &snapshot,
                LogPoint::default(),
                &seals,
                &BTreeMap::from([(Epoch(1), CLASS)]),
            )
            .await
            .unwrap()
        } else {
            inferred.unwrap()
        };
        assert_eq!(plan.sources().len(), 2);
        assert_eq!(plan.sources()[0].retention_class, CLASS);
        assert_eq!(plan.sources()[0].through, Some(LogPosition(2)));
        assert_eq!(plan.sources()[1].retention_class, RetentionClass::Hot);
        assert_eq!(plan.sources()[1].through, None);
        assert_planned_restore(&snapshot, plan.sources(), &frames).await;
    }
}

#[tokio::test]
async fn planning_rejects_an_acknowledged_suffix_over_the_replay_limit() {
    let store = MemoryObjectStore::default();
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(65_537));
    create_head(&store, &head).await.unwrap();
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    assert!(matches!(
        plan_sealed_recovery(&snapshot, LogPoint::default(), &[]).await,
        Err(SealedPlanError::ReplayLimit {
            required: 65_537,
            limit: 65_536,
        })
    ));
}

async fn shrink_after_class_change(
    store: &MemoryObjectStore,
    head: &PartitionHead,
    token: &VersionToken,
    node: &str,
    stamp: u64,
) -> (PartitionHead, VersionToken) {
    let HeadCasOutcome::Committed { token, .. } =
        cas_update_head(store, token, head).await.unwrap()
    else {
        panic!("expected retention class update");
    };
    let next = head
        .next_shrink_degraded_with_node_epoch(node, stamp, head.revision + 1)
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, &token, &next).await.unwrap()
    else {
        panic!("expected shrink");
    };
    (head, token)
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
        let recovery = plan_sealed_recovery(
            &plan.snapshot,
            anchor,
            &[&plan.intervening, &plan.returning],
        )
        .await
        .unwrap();
        let sources = recovery.sources();
        assert_eq!(
            sources.len(),
            match committed {
                0 => 3,
                2 => 2,
                _ => 1,
            }
        );
        for _ in 0..2 {
            let result = restore_fenced_journal(&plan.snapshot, sources, &replica, &log, anchor)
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
async fn planning_requires_the_seal_for_each_uncovered_incarnation() {
    let store = MemoryObjectStore::default();
    let plan = returning_owner(&store).await;
    let other_store = MemoryObjectStore::default();
    let other = returning_owner(&other_store).await;
    let seals = [&plan.returning, &other.intervening];
    assert!(matches!(
        plan_sealed_recovery(&plan.snapshot, LogPoint::default(), &seals).await,
        Err(SealedPlanError::MissingSeal(incarnation)) if incarnation.node_id == SECOND
    ));
    let anchor = LogPoint {
        position: LogPosition(4),
        epoch: Epoch(2),
    };
    let recovery = plan_sealed_recovery(&plan.snapshot, anchor, &seals)
        .await
        .unwrap();
    let sources = recovery.sources();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].incarnation.node_id, NODE);
    assert_eq!(sources[0].through, None);

    assert!(matches!(
        plan_sealed_recovery(
            &plan.snapshot,
            LogPoint { epoch: Epoch(1), ..anchor },
            &seals,
        )
        .await,
        Err(SealedPlanError::Anchor(point)) if point.position == anchor.position
    ));
}

#[tokio::test]
async fn planning_reads_checkpoints_and_keeps_activations_in_journal_order() {
    let store = MemoryObjectStore::default();
    let first = initial_head();
    let token = create_head(&store, &first).await.unwrap();
    let (mut head, mut token) = claim(&store, &first, &token, SECOND, SECOND_STAMP).await;
    for position in 2..=MAX_OWNER_HISTORY as u64 + 2 {
        let (next, claimed) = claim(&store, &head, &token, NODE, NODE_EPOCH).await;
        (head, token) = activate(&store, &next, &claimed, position).await;
    }
    assert!(head.history_checkpoint.is_some());
    let seal = write_and_seal(&store, &head, &[barrier_frame(1, 1, 0)]).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let recovery = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&seal])
        .await
        .unwrap();
    let sources = recovery.sources();
    assert_eq!(sources.len(), MAX_OWNER_HISTORY + 2);
    for (index, source) in sources[..sources.len() - 1].iter().enumerate() {
        assert_eq!(source.through, Some(LogPosition(index as u64 + 1)));
    }
    assert_eq!(sources.last().unwrap().through, None);

    let anchor = LogPoint {
        position: LogPosition(2),
        epoch: Epoch(3),
    };
    let recovery = plan_sealed_recovery(&snapshot, anchor, &[&seal])
        .await
        .unwrap();
    assert_eq!(recovery.sources().len(), MAX_OWNER_HISTORY);

    let (current, token) = load_head(&store, PARTITION).await.unwrap();
    claim(&store, &current, &token, SECOND, SECOND_STAMP).await;
    assert!(matches!(
        plan_sealed_recovery(&snapshot, LogPoint::default(), &[&seal]).await,
        Err(SealedPlanError::Replay(FencedReplayError::HeadChanged))
    ));
}

#[tokio::test]
async fn preflight_checks_slots_beyond_the_first_ranges_journal_end() {
    let store = MemoryObjectStore::default();
    let plan = returning_owner(&store).await;
    let recovery = plan_sealed_recovery(
        &plan.snapshot,
        LogPoint::default(),
        &[&plan.returning, &plan.intervening],
    )
    .await
    .unwrap();
    let first_gap = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, 2).unwrap();
    let second_gap = segment_path(GENERATION, CLASS, SECOND, SECOND_STAMP, 1).unwrap();
    store.delete(&first_gap).await.unwrap();
    store.delete(&second_gap).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &plan.snapshot,
        recovery.sources(),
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
