use strata_node::archive::ArchiveReadError;
use strata_node::coord::{
    CoordError, HeadCasOutcome, MAX_OWNER_HISTORY, cas_update_head, load_head,
};
use strata_substrate::{ObjectPath, StoreError};

use super::*;

fn recovery_head(epoch_two_activation: Option<LogPosition>) -> PartitionHead {
    let mut head = initial_head();
    let mut previous = OwnerHistoryEntry::with_node_epoch(Epoch(2), "node-b", 2);
    previous.first_position = epoch_two_activation;
    let mut uploader = OwnerHistoryEntry::with_node_epoch(Epoch(3), NODE, NODE_EPOCH);
    uploader.first_position = Some(LogPosition(5));
    head.owner_history.insert(2, previous);
    head.owner_history.insert(3, uploader);
    head.epoch = Epoch(3);
    head
}

async fn checkpoint_history_through(
    store: &MemoryObjectStore,
    mut head: PartitionHead,
    epoch: u64,
) -> ObjectPath {
    for epoch in 4..=MAX_OWNER_HISTORY as u64 {
        head.owner_history.insert(
            epoch,
            OwnerHistoryEntry::with_node_epoch(Epoch(epoch), NODE, NODE_EPOCH),
        );
    }
    head.epoch = Epoch(MAX_OWNER_HISTORY as u64);
    head.activated = false;
    let mut token = create_head(store, &head).await.unwrap();
    for nonce in 3..3 + epoch {
        let successor = head.next_shrink_degraded(NODE, nonce).unwrap();
        let HeadCasOutcome::Committed {
            head: committed,
            token: updated,
        } = cas_update_head(store, &token, &successor).await.unwrap()
        else {
            panic!("expected committed successor");
        };
        head = committed;
        token = updated;
    }
    assert!(!head.owner_history.contains_key(&epoch));
    assert!(head.owner_history.contains_key(&(epoch + 1)));
    head.history_checkpoint.unwrap()
}

async fn rejects_recovered_activation_conflict(
    checkpointed: bool,
    anchor: LogPoint,
    offending: LogPosition,
    frames: &[Bytes],
) {
    let store = MemoryObjectStore::default();
    let head = recovery_head(Some(LogPosition(3)));
    let checkpoint = if checkpointed {
        Some(checkpoint_history_through(&store, head, 2).await)
    } else {
        create_head(&store, &head).await.unwrap();
        None
    };
    let run: Vec<_> = frames
        .iter()
        .cloned()
        .map(|frame| (Epoch(3), frame))
        .collect();
    let landed = land(&store, 1, &run).await;
    let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), anchor)
        .await
        .unwrap();
    if let Some(path) = checkpoint {
        let saved = store.get(&path, None).await.unwrap().bytes;
        store.delete(&path).await.unwrap();
        assert!(matches!(
            replay.next().await,
            Err(ReplayError::Archive(ArchiveReadError::Coordination(CoordError::Store(
                StoreError::NotFound(missing)
            )))) if missing == path
        ));
        assert_eq!(replay.last_point(), anchor);
        store.put(&path, saved, PutMode::Create).await.unwrap();
    }
    for _ in 0..2 {
        assert!(matches!(
            replay.next().await,
            Err(ReplayError::JournalChain(position)) if position == offending
        ));
        assert_eq!(replay.last_point(), anchor);
    }
}

#[tokio::test]
async fn rejects_stale_write_at_a_recorded_recovered_activation() {
    for checkpointed in [false, true] {
        rejects_recovered_activation_conflict(
            checkpointed,
            point(2),
            LogPosition(3),
            &[
                write_frame(3, 1, 1),
                write_frame(4, 1, 1),
                barrier_frame(5, 3, 1),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn rejects_misplaced_recovered_barrier_before_advancing() {
    for checkpointed in [false, true] {
        rejects_recovered_activation_conflict(
            checkpointed,
            point(1),
            LogPosition(2),
            &[
                barrier_frame(2, 2, 1),
                write_frame(3, 2, 2),
                write_frame(4, 2, 2),
                barrier_frame(5, 3, 2),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn rejects_recovered_frames_that_conflict_with_the_anchor_activation() {
    for checkpointed in [false, true] {
        let conflicting_overlaps = [
            (3, vec![write_frame(3, 2, 2), write_frame(4, 2, 2)]),
            (4, vec![barrier_frame(4, 2, 1)]),
        ];
        for (position, mut frames) in conflicting_overlaps {
            let anchor = LogPoint {
                position: LogPosition(position),
                epoch: Epoch(2),
            };
            frames.push(barrier_frame(5, 3, 2));
            rejects_recovered_activation_conflict(checkpointed, anchor, anchor.position, &frames)
                .await;
        }
    }
}

#[tokio::test]
async fn checks_activation_at_the_first_successor_without_an_anchor_overlap() {
    let anchor = LogPoint {
        position: LogPosition(2),
        epoch: Epoch(2),
    };
    for checkpointed in [false, true] {
        rejects_recovered_activation_conflict(
            checkpointed,
            anchor,
            LogPosition(3),
            &[write_frame(3, 2, 2)],
        )
        .await;
    }

    let store = MemoryObjectStore::default();
    create_head(&store, &recovery_head(None)).await.unwrap();
    let landed = land(&store, 1, &[(Epoch(3), write_frame(3, 2, 2))]).await;
    let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), anchor)
        .await
        .unwrap();
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::Entry(entry) if entry.position == LogPosition(3) && entry.epoch == Epoch(2)
    ));
}

#[tokio::test]
async fn distinguishes_possible_gaps_from_conflicting_predecessor_activations() {
    for prev_epoch in [1, 2] {
        let store = MemoryObjectStore::default();
        create_head(&store, &recovery_head(Some(LogPosition(3))))
            .await
            .unwrap();
        let landed = land(&store, 1, &[(Epoch(3), barrier_frame(5, 3, prev_epoch))]).await;
        let anchor = point(2);
        let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), anchor)
            .await
            .unwrap();
        for _ in 0..2 {
            match (prev_epoch, replay.next().await.unwrap_err()) {
                (1, ReplayError::JournalChain(LogPosition(5)))
                | (
                    2,
                    ReplayError::Position {
                        expected: LogPosition(3),
                        actual: LogPosition(5),
                    },
                ) => {}
                (_, err) => panic!("unexpected replay error {err:?}"),
            }
            assert_eq!(replay.last_point(), anchor);
        }
    }
}

#[tokio::test]
async fn resumes_bounded_checkpoint_work_for_a_single_catalog_slot() {
    const CHECKPOINTS: u64 = 24;
    let store = MemoryObjectStore::default();
    let newest =
        checkpoint_history_through(&store, recovery_head(Some(LogPosition(3))), CHECKPOINTS).await;
    let (head, token) = load_head(&store, PARTITION).await.unwrap();
    let activated = head.next_activate_at(100, Some(LogPosition(100))).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &activated).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let oldest = ObjectPath::parse(format!(
        "gen-{GENERATION}/partitions/{PARTITION}/history/e-000000000001.json"
    ))
    .unwrap();
    let saved = store.get(&oldest, None).await.unwrap().bytes;
    store.delete(&oldest).await.unwrap();
    let landed = land(&store, 1, &[(activated.epoch, journal_frame(1, 0))]).await;
    let mut replay = CatalogReplay::open(
        &store,
        PARTITION,
        CLASS,
        &catalog(&landed),
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::HistoryPending { sequence: 1 }
    ));
    // The resumed lookup must make progress past pages it has already visited.
    store.delete(&newest).await.unwrap();
    for _ in 0..2 {
        assert!(matches!(
            replay.next().await.unwrap(),
            ReplayStep::HistoryPending { sequence: 1 }
        ));
        assert_eq!(replay.last_point(), LogPoint::default());
    }
    assert!(matches!(
        replay.next().await,
        Err(ReplayError::Archive(ArchiveReadError::Coordination(CoordError::Store(
            StoreError::NotFound(path)
        )))) if path == oldest
    ));
    store.put(&oldest, saved, PutMode::Create).await.unwrap();
    expect_entry(&mut replay, 1).await;
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::SegmentEnd { sequence: 1 }
    ));
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::CatalogEnd
    ));
}

#[tokio::test]
async fn prioritizes_recovered_activation_conflicts_over_a_position_gap() {
    for checkpointed in [false, true] {
        for frame in [write_frame(4, 1, 1), barrier_frame(4, 2, 1)] {
            rejects_recovered_activation_conflict(
                checkpointed,
                point(2),
                LogPosition(4),
                &[frame, barrier_frame(5, 3, 2)],
            )
            .await;
        }
    }
}

#[tokio::test]
async fn reports_position_gap_when_a_recovered_write_could_follow_the_missing_barrier() {
    let store = MemoryObjectStore::default();
    create_head(&store, &recovery_head(Some(LogPosition(3))))
        .await
        .unwrap();
    let landed = land(&store, 1, &[(Epoch(3), write_frame(4, 2, 2))]).await;
    let anchor = point(2);
    let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), anchor)
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            replay.next().await,
            Err(ReplayError::Position {
                expected: LogPosition(3),
                actual: LogPosition(4),
            })
        ));
        assert_eq!(replay.last_point(), anchor);
    }
}

#[tokio::test]
async fn replays_recovered_barriers_with_matching_or_unrecorded_positions() {
    for epoch_two_activation in [Some(LogPosition(3)), None] {
        let store = MemoryObjectStore::default();
        create_head(&store, &recovery_head(epoch_two_activation))
            .await
            .unwrap();
        let landed = land(
            &store,
            1,
            &[
                (Epoch(3), write_frame(2, 1, 1)),
                (Epoch(3), barrier_frame(3, 2, 1)),
                (Epoch(3), write_frame(4, 2, 2)),
                (Epoch(3), barrier_frame(5, 3, 2)),
            ],
        )
        .await;
        let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), point(1))
            .await
            .unwrap();
        for (position, epoch) in [(2, 1), (3, 2), (4, 2), (5, 3)] {
            let ReplayStep::Entry(entry) = replay.next().await.unwrap() else {
                panic!("expected entry at {position}");
            };
            assert_eq!(entry.position, LogPosition(position));
            assert_eq!(entry.epoch, Epoch(epoch));
        }
    }
}

#[tokio::test]
async fn reports_uploader_activation_conflicts_at_the_offending_position() {
    let store = MemoryObjectStore::default();
    create_head(&store, &recovery_head(Some(LogPosition(3))))
        .await
        .unwrap();
    let anchor = LogPoint {
        position: LogPosition(4),
        epoch: Epoch(2),
    };
    let (receipt, _) = segment(1, &[(Epoch(3), barrier_frame(5, 3, 2))]);
    let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&receipt), anchor)
        .await
        .unwrap();
    for (position, frame) in [
        (5, write_frame(5, 2, 2)),
        (5, write_frame(5, 3, 3)),
        (6, write_frame(6, 2, 2)),
    ] {
        land(&store, 1, &[(Epoch(3), frame)]).await;
        for _ in 0..2 {
            assert!(matches!(
                replay.next().await,
                Err(ReplayError::JournalChain(found)) if found == LogPosition(position)
            ));
            assert_eq!(replay.last_point(), anchor);
        }
        store.delete(&receipt.path).await.unwrap();
    }
    land(&store, 1, &[(Epoch(3), barrier_frame(5, 3, 2))]).await;
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::Entry(entry) if entry.position == LogPosition(5) && entry.epoch == Epoch(3)
    ));
}

#[tokio::test]
async fn rejects_non_increasing_inline_activation_positions_at_open() {
    for position in [3, 5] {
        let store = MemoryObjectStore::default();
        let mut head = recovery_head(Some(LogPosition(5)));
        head.owner_history.get_mut(&3).unwrap().first_position = Some(LogPosition(position));
        create_head(&store, &head).await.unwrap();
        let landed = land(&store, 1, &[(Epoch(1), write_frame(3, 1, 1))]).await;
        assert!(matches!(
            CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), point(2)).await,
            Err(ReplayError::Archive(ArchiveReadError::Coordination(
                CoordError::Codec(_)
            )))
        ));
    }
}

#[tokio::test]
async fn rejects_non_increasing_checkpoint_activations_without_advancing() {
    for checkpoint_epoch in [2, 3] {
        let store = MemoryObjectStore::default();
        let mut head = recovery_head(Some(LogPosition(5)));
        head.owner_history.get_mut(&3).unwrap().first_position = Some(LogPosition(3));
        checkpoint_history_through(&store, head, checkpoint_epoch).await;
        let landed = land(&store, 1, &[(Epoch(1), write_frame(3, 1, 1))]).await;
        let anchor = point(2);
        let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), anchor)
            .await
            .unwrap();
        for _ in 0..2 {
            assert!(matches!(
                replay.next().await,
                Err(ReplayError::Archive(ArchiveReadError::Coordination(
                    CoordError::Codec(_)
                )))
            ));
            assert_eq!(replay.last_point(), anchor);
        }
    }
}
