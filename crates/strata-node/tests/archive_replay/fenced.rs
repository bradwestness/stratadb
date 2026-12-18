use std::sync::Arc;

use strata_node::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, FenceRetention, FenceStep, FencedReplay,
    FencedReplayError, FencedReplayStep, TakeoverSnapshot, publish_catalog,
};
use strata_node::coord::{
    ArchiveFenceRef, HeadCasOutcome, cas_update_head, head_path, load_head, place_archive_fence,
};

use super::*;

fn incarnation() -> ArchiveIncarnation {
    ArchiveIncarnation {
        node_id: NODE.into(),
        node_epoch: NODE_EPOCH,
    }
}

fn cursor(store: &MemoryObjectStore) -> ArchiveFenceCursor<'_, MemoryObjectStore> {
    ArchiveFenceCursor::new(
        PARTITION,
        GENERATION,
        CLASS,
        incarnation(),
        Epoch(2),
        60_000,
        &FenceRetention::Protected(store),
    )
    .unwrap()
}

async fn seal(store: &MemoryObjectStore, slots: u64) -> ArchiveFenceCursor<'_, MemoryObjectStore> {
    let mut cursor = cursor(store);
    for sequence in 1..=slots {
        assert_eq!(
            cursor.next().await.unwrap(),
            FenceStep::Occupied { sequence }
        );
    }
    assert!(
        matches!(cursor.next().await.unwrap(), FenceStep::Sealed { fence, .. } if fence.sequence == slots + 1)
    );
    cursor
}

async fn next_entry_or_end(
    replay: &mut FencedReplay<'_, MemoryObjectStore>,
) -> Result<FencedReplayStep, FencedReplayError> {
    for _ in 0..16 {
        let step = replay.next().await?;
        if !matches!(step, FencedReplayStep::Continue) {
            return Ok(step);
        }
    }
    panic!("expected an entry or terminal fence");
}

#[tokio::test]
async fn a_seal_from_another_store_cannot_authorize_replay() {
    let authoritative = store().await;
    let other = store().await;
    let initial = load_head(&authoritative, PARTITION).await.unwrap();
    assert_eq!(initial, load_head(&other, PARTITION).await.unwrap());
    let snapshot = TakeoverSnapshot::load(&authoritative, PARTITION)
        .await
        .unwrap();
    for store in [&authoritative, &other] {
        land(store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    }
    land(&authoritative, 2, &[(Epoch(1), journal_frame(2, 1))]).await;
    let foreign_seal = seal(&other, 1).await;

    assert!(matches!(
        FencedReplay::open(&foreign_seal, &snapshot, CLASS, &incarnation(), point(1)).await,
        Err(FencedReplayError::StoreMismatch)
    ));

    let local_seal = seal(&authoritative, 2).await;
    let mut replay = FencedReplay::open(&local_seal, &snapshot, CLASS, &incarnation(), point(1))
        .await
        .unwrap();
    assert!(matches!(
        next_entry_or_end(&mut replay).await.unwrap(),
        FencedReplayStep::Entry(entry) if entry.position == LogPosition(2)
    ));
    assert!(matches!(
        next_entry_or_end(&mut replay).await.unwrap(),
        FencedReplayStep::Complete { through } if through == point(2)
    ));
    let fence = ArchiveFenceRef {
        survivor_node: NODE.into(),
        next_seq: 3,
    };
    let successor = snapshot
        .head()
        .next_takeover_with_node_epoch("node-b", NODE_EPOCH + 1, 3, Some(fence))
        .unwrap();
    assert!(matches!(
        snapshot.commit_takeover(&successor).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    assert_eq!(
        load_head(&authoritative, PARTITION).await.unwrap().0,
        successor
    );
    assert_eq!(load_head(&other, PARTITION).await.unwrap(), initial);
}

#[tokio::test]
async fn staging_a_candidate_releases_the_segment_after_its_boundary() {
    let store = store().await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let (receipt, body) = segment(
        2,
        &[
            (Epoch(1), journal_frame(2, 1)),
            (Epoch(1), journal_frame(3, 1)),
        ],
    );
    let backing = Arc::<[u8]>::from(body.as_ref());
    let segment_owner = Arc::downgrade(&backing);
    store
        .put(&receipt.path, Bytes::from_owner(backing), PutMode::Create)
        .await
        .unwrap();
    let cursor = seal(&store, 2).await;
    let mut replay = FencedReplay::open(&cursor, &snapshot, CLASS, &incarnation(), point(1))
        .await
        .unwrap();
    let FencedReplayStep::Entry(first) = next_entry_or_end(&mut replay).await.unwrap() else {
        panic!("expected a recovery candidate");
    };
    // The memory store retains the same allocation it returns on reads.
    store.delete(&receipt.path).await.unwrap();
    assert!(segment_owner.upgrade().is_some());
    let FencedReplayStep::Entry(second) = replay.next().await.unwrap() else {
        panic!("expected the second recovery candidate");
    };
    assert!(matches!(
        replay.next().await.unwrap(),
        FencedReplayStep::Continue
    ));
    assert!(segment_owner.upgrade().is_none());
    for (position, staged) in [(2, first), (3, second)] {
        let (_, expected) =
            strata_node::repl::stle_to_log_entry(&journal_frame(position, 1)).unwrap();
        assert_eq!(staged, expected);
    }
}

#[tokio::test]
async fn replays_unpublished_slots_through_the_exact_fence() {
    let store = store().await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let first = land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let mut builder = CatalogBuilder::new(GENERATION, NODE, NODE_EPOCH, 60_000).unwrap();
    builder.record(&first).unwrap();
    let catalog = builder.finish(&ArchiveProgress::new(GENERATION)).unwrap();
    publish_catalog(&store, GENERATION, &catalog).await.unwrap();
    land(
        &store,
        2,
        &[
            (Epoch(1), journal_frame(2, 1)),
            (Epoch(1), journal_frame(3, 1)),
        ],
    )
    .await;
    land(&store, 4, &[(Epoch(1), journal_frame(4, 1))]).await;
    let cursor = seal(&store, 2).await;

    let mut replay = FencedReplay::open(&cursor, &snapshot, CLASS, &incarnation(), point(1))
        .await
        .unwrap();
    for position in [2, 3] {
        assert!(matches!(
            next_entry_or_end(&mut replay).await.unwrap(),
            FencedReplayStep::Entry(entry) if entry.position == LogPosition(position)
        ));
    }
    for _ in 0..2 {
        assert!(
            matches!(next_entry_or_end(&mut replay).await.unwrap(), FencedReplayStep::Complete { through, .. } if through == point(3))
        );
    }
}

#[tokio::test]
async fn a_missing_slot_before_a_known_fence_keeps_replay_incomplete() {
    let store = store().await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let old = land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let cursor = seal(&store, 1).await;
    let saved = store.get(&old.path, None).await.unwrap().bytes;
    store.delete(&old.path).await.unwrap();

    let mut replay = FencedReplay::open(
        &cursor,
        &snapshot,
        CLASS,
        &incarnation(),
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        replay.next().await,
        Err(FencedReplayError::MissingSlot { sequence: 1 })
    ));
    store.put(&old.path, saved, PutMode::Create).await.unwrap();
    assert!(
        matches!(replay.next().await.unwrap(), FencedReplayStep::Entry(entry) if entry.position == LogPosition(1))
    );
    assert!(
        matches!(next_entry_or_end(&mut replay).await.unwrap(), FencedReplayStep::Complete { through, .. } if through == point(1))
    );
}

#[tokio::test]
async fn replacing_the_terminal_fence_with_data_never_yields_an_entry() {
    let store = store().await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let cursor = seal(&store, 1).await;
    let terminal = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, 2).unwrap();
    store.delete(&terminal).await.unwrap();
    let mut replay = FencedReplay::open(&cursor, &snapshot, CLASS, &incarnation(), point(1))
        .await
        .unwrap();
    assert!(matches!(
        next_entry_or_end(&mut replay).await,
        Err(FencedReplayError::MissingSlot { sequence: 2 })
    ));
    land(&store, 2, &[(Epoch(1), journal_frame(2, 1))]).await;
    assert!(matches!(
        next_entry_or_end(&mut replay).await,
        Err(FencedReplayError::FenceMismatch { sequence: 2 })
    ));
}

#[tokio::test]
async fn opening_requires_a_completed_seal_for_the_same_physical_stream() {
    let store = store().await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let unsealed = cursor(&store);
    assert!(matches!(
        FencedReplay::open(
            &unsealed,
            &snapshot,
            CLASS,
            &incarnation(),
            LogPoint::default()
        )
        .await,
        Err(FencedReplayError::Unsealed)
    ));
    let sealed = seal(&store, 0).await;
    let other_head = PartitionHead {
        partition_id: "p0".into(),
        ..snapshot.head().clone()
    };
    let other_generation = PartitionHead {
        generation: GENERATION + 1,
        ..snapshot.head().clone()
    };
    let other_node = ArchiveIncarnation {
        node_id: "node-b".into(),
        ..incarnation()
    };
    create_head(&store, &other_head).await.unwrap();
    let other_partition = TakeoverSnapshot::load(&store, "p0").await.unwrap();
    store.delete(&head_path(PARTITION).unwrap()).await.unwrap();
    create_head(&store, &other_generation).await.unwrap();
    let newer = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    for (selection, class, selected_incarnation) in [
        (&other_partition, CLASS, incarnation()),
        (&newer, CLASS, incarnation()),
        (&snapshot, RetentionClass::Hot, incarnation()),
        (&snapshot, CLASS, other_node),
    ] {
        assert!(matches!(
            FencedReplay::open(
                &sealed,
                selection,
                class,
                &selected_incarnation,
                LogPoint::default(),
            )
            .await,
            Err(FencedReplayError::StreamMismatch)
        ));
    }
}

#[tokio::test]
async fn a_generation_change_during_replay_prevents_completion() {
    let store = store().await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let cursor = seal(&store, 1).await;
    let mut replay = FencedReplay::open(
        &cursor,
        &snapshot,
        CLASS,
        &incarnation(),
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        replay.next().await.unwrap(),
        FencedReplayStep::Entry(_)
    ));

    store.delete(&head_path(PARTITION).unwrap()).await.unwrap();
    let replacement = PartitionHead {
        generation: GENERATION + 1,
        ..initial_head()
    };
    create_head(&store, &replacement).await.unwrap();
    assert!(matches!(
        next_entry_or_end(&mut replay).await,
        Err(FencedReplayError::GenerationChanged)
    ));
}

#[tokio::test]
async fn a_fresh_selection_rejects_a_seal_for_the_same_nodes_older_incarnation() {
    let store = store().await;
    let (head, token) = load_head(&store, PARTITION).await.unwrap();
    land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let old_seal = seal(&store, 1).await;

    let restarted = head
        .next_shrink_degraded_with_node_epoch(NODE, NODE_EPOCH + 1, 3)
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &restarted).await.unwrap()
    else {
        panic!("expected restarted owner to claim the head");
    };
    let activated = head.next_activate_at(4, Some(LogPosition(2))).unwrap();
    let HeadCasOutcome::Committed { head, .. } =
        cas_update_head(&store, &token, &activated).await.unwrap()
    else {
        panic!("expected restarted owner to activate");
    };
    assert_eq!(head.generation, GENERATION);
    let selected = ArchiveIncarnation {
        node_id: head.owner.clone(),
        node_epoch: head.owner_node_epoch,
    };
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();

    assert!(matches!(
        FencedReplay::open(&old_seal, &snapshot, CLASS, &selected, point(1)).await,
        Err(FencedReplayError::StreamMismatch)
    ));
}

#[tokio::test]
async fn a_same_generation_takeover_between_sealing_and_opening_rejects_the_old_snapshot() {
    let store = MemoryObjectStore::default();
    let selected_head = initial_head();
    let selected_token = create_head(&store, &selected_head).await.unwrap();
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let cursor = seal(&store, 1).await;

    let fence = ArchiveFenceRef {
        survivor_node: NODE.into(),
        next_seq: 2,
    };
    let successor = selected_head
        .next_takeover_with_node_epoch("node-b", NODE_EPOCH + 1, 3, Some(fence.clone()))
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &selected_token, &successor)
            .await
            .unwrap()
    else {
        panic!("expected takeover to commit");
    };
    place_archive_fence(&store, PARTITION, &fence, &head.owner, head.epoch)
        .await
        .unwrap();
    let activated = head.next_activate_at(4, Some(LogPosition(2))).unwrap();
    let HeadCasOutcome::Committed {
        head: current_head, ..
    } = cas_update_head(&store, &token, &activated).await.unwrap()
    else {
        panic!("expected successor activation to commit");
    };
    assert_eq!(current_head.generation, GENERATION);

    assert!(matches!(
        FencedReplay::open(&cursor, &snapshot, CLASS, &incarnation(), point(1)).await,
        Err(FencedReplayError::HeadChanged)
    ));
}

#[tokio::test]
async fn activating_a_skipped_barrier_prevents_completion_until_reopened() {
    let store = MemoryObjectStore::default();
    let mut head =
        PartitionHead::initial(PARTITION, NODE, BTreeSet::from([NODE.into()]), 1).unwrap();
    head.generation = GENERATION;
    head.owner_node_epoch = NODE_EPOCH;
    head.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), NODE, NODE_EPOCH),
    );
    let token = create_head(&store, &head).await.unwrap();
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    let cursor = seal(&store, 1).await;
    let anchor = LogPoint::default();
    let mut replay = FencedReplay::open(&cursor, &snapshot, CLASS, &incarnation(), anchor)
        .await
        .unwrap();
    assert!(matches!(
        replay.next().await.unwrap(),
        FencedReplayStep::Continue
    ));

    let activated = head.next_activate_at(2, Some(LogPosition(1))).unwrap();
    assert_eq!(activated.generation, head.generation);
    let HeadCasOutcome::Committed { .. } =
        cas_update_head(&store, &token, &activated).await.unwrap()
    else {
        panic!("expected activation to commit");
    };
    for _ in 0..2 {
        assert!(matches!(
            replay.next().await,
            Err(FencedReplayError::HeadChanged)
        ));
    }

    let refreshed = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut reopened = FencedReplay::open(&cursor, &refreshed, CLASS, &incarnation(), anchor)
        .await
        .unwrap();
    assert!(matches!(
        reopened.next().await.unwrap(),
        FencedReplayStep::Entry(entry) if entry.position == LogPosition(1) && entry.epoch == Epoch(1)
    ));
    assert!(matches!(
        next_entry_or_end(&mut reopened).await.unwrap(),
        FencedReplayStep::Complete { through } if through == point(1)
    ));
}
