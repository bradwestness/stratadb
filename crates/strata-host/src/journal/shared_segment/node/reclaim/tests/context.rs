use bytes::Bytes;
use strata_node::repl::ReplicaState;
use strata_substrate::LogReplayBase;

use crate::journal::segment_names::BASES_FILE;

use super::*;

#[tokio::test]
async fn replay_reads_confirmed_context_and_clears_it_on_a_reset_to_the_same_point() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
    write_sealed_segment(dir.path(), SECOND, [entry(7, 2, 2, 1)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    let sealed_base = point(1, 1);
    let frontier = BTreeMap::from([(7, point(2, 2))]);
    let mut plan = journal
        .plan_oldest_trim_with_context(&frontier)
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, sealed_base, b"replay context")
        .unwrap();
    assert_eq!(
        journal
            .reclaim_oldest_with_context(&frontier, &plan)
            .unwrap(),
        Some(FIRST)
    );
    drop(journal);

    let config = JournalConfig {
        max_segment_bytes: LIMIT,
        ..JournalConfig::default()
    };
    let journals = PartitionJournals::open(dir.path(), config).unwrap();
    let log = journals.partition(7).await.unwrap();
    let base = LogReplayBase {
        point: sealed_base,
        context: Some(Bytes::from_static(b"replay context")),
    };
    let page = log.read_replay_view(LogPosition(1), 1).await.unwrap();
    assert_eq!(page.base.as_ref(), Some(&base));
    assert_eq!(page.entries[0].position, LogPosition(2));
    let empty = log.read_replay_view(LogPosition(3), 1).await.unwrap();
    assert_eq!(empty.base.as_ref(), Some(&base));
    assert_eq!(empty.entries, []);
    let replica = ReplicaState::open("p7", &log).await.unwrap();
    assert_eq!(replica.replay_base_with_context().await, Some(base));

    log.reset(sealed_base).await.unwrap();
    let cleared = Some(LogReplayBase {
        point: sealed_base,
        context: None,
    });
    let after = log.read_replay_view(LogPosition(1), 1).await.unwrap();
    assert_eq!(after.base, cleared);
    assert_eq!(after.entries, []);
    drop(log);
    drop(journals);
    let journals = PartitionJournals::open(dir.path(), config).unwrap();
    let log = journals.partition(7).await.unwrap();
    let replica = ReplicaState::open("p7", &log).await.unwrap();
    assert_eq!(replica.replay_base_with_context().await, cleared);
}

#[test]
fn confirmed_cut_restores_context_after_interrupted_unlink_and_carries_idle_slots() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(
        dir.path(),
        FIRST,
        [entry(7, 1, 1, 0), entry(9, 1, 1, 0)],
        LIMIT,
    )
    .unwrap();
    write_sealed_segment(dir.path(), SECOND, [entry(7, 2, 1, 1)], LIMIT).unwrap();
    write_sealed_segment(
        dir.path(),
        THIRD,
        [entry(7, 3, 2, 1), entry(9, 2, 2, 1)],
        LIMIT,
    )
    .unwrap();
    let frontiers = BTreeMap::from([(7, point(3, 2)), (9, point(2, 2))]);
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    promise(&mut journal, 9);

    let mut plan = journal
        .plan_oldest_trim_with_context(&frontiers)
        .unwrap()
        .unwrap();
    let first = Bytes::from_static(b"first");
    let idle = Bytes::from_static(b"idle");
    assert!(plan.set_replay_context(7, point(2, 1), &first).is_err());
    plan.set_replay_context(7, point(1, 1), &first).unwrap();
    assert_eq!(
        journal
            .reclaim_oldest_with_context(&frontiers, &plan)
            .unwrap(),
        None
    );
    assert!(segment_path(dir.path(), FIRST).is_file());
    assert_eq!(journal.load_trimmed_replay_context(7).unwrap(), None);
    plan.set_replay_context(9, point(1, 1), &idle).unwrap();
    assert!(journal.save_bases(plan.bases().clone()).is_err());

    let error = journal.reclaim_with(&frontiers, Some(&plan), |_, _| {
        Err(LogError::Io("interrupted unlink".into()))
    });
    assert!(matches!(error, Err(LogError::Io(message)) if message == "interrupted unlink"));
    drop(journal);
    let mut reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert_context(&reopened, 7, point(1, 1), &first);
    assert_context(&reopened, 9, point(1, 1), &idle);

    let bases_path = dir.path().join(BASES_FILE);
    let committed = fs::read(&bases_path).unwrap();
    assert_eq!(reopened.reclaim_oldest(&frontiers).unwrap(), None);
    assert_eq!(fs::read(&bases_path).unwrap(), committed);
    assert!(segment_path(dir.path(), SECOND).is_file());
    drop(reopened);
    let mut reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_context(&reopened, 7, point(1, 1), &first);
    assert_context(&reopened, 9, point(1, 1), &idle);

    let mut plan = reopened
        .plan_oldest_trim_with_context(&frontiers)
        .unwrap()
        .unwrap();
    assert_eq!(plan.bases().replay_context(7), None);
    assert_eq!(plan.bases().replay_context(9), Some(&idle));
    let second = Bytes::from_static(b"second");
    plan.set_replay_context(7, point(2, 1), &second).unwrap();
    assert_eq!(
        reopened
            .reclaim_oldest_with_context(&frontiers, &plan)
            .unwrap(),
        Some(SECOND)
    );
    drop(reopened);
    let reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_context(&reopened, 7, point(2, 1), &second);
    assert_context(&reopened, 9, point(1, 1), &idle);
}

#[test]
fn first_context_cut_with_zero_bases_requires_context_after_reopen() {
    let dir = TempDir::new().unwrap();
    let reset = point(0, 0);
    let control = SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Reset,
        partition_id: 7,
        point: reset,
        epoch: Epoch(2),
    });
    write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0), control], LIMIT).unwrap();
    write_sealed_segment(dir.path(), SECOND, [entry(7, 1, 2, 0)], LIMIT).unwrap();
    write_sealed_segment(dir.path(), THIRD, [entry(7, 2, 2, 2)], LIMIT).unwrap();
    let frontiers = BTreeMap::from([(7, point(2, 2))]);
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    assert!(journal.load_bases().unwrap().is_none());
    let plan = journal
        .plan_oldest_trim_with_context(&frontiers)
        .unwrap()
        .unwrap();
    assert_eq!(plan.bases().partitions()[&7].point, reset);
    assert_eq!(
        journal
            .reclaim_oldest_with_context(&frontiers, &plan)
            .unwrap(),
        Some(FIRST)
    );
    drop(journal);

    let mut reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(reopened.load_replay_base(7).unwrap().unwrap().point, reset);
    assert_eq!(reopened.load_trimmed_replay_context(7).unwrap(), None);
    let bases_path = dir.path().join(BASES_FILE);
    let committed = fs::read(&bases_path).unwrap();
    assert_eq!(reopened.reclaim_oldest(&frontiers).unwrap(), None);
    assert!(segment_path(dir.path(), SECOND).is_file());
    assert_eq!(fs::read(&bases_path).unwrap(), committed);
    assert_eq!(&committed[..8], b"STNJTRM3");
}

#[test]
fn zero_reset_drops_context_bytes_but_keeps_the_requirement_across_reopen() {
    for reset in [point(0, 0), point(1, 1)] {
        let dir = TempDir::new().unwrap();
        write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
        let control = SegmentRecord::Control(ControlRecord {
            kind: ControlKind::Reset,
            partition_id: 7,
            point: reset,
            epoch: Epoch(2),
        });
        write_sealed_segment(dir.path(), SECOND, [control], LIMIT).unwrap();
        let next = reset.position.0 + 1;
        write_sealed_segment(dir.path(), THIRD, [entry(7, next, 2, reset.epoch.0)], LIMIT).unwrap();
        write_sealed_segment(
            dir.path(),
            THIRD.saturating_add(1),
            [entry(7, next + 1, 2, 2)],
            LIMIT,
        )
        .unwrap();
        let frontiers = BTreeMap::from([(7, point(next + 1, 2))]);
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        promise(&mut journal, 7);
        let mut plan = journal
            .plan_oldest_trim_with_context(&frontiers)
            .unwrap()
            .unwrap();
        let context = Bytes::from_static(b"before reset");
        plan.set_replay_context(7, point(1, 1), &context).unwrap();
        assert_eq!(
            journal
                .reclaim_oldest_with_context(&frontiers, &plan)
                .unwrap(),
            Some(FIRST)
        );

        let expected = (reset.position.0 == 0).then_some(SECOND);
        assert_eq!(journal.reclaim_oldest(&frontiers).unwrap(), expected);
        assert_eq!(
            segment_path(dir.path(), SECOND).is_file(),
            expected.is_none()
        );
        drop(journal);
        let mut reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
        if expected.is_some() {
            assert_eq!(reopened.load_replay_base(7).unwrap().unwrap().point, reset);
            assert_eq!(reopened.load_trimmed_replay_context(7).unwrap(), None);
            let mut plan = reopened
                .plan_oldest_trim_with_context(&frontiers)
                .unwrap()
                .unwrap();
            let new_point = point(1, 2);
            assert_eq!(plan.bases().partitions()[&7].point, new_point);
            let bases_path = dir.path().join(BASES_FILE);
            let committed = fs::read(&bases_path).unwrap();
            assert_eq!(reopened.reclaim_oldest(&frontiers).unwrap(), None);
            assert!(segment_path(dir.path(), THIRD).is_file());
            assert_eq!(fs::read(&bases_path).unwrap(), committed);

            let context = Bytes::from_static(b"after reset");
            plan.set_replay_context(7, new_point, &context).unwrap();
            assert_eq!(
                reopened
                    .reclaim_oldest_with_context(&frontiers, &plan)
                    .unwrap(),
                Some(THIRD)
            );
            drop(reopened);
            let reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
            assert_context(&reopened, 7, new_point, &context);
        } else {
            assert_context(&reopened, 7, point(1, 1), &context);
        }
    }
}

#[test]
fn a_plan_from_a_closed_handle_cannot_authorize_the_same_numeric_cut() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
    write_sealed_segment(dir.path(), SECOND, [entry(7, 2, 2, 1)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    let frontier = BTreeMap::from([(7, point(2, 2))]);
    let mut plan = journal
        .plan_oldest_trim_with_context(&frontier)
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, point(1, 1), b"context").unwrap();
    drop(journal);

    let mut reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(
        reopened
            .reclaim_oldest_with_context(&frontier, &plan)
            .unwrap(),
        None
    );
    assert!(segment_path(dir.path(), FIRST).is_file());
    assert_eq!(reopened.load_trimmed_replay_context(7).unwrap(), None);
}

fn assert_context(journal: &NodeJournal, slot: u64, point: LogPoint, expected: &Bytes) {
    let (base, context) = journal.load_trimmed_replay_context(slot).unwrap().unwrap();
    assert_eq!(base.point, point);
    assert_eq!(context, expected);
}
