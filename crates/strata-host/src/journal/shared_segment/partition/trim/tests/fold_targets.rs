use crate::journal::shared_format::{ControlKind, ControlRecord};

use super::*;

#[tokio::test]
async fn discovers_the_oldest_cut_before_later_entries_are_applied() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let left = pool.partition(7).await.unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();

    let applied = BTreeMap::from([(7, point(1)), (9, point(1))]);
    let OldestFoldTargets::Ready(targets) =
        trimmer.oldest_fold_targets(applied.clone()).await.unwrap()
    else {
        panic!("the exact oldest cut should be available for folding");
    };
    assert_eq!(targets.sealed_through(), FIRST);
    assert_eq!(targets.partitions()[&7].point, point(1));
    assert_eq!(targets.partitions()[&7].checkpoint, Some(CHECKPOINT));
    assert_eq!(targets.partitions()[&9].point, point(1));
    assert!(trimmer.plan_oldest_trim(applied).await.unwrap().is_none());
    assert!(segment_path(dir.path(), FIRST).exists());
    assert!(segment_path(dir.path(), SECOND).exists());
    assert_view(
        &left,
        LogPoint::default(),
        None,
        &[entry(1, b"sealed"), entry(2, b"sealed")],
    )
    .await;
    assert_view(&right, LogPoint::default(), None, &[entry(1, b"sealed")]).await;
}

#[tokio::test]
async fn distinguishes_an_unsealed_journal_from_an_uncovered_oldest_cut() {
    let empty = TempDir::new().unwrap();
    let journals = PartitionJournals::open(empty.path(), JournalConfig::default()).unwrap();
    assert_eq!(
        journals
            .trimmer()
            .oldest_fold_targets(BTreeMap::new())
            .await
            .unwrap(),
        OldestFoldTargets::NoSealedSegment
    );

    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let trimmer = pool.trimmer();
    let only_left_is_applied = BTreeMap::from([(7, point(2))]);
    assert_eq!(
        trimmer
            .oldest_fold_targets(only_left_is_applied)
            .await
            .unwrap(),
        OldestFoldTargets::Pending
    );
    assert!(segment_path(dir.path(), FIRST).exists());
}

#[tokio::test]
async fn carries_an_earlier_cut_when_the_oldest_segment_advances() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, first) = first_cut(&trimmer, &right).await;
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, first).await.unwrap(),
        Some(FIRST)
    );

    let OldestFoldTargets::Ready(targets) = trimmer
        .oldest_fold_targets(BTreeMap::from([(7, point(2))]))
        .await
        .unwrap()
    else {
        panic!("the next cut should only need an applied point for its touched partition");
    };
    assert_eq!(targets.sealed_through(), SECOND);
    assert_eq!(targets.partitions()[&7].point, point(2));
    assert_eq!(targets.partitions()[&9].point, point(1));
    assert_eq!(
        targets.replay_context(9),
        Some(&Bytes::from_static(b"right"))
    );
}

#[tokio::test]
async fn uses_the_logical_end_after_an_in_segment_truncate() {
    for target in [point(1), LogPoint::default()] {
        check_in_segment_truncate(target).await;
    }
}

async fn check_in_segment_truncate(target: LogPoint) {
    let dir = TempDir::new().unwrap();
    let truncate = SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Truncate,
        partition_id: 7,
        epoch: Epoch(1),
        point: target,
    });
    write_sealed_segment(
        dir.path(),
        FIRST,
        [record(7, 1), record(7, 2), truncate],
        LIMIT,
    )
    .unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    journal
        .save_replica_meta(
            7,
            &ReplicaMeta {
                promised_epoch: Epoch(1),
                ..ReplicaMeta::default()
            },
        )
        .unwrap();
    drop(journal);
    let pool = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let trimmer = pool.trimmer();
    let applied = BTreeMap::from([(7, target)]);
    let OldestFoldTargets::Ready(targets) = trimmer.oldest_fold_targets(applied).await.unwrap()
    else {
        panic!("a truncated entry above the logical end must not block folding");
    };
    assert_eq!(targets.partitions()[&7].point, target);
    assert!(
        trimmer
            .plan_oldest_trim(BTreeMap::from([(7, point(2))]))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn does_not_offer_a_fold_point_replaced_by_a_retained_control() {
    for replace_with_reset in [false, true] {
        let dir = TempDir::new().unwrap();
        let config = prepare(&dir);
        let pool = PartitionJournals::open(dir.path(), config).unwrap();
        let right = pool.partition(9).await.unwrap();
        let base = LogPoint::default();
        let after = entry(1, b"replaced");
        if replace_with_reset {
            right.reset(base).await.unwrap();
            right.append(None, &[after]).await.unwrap();
        } else {
            right.append(Some(base.position), &[after]).await.unwrap();
        }

        let applied = BTreeMap::from([(7, point(2)), (9, point(1))]);
        assert_eq!(
            pool.trimmer().oldest_fold_targets(applied).await.unwrap(),
            OldestFoldTargets::Pending
        );
        assert!(segment_path(dir.path(), FIRST).exists());
    }
}

#[tokio::test]
async fn a_touched_point_that_matches_the_prior_cut_must_still_survive() {
    let dir = TempDir::new().unwrap();
    let checkpoint = SegmentRecord::Checkpoint(CheckpointRecord {
        partition_id: 9,
        checkpoint: CHECKPOINT,
    });
    let config = prepare_with_second(&dir, [record(7, 2), checkpoint]);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, first) = first_cut(&trimmer, &right).await;
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, first).await.unwrap(),
        Some(FIRST)
    );
    let applied = BTreeMap::from([(7, point(2)), (9, point(2))]);
    assert!(matches!(
        trimmer.oldest_fold_targets(applied.clone()).await.unwrap(),
        OldestFoldTargets::Ready(_)
    ));

    right.reset(point(1)).await.unwrap();
    right
        .append(None, &[entry(2, b"after reset")])
        .await
        .unwrap();
    assert_eq!(
        trimmer.oldest_fold_targets(applied).await.unwrap(),
        OldestFoldTargets::Pending
    );
}

#[tokio::test]
async fn rejects_a_sealed_file_removed_after_fold_verification() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let trimmer = pool.trimmer();
    let oldest = segment_path(dir.path(), FIRST);
    let applied = BTreeMap::from([(7, point(2)), (9, point(1))]);
    let result = trimmer
        .verify(
            applied,
            move |snapshot, applied, check| {
                let targets = snapshot.fold_targets(applied, check)?;
                assert!(targets.is_some());
                std::fs::remove_file(oldest).unwrap();
                Ok(targets)
            },
            PartitionWriter::finish_fold_targets,
        )
        .await;
    assert!(result.is_err());
}
