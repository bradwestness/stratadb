mod context;
mod standalone;

use std::fs::File;

use strata_node::repl::LogRecord;
use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPosition, LogRecoveryCheckpoint, ReplicaMeta,
};
use tempfile::TempDir;

use crate::journal::JournalConfig;
use crate::journal::segment_names::{active_name, confirmed_end_name};
use crate::journal::shared_format::{CheckpointRecord, ControlKind, ControlRecord};
use crate::journal::shared_segment::{
    ActiveSegment, JournalEntry, PartitionJournals, SealedSegment, SegmentRecord,
    seal_active_segment, write_sealed_segment,
};

use super::*;

const FIRST: NonZeroU64 = NonZeroU64::MIN;
const SECOND: NonZeroU64 = FIRST.saturating_add(1);
const THIRD: NonZeroU64 = SECOND.saturating_add(1);
const LIMIT: u64 = 4096;

fn point(position: u64, epoch: u64) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch: Epoch(epoch),
    }
}

fn entry(partition: u64, position: u64, epoch: u64, previous: u64) -> SegmentRecord {
    let epoch = Epoch(epoch);
    SegmentRecord::Entry(JournalEntry {
        partition_id: partition,
        prev_epoch: Epoch(previous),
        entry: LogEntry {
            position: LogPosition(position),
            epoch,
            payload: LogRecord::Barrier { epoch }.encode().unwrap(),
        },
    })
}

fn promise(journal: &mut NodeJournal, slot: u64) {
    journal
        .save_replica_meta(
            slot,
            &ReplicaMeta {
                promised_epoch: Epoch(2),
                ..ReplicaMeta::default()
            },
        )
        .unwrap();
}

#[tokio::test]
async fn successive_cuts_recover_bases_and_checkpoints_for_idle_partitions() {
    let dir = TempDir::new().unwrap();
    let checkpoint = LogRecoveryCheckpoint {
        point: point(1, 1),
        digest: [42; 32],
    };
    write_sealed_segment(
        dir.path(),
        FIRST,
        [
            entry(7, 1, 1, 0),
            entry(9, 1, 1, 0),
            SegmentRecord::Checkpoint(CheckpointRecord {
                partition_id: 7,
                checkpoint,
            }),
        ],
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
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    for slot in [7, 9] {
        promise(&mut journal, slot);
    }
    let frontiers = BTreeMap::from([(7, point(3, 2)), (9, point(2, 2))]);
    let advisory = journal.plan_oldest_trim(&frontiers).unwrap().unwrap();
    journal.save_bases(advisory).unwrap();
    assert_eq!(journal.load_replay_base(7).unwrap(), None);

    assert_eq!(journal.reclaim_oldest(&frontiers).unwrap(), Some(FIRST));
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert!(segment_path(dir.path(), SECOND).is_file());
    let advisory = journal.plan_oldest_trim(&frontiers).unwrap().unwrap();
    assert!(journal.save_bases(advisory).is_err());
    assert_eq!(journal.reclaim_oldest(&frontiers).unwrap(), Some(SECOND));
    assert!(!segment_path(dir.path(), SECOND).exists());
    assert!(segment_path(dir.path(), THIRD).is_file());
    assert_eq!(journal.reclaim_oldest(&frontiers).unwrap(), None);
    drop(journal);

    let pool = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let first = pool.partition(7).await.unwrap();
    let other = pool.partition(9).await.unwrap();
    let page = first.read_for_replay(LogPosition(1), 8).await.unwrap();
    assert_eq!(page.base, Some(point(2, 1)));
    assert_eq!(page.entries[0].position, LogPosition(3));
    assert_eq!(
        first.load_recovery_checkpoint().await.unwrap(),
        Some(checkpoint)
    );
    let page = other.read_for_replay(LogPosition(1), 8).await.unwrap();
    assert_eq!(page.base, Some(point(1, 1)));
    assert_eq!(page.entries[0].position, LogPosition(2));
}

#[test]
fn failed_unlink_confirmation_recovers_the_committed_cut() {
    for removed in [false, true] {
        let dir = TempDir::new().unwrap();
        write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        promise(&mut journal, 7);
        journal.append(&[entry(7, 2, 2, 1)]).unwrap();
        let frontier = BTreeMap::from([(7, point(2, 2))]);
        let result = journal.reclaim_with(&frontier, None, |locked, sequence| {
            if removed {
                fs::remove_file(segment_path(locked.path(), sequence)).unwrap();
            }
            Err(LogError::Io("injected trim cleanup failure".into()))
        });
        assert!(matches!(result, Err(LogError::Io(message)) if message.contains("cleanup")));
        assert!(journal.check_writable().is_err());
        assert_eq!(segment_path(dir.path(), FIRST).is_file(), !removed);
        drop(journal);

        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        assert!(!segment_path(dir.path(), FIRST).exists());
        let base = journal.load_replay_base(7).unwrap().unwrap();
        assert_eq!(base.point, point(1, 1));
        journal.append(&[entry(7, 3, 2, 2)]).unwrap();
        drop(journal);
        assert!(write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).is_err());
    }
}

#[test]
fn reclamation_requires_retained_replay_and_an_exact_frontier() {
    for crosses_base in [false, true] {
        let dir = TempDir::new().unwrap();
        write_sealed_segment(
            dir.path(),
            FIRST,
            [entry(7, 1, 1, 0), entry(7, 2, 1, 1)],
            LIMIT,
        )
        .unwrap();
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        promise(&mut journal, 7);
        if crosses_base {
            journal
                .append(&[
                    SegmentRecord::Control(ControlRecord {
                        kind: ControlKind::Truncate,
                        partition_id: 7,
                        point: point(1, 1),
                        epoch: Epoch(2),
                    }),
                    entry(7, 2, 2, 1),
                ])
                .unwrap();
        }
        journal
            .append(&[entry(7, 3, 2, if crosses_base { 2 } else { 1 })])
            .unwrap();
        let frontier = BTreeMap::from([(7, point(3, if crosses_base { 2 } else { 1 }))]);
        assert!(journal.plan_oldest_trim(&frontier).unwrap().is_some());
        assert_eq!(journal.reclaim_oldest(&frontier).unwrap(), None);
        assert_eq!(journal.load_bases().unwrap(), None);
        assert!(segment_path(dir.path(), FIRST).exists());
    }
}

#[test]
fn a_trimmed_partition_requires_its_durable_promise_after_restart() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    journal.append(&[entry(7, 2, 2, 1)]).unwrap();
    assert_eq!(
        journal
            .reclaim_oldest(&BTreeMap::from([(7, point(2, 2))]))
            .unwrap(),
        Some(FIRST)
    );
    drop(journal);

    fs::remove_file(dir.path().join("promises/00000000000000000007.bin")).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("replica promise for trimmed partition 7")
    ));
}

#[test]
fn a_trimmed_namespace_fails_closed_if_its_bases_are_missing() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    journal.append(&[entry(7, 2, 2, 1)]).unwrap();
    assert_eq!(
        journal
            .reclaim_oldest(&BTreeMap::from([(7, point(2, 2))]))
            .unwrap(),
        Some(FIRST)
    );
    drop(journal);

    fs::remove_file(dir.path().join("bases.bin")).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("requires its committed base table")
    ));
    assert!(!dir.path().join("bases.bin").exists());
}

#[test]
fn reopen_confirms_the_trim_marker_before_finishing_a_published_cut() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    journal.append(&[entry(7, 2, 2, 1)]).unwrap();
    let frontiers = BTreeMap::from([(7, point(2, 2))]);
    let table = journal.plan_oldest_trim(&frontiers).unwrap().unwrap();
    journal
        .bases
        .save(
            &journal.journal,
            CoveredBases {
                table,
                coverage: Coverage::Committed {
                    suffix_through: SECOND,
                },
            },
        )
        .unwrap();
    drop(journal);
    assert!(segment_path(dir.path(), FIRST).is_file());
    assert!(!dir.path().join("trimmed").exists());

    let reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(
        reopened.load_replay_base(7).unwrap().unwrap().point,
        point(1, 1)
    );
    assert!(dir.path().join("trimmed").is_file());
    assert!(!segment_path(dir.path(), FIRST).exists());
}

#[test]
fn missing_tail_after_a_cut_cannot_be_recreated_as_an_empty_active() {
    for advance_past_cut_watermark in [false, true] {
        let dir = TempDir::new().unwrap();
        write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
        write_sealed_segment(dir.path(), SECOND, [entry(7, 2, 1, 1)], LIMIT).unwrap();
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        promise(&mut journal, 7);
        journal.append(&[entry(7, 3, 2, 1)]).unwrap();
        assert_eq!(
            journal
                .reclaim_oldest(&BTreeMap::from([(7, point(3, 2))]))
                .unwrap(),
            Some(FIRST)
        );
        drop(journal);

        let tail = if advance_past_cut_watermark {
            seal_active_segment(dir.path(), THIRD, LIMIT).unwrap();
            let fourth = THIRD.saturating_add(1);
            let mut active = ActiveSegment::open(dir.path(), fourth, LIMIT).unwrap();
            active.append(&[entry(7, 4, 2, 2)]).unwrap();
            fourth
        } else {
            THIRD
        };
        seal_active_segment(dir.path(), tail, LIMIT).unwrap();
        let path = segment_path(dir.path(), tail);
        fs::remove_file(&path).unwrap();

        assert!(matches!(
            NodeJournal::open(dir.path(), LIMIT),
            Err(LogError::Corrupt(message)) if message.contains("retained suffix is missing")
        ));
        assert!(matches!(
            ActiveSegment::open(dir.path(), tail, LIMIT),
            Err(LogError::Corrupt(message)) if message.contains("retained suffix is missing")
        ));
        assert!(!dir.path().join(active_name(tail)).exists());
        assert!(!dir.path().join(confirmed_end_name(tail)).exists());

        let predecessor_epoch = if advance_past_cut_watermark { 2 } else { 1 };
        write_sealed_segment(
            dir.path(),
            tail,
            [entry(7, tail.get(), 2, predecessor_epoch)],
            LIMIT,
        )
        .unwrap();
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        let mut positions = Vec::new();
        journal
            .visit_partition(7, |record| {
                if let SegmentRecord::Entry(entry) = record {
                    positions.push(entry.entry.position.0);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(positions, (2..=tail.get()).collect::<Vec<_>>());
    }
}

#[test]
fn second_cut_checks_crossing_truncates_against_the_committed_base() {
    for (retained, reset) in [
        (point(1, 1), false),
        (point(0, 0), false),
        (point(1, 2), false),
        (point(0, 0), true),
    ] {
        let dir = TempDir::new().unwrap();
        write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
        write_sealed_segment(dir.path(), SECOND, [entry(7, 2, 1, 1)], LIMIT).unwrap();
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        promise(&mut journal, 7);
        let frontiers = BTreeMap::from([(7, point(3, 2))]);
        journal.append(&[entry(7, 3, 2, 1)]).unwrap();
        assert_eq!(journal.reclaim_oldest(&frontiers).unwrap(), Some(FIRST));

        journal
            .append(&[SegmentRecord::Control(ControlRecord {
                kind: ControlKind::Truncate,
                partition_id: 7,
                point: retained,
                epoch: Epoch(2),
            })])
            .unwrap();
        if retained == point(1, 1) {
            journal
                .append(&[entry(7, 2, 2, 1), entry(7, 3, 2, 2)])
                .unwrap();
        } else if reset {
            journal
                .append(&[SegmentRecord::Control(ControlRecord {
                    kind: ControlKind::Reset,
                    partition_id: 7,
                    point: point(3, 2),
                    epoch: Epoch(2),
                })])
                .unwrap();
        }
        let result = journal.reclaim_oldest(&frontiers);
        if reset {
            assert_eq!(result.unwrap(), Some(SECOND));
        } else if retained == point(1, 1) {
            assert_eq!(result.unwrap(), None);
        } else {
            assert!(matches!(
                result,
                Err(LogError::Corrupt(message)) if message.contains("truncate does not match")
            ));
        }
        assert_eq!(segment_path(dir.path(), SECOND).exists(), !reset);
    }
}

#[test]
fn post_cut_reopen_rotation_and_restore_ignore_only_the_retired_header() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7);
    journal.append(&[entry(7, 2, 2, 1)]).unwrap();
    let retired = segment_path(dir.path(), FIRST);
    assert!(
        journal
            .reclaim_with(&BTreeMap::from([(7, point(2, 2))]), None, |_, _| {
                fs::remove_file(&retired).unwrap();
                fs::write(&retired, b"unreadable sealed header").unwrap();
                Err(LogError::Io("injected trim cleanup failure".into()))
            })
            .is_err()
    );
    drop(journal);

    drop(ActiveSegment::open(dir.path(), SECOND, LIMIT).unwrap());
    seal_active_segment(dir.path(), SECOND, LIMIT).unwrap();
    drop(SealedSegment::open_for_recovery(dir.path(), SECOND).unwrap());
    write_sealed_segment(dir.path(), THIRD, [entry(7, 3, 2, 2)], LIMIT).unwrap();

    let alias = dir.path().join("seg-1.log");
    File::create(&alias).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("noncanonical")
    ));
    fs::remove_file(alias).unwrap();

    let retained = segment_path(dir.path(), THIRD);
    let saved = dir.path().join("saved");
    fs::rename(&retained, &saved).unwrap();
    File::create(&retained).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(_))
    ));
    assert!(retired.is_file());

    fs::rename(saved, retained).unwrap();
    drop(NodeJournal::open(dir.path(), LIMIT).unwrap());
    assert!(!retired.exists());
}

#[test]
fn reclaim_reports_confirmed_suffix_gaps_unless_superseded_by_a_reset() {
    for reset in [false, true] {
        let dir = TempDir::new().unwrap();
        write_sealed_segment(dir.path(), FIRST, [entry(7, 1, 1, 0)], LIMIT).unwrap();
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        promise(&mut journal, 7);
        journal
            .append(&[entry(7, 2, 2, 1), entry(7, 4, 2, 2)])
            .unwrap();
        if reset {
            journal
                .append(&[SegmentRecord::Control(ControlRecord {
                    kind: ControlKind::Reset,
                    partition_id: 7,
                    point: point(2, 2),
                    epoch: Epoch(2),
                })])
                .unwrap();
        }
        let frontiers = BTreeMap::from([(7, point(2, 2))]);
        assert!(journal.plan_oldest_trim(&frontiers).unwrap().is_some());
        let result = journal.reclaim_oldest(&frontiers);
        if reset {
            assert_eq!(result.unwrap(), Some(FIRST));
        } else {
            assert!(matches!(result, Err(LogError::Corrupt(_))));
            assert!(journal.load_bases().unwrap().is_none());
        }
        assert_eq!(segment_path(dir.path(), FIRST).exists(), !reset);
    }
}

#[test]
fn node_rotation_requires_its_new_active_sequence_after_restart() {
    let dir = TempDir::new().unwrap();
    let first = entry(7, 1, 1, 0);
    let limit = first.encode().unwrap().len() as u64;
    write_sealed_segment(dir.path(), FIRST, [first], limit).unwrap();
    let mut journal = NodeJournal::open(dir.path(), limit).unwrap();
    promise(&mut journal, 7);
    journal.append(&[entry(7, 2, 2, 1)]).unwrap();
    assert_eq!(
        journal
            .reclaim_oldest(&BTreeMap::from([(7, point(2, 2))]))
            .unwrap(),
        Some(FIRST)
    );
    journal.append(&[entry(7, 3, 2, 2)]).unwrap();
    drop(journal);

    assert!(segment_path(dir.path(), SECOND).is_file());
    fs::remove_file(dir.path().join(active_name(THIRD))).unwrap();
    fs::remove_file(dir.path().join(confirmed_end_name(THIRD))).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), limit),
        Err(LogError::Corrupt(message)) if message.contains("retained suffix is missing")
    ));
    assert!(!dir.path().join(active_name(THIRD)).exists());
}
