use std::fs::{self, OpenOptions};
use std::os::unix::fs::{FileExt, PermissionsExt};

use strata_node::repl::LogRecord;
use strata_substrate::{Epoch, LogDevice, LogEntry, LogPosition, LogRecoveryCheckpoint};
use tempfile::TempDir;

use crate::journal::JournalConfig;
use crate::journal::shared_format::{CheckpointRecord, ControlRecord};

use super::super::header::HEADER_BYTES;
use super::super::{
    JournalEntry, NodeJournal, PartitionJournals, segment_path, write_sealed_segment,
};
use super::*;

const FIRST: NonZeroU64 = NonZeroU64::MIN;
const SECOND: NonZeroU64 = FIRST.saturating_add(1);
const LIMIT: u64 = 4096;

fn point(position: u64, epoch: u64) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch: Epoch(epoch),
    }
}

fn barrier(slot: u64, position: u64, epoch: u64, prev_epoch: u64) -> SegmentRecord {
    let epoch = Epoch(epoch);
    SegmentRecord::Entry(JournalEntry {
        partition_id: slot,
        prev_epoch: Epoch(prev_epoch),
        entry: LogEntry {
            position: LogPosition(position),
            epoch,
            payload: LogRecord::Barrier { epoch }.encode().unwrap(),
        },
    })
}

fn control(slot: u64, kind: ControlKind, point: LogPoint, epoch: u64) -> SegmentRecord {
    SegmentRecord::Control(ControlRecord {
        kind,
        partition_id: slot,
        point,
        epoch: Epoch(epoch),
    })
}

fn checkpoint(slot: u64, checkpoint: LogRecoveryCheckpoint) -> SegmentRecord {
    SegmentRecord::Checkpoint(CheckpointRecord {
        partition_id: slot,
        checkpoint,
    })
}

fn promise(journal: &mut NodeJournal, slot: u64, epoch: u64) {
    journal
        .save_replica_meta(
            slot,
            &ReplicaMeta {
                promised_epoch: Epoch(epoch),
                ..ReplicaMeta::default()
            },
        )
        .unwrap();
}

#[test]
fn plans_only_the_oldest_segment_with_exact_points_and_checkpoints() {
    let dir = TempDir::new().unwrap();
    let first_checkpoint = LogRecoveryCheckpoint {
        point: point(2, 2),
        digest: [37; 32],
    };
    let cleared_checkpoint = LogRecoveryCheckpoint {
        point: point(1, 1),
        digest: [38; 32],
    };
    write_sealed_segment(
        dir.path(),
        FIRST,
        [
            barrier(7, 1, 1, 0),
            barrier(9, 1, 1, 0),
            barrier(7, 2, 1, 1),
            control(7, ControlKind::Truncate, point(1, 1), 2),
            barrier(7, 2, 2, 1),
            checkpoint(7, first_checkpoint),
            checkpoint(9, cleared_checkpoint),
            control(9, ControlKind::Reset, point(1, 1), 2),
        ],
        LIMIT,
    )
    .unwrap();
    write_sealed_segment(
        dir.path(),
        SECOND,
        [barrier(7, 3, 2, 2), barrier(9, 2, 2, 1)],
        LIMIT,
    )
    .unwrap();

    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    let ready = BTreeMap::from([(7, point(3, 2)), (9, point(2, 2))]);
    for slot in [7, 9] {
        assert_eq!(journal.plan_oldest_trim(&ready).unwrap(), None);
        promise(&mut journal, slot, 2);
    }
    let plan = journal.plan_oldest_trim(&ready).unwrap().unwrap();
    assert_eq!(plan.sealed_through(), FIRST);
    assert_eq!(
        plan.partitions(),
        &BTreeMap::from([
            (
                7,
                JournalBase {
                    point: point(2, 2),
                    checkpoint: Some(first_checkpoint),
                },
            ),
            (
                9,
                JournalBase {
                    point: point(1, 1),
                    checkpoint: None,
                },
            ),
        ])
    );
    assert_eq!(journal.load_bases().unwrap(), None);
    journal.save_bases(plan.clone()).unwrap();
    drop(journal);

    let reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(reopened.load_bases().unwrap(), Some(&plan));
    assert_eq!(reopened.plan_oldest_trim(&ready).unwrap(), Some(plan));
    assert!(segment_path(dir.path(), FIRST).is_file());
    assert!(segment_path(dir.path(), SECOND).is_file());
}

#[test]
fn retains_the_oldest_segment_until_every_partition_passes_its_physical_bounds() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(
        dir.path(),
        FIRST,
        [
            barrier(7, 1, 1, 0),
            barrier(8, 1, 1, 0),
            barrier(7, 2, 1, 1),
            control(7, ControlKind::Truncate, point(1, 1), 2),
        ],
        LIMIT,
    )
    .unwrap();
    write_sealed_segment(dir.path(), SECOND, [barrier(7, 2, 2, 1)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7, 2);
    promise(&mut journal, 8, 1);

    for blocked in [
        BTreeMap::from([(7, point(4, 2))]),
        BTreeMap::from([(7, point(2, 2)), (8, point(2, 1))]),
        BTreeMap::from([(7, point(4, 3)), (8, point(2, 1))]),
    ] {
        assert_eq!(journal.plan_oldest_trim(&blocked).unwrap(), None);
        assert_eq!(journal.load_bases().unwrap(), None);
    }
}

#[test]
fn a_confirmed_reset_recovers_from_an_orphaned_logical_prefix() {
    for has_reset in [false, true] {
        let dir = TempDir::new().unwrap();
        let mut records = vec![barrier(7, 5, 2, 1)];
        if has_reset {
            records.extend([
                control(7, ControlKind::Reset, LogPoint::default(), 3),
                barrier(7, 1, 3, 0),
            ]);
        }
        write_sealed_segment(dir.path(), FIRST, records, LIMIT).unwrap();
        let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        promise(&mut journal, 7, 3);
        let result = journal.plan_oldest_trim(&BTreeMap::from([(7, point(6, 3))]));
        if has_reset {
            let plan = result.unwrap().unwrap();
            assert_eq!(plan.partitions()[&7].point, point(1, 3));
        } else {
            assert!(matches!(result, Err(LogError::Corrupt(_))));
        }
    }
}

#[tokio::test]
async fn bootstrap_reset_in_confirmed_active_suffix_blocks_the_cut() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [barrier(7, 2, 2, 2)], LIMIT).unwrap();
    let config = JournalConfig {
        max_segment_bytes: LIMIT,
        ..JournalConfig::default()
    };
    let journals = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = journals.partition(7).await.unwrap();
    partition
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(4),
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    let SegmentRecord::Entry(entry) = barrier(7, 1, 4, 0) else {
        unreachable!();
    };
    partition.append(None, &[entry.entry]).await.unwrap();
    drop((partition, journals));

    let journals = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = journals.partition(7).await.unwrap();
    assert_eq!(partition.read(LogPosition(1), 10).await.unwrap().len(), 1);
    drop((partition, journals));

    let journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(
        journal
            .plan_oldest_trim(&BTreeMap::from([(7, point(3, 4))]))
            .unwrap(),
        None
    );
    assert_eq!(journal.load_bases().unwrap(), None);
    assert!(segment_path(dir.path(), FIRST).is_file());
}

#[test]
fn a_sealed_suffix_reset_requires_valid_digests_in_both_segments() {
    let dir = TempDir::new().unwrap();
    let segments = [
        (FIRST, barrier(7, 2, 2, 2), barrier(7, 2, 2, 1)),
        (
            SECOND,
            control(7, ControlKind::Reset, LogPoint::default(), 4),
            control(7, ControlKind::Reset, LogPoint::default(), 3),
        ),
    ];
    for (sequence, original, _) in &segments {
        write_sealed_segment(dir.path(), *sequence, [original.clone()], LIMIT).unwrap();
    }
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7, 4);
    let frontiers = BTreeMap::from([(7, point(3, 4))]);
    assert_eq!(journal.plan_oldest_trim(&frontiers).unwrap(), None);
    drop(journal);

    for (sequence, original, corrupt) in segments {
        overwrite_first_record(dir.path(), sequence, &corrupt);
        let journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
        assert!(
            matches!(journal.plan_oldest_trim(&frontiers), Err(LogError::Corrupt(message)) if message.contains("extent digest mismatch"))
        );
        drop(journal);
        overwrite_first_record(dir.path(), sequence, &original);
    }
}

fn overwrite_first_record(dir: &std::path::Path, sequence: NonZeroU64, record: &SegmentRecord) {
    let path = segment_path(dir, sequence);
    let permissions = fs::metadata(&path).unwrap().permissions();
    fs::set_permissions(&path, PermissionsExt::from_mode(permissions.mode() | 0o200)).unwrap();
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(&record.encode().unwrap(), HEADER_BYTES as u64)
        .unwrap();
    fs::set_permissions(path, permissions).unwrap();
}

#[test]
fn a_suffix_reset_for_another_partition_does_not_hide_a_logical_error() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [barrier(7, 2, 2, 2)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7, 4);
    journal
        .append(&[control(8, ControlKind::Reset, LogPoint::default(), 4)])
        .unwrap();
    let frontiers = BTreeMap::from([(7, point(3, 4))]);
    assert!(
        matches!(journal.plan_oldest_trim(&frontiers), Err(LogError::Corrupt(message)) if message.contains("predecessor epoch"))
    );
}

#[test]
fn replay_budget_is_shared_and_a_reset_returns_capacity() {
    let mut budget = ReplayBudget::with_run_limit(2);
    let mut first = Prefix::default();
    let mut second = Prefix::default();
    for (slot, prefix) in [(7, &mut first), (8, &mut second)] {
        for position in 1..=10_000 {
            prefix
                .apply(
                    &barrier(slot, position, 1, u64::from(position > 1)),
                    &mut budget,
                    None,
                )
                .unwrap();
        }
    }
    second
        .apply(&barrier(8, 10_001, 2, 1), &mut budget, None)
        .unwrap();
    assert!(
        matches!(second.journal_base(), Err(LogError::Io(message)) if message.contains("epoch run budget"))
    );

    first
        .apply(
            &control(7, ControlKind::Reset, point(10_000, 1), 2),
            &mut budget,
            None,
        )
        .unwrap();
    first
        .apply(&barrier(7, 10_001, 2, 1), &mut budget, None)
        .unwrap();
    first
        .apply(&barrier(7, 10_002, 3, 2), &mut budget, None)
        .unwrap();
    assert_eq!(first.journal_base().unwrap().point, point(10_002, 3));
}

fn plan_with_one_epoch_run(
    records: impl IntoIterator<Item = SegmentRecord>,
    reset_slot: Option<u64>,
) -> Result<Option<JournalBases>, LogError> {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, records, LIMIT).unwrap();
    let oldest = SealedSegment::open(dir.path(), FIRST).unwrap();
    let frontiers = BTreeMap::from([(7, point(5, 4)), (8, point(5, 4)), (9, point(5, 4))]);
    let bounds = PlanFrontiers::Retained(&frontiers);
    let partitions = eligible_partitions(&oldest, bounds, |_| {
        Ok(Some(ReplicaMeta {
            promised_epoch: Epoch(4),
            ..ReplicaMeta::default()
        }))
    })
    .unwrap()
    .unwrap();
    if let Some(slot) = reset_slot {
        let reset = control(slot, ControlKind::Reset, LogPoint::default(), 4);
        write_sealed_segment(dir.path(), SECOND, [reset], LIMIT).unwrap();
    }
    replay_plan(
        FIRST,
        &oldest,
        partitions,
        ReplayBudget::with_run_limit(1),
        |visit| {
            if reset_slot.is_some() {
                SealedSegment::open(dir.path(), SECOND)?.visit_records(visit)?;
            }
            Ok(())
        },
        &|| Ok(()),
    )
}

#[test]
fn unreset_logical_corruption_takes_priority_over_replay_budget_exhaustion() {
    for (budget_slot, corrupt_slot) in [(8, 9), (9, 8)] {
        let records = [
            barrier(budget_slot, 1, 1, 0),
            barrier(budget_slot, 2, 2, 1),
            barrier(corrupt_slot, 1, 2, 1),
        ];
        assert!(
            matches!(plan_with_one_epoch_run(records.clone(), None), Err(LogError::Corrupt(message)) if message.contains("predecessor epoch"))
        );
        assert!(
            matches!(plan_with_one_epoch_run(records, Some(corrupt_slot)), Err(LogError::Io(message)) if message.contains("epoch run budget"))
        );
    }
}

#[test]
fn corruption_after_budget_exhaustion_in_the_same_partition_requires_a_suffix_reset() {
    let records = [
        barrier(7, 1, 1, 0),
        barrier(7, 2, 2, 1),
        barrier(7, 3, 2, 1),
    ];
    let result = plan_with_one_epoch_run(records.clone(), None);
    assert!(
        matches!(&result, Err(LogError::Corrupt(message)) if message.contains("predecessor epoch")),
        "{result:?}"
    );
    assert_eq!(plan_with_one_epoch_run(records, Some(7)).unwrap(), None);
}

#[test]
fn truncates_after_budget_exhaustion_check_the_latest_entry_before_each_truncate() {
    for retained_epoch in [2, 3] {
        let result = plan_with_one_epoch_run(
            [
                barrier(7, 1, 1, 0),
                barrier(7, 2, 2, 1),
                barrier(7, 3, 2, 2),
                control(7, ControlKind::Truncate, point(1, 1), 3),
                barrier(7, 2, 3, 1),
                control(8, ControlKind::Reset, LogPoint::default(), 4),
                barrier(7, 3, 3, 3),
                control(7, ControlKind::Truncate, point(2, retained_epoch), 4),
                control(7, ControlKind::Truncate, point(1, 1), 4),
                barrier(7, 2, 4, 1),
            ],
            None,
        );
        if retained_epoch == 3 {
            assert!(
                matches!(&result, Err(LogError::Io(message)) if message.contains("epoch run budget")),
                "{result:?}"
            );
        } else {
            assert!(
                matches!(&result, Err(LogError::Corrupt(message)) if message.contains("truncate does not match")),
                "{result:?}"
            );
        }
    }
}

#[test]
fn a_reset_in_the_oldest_segment_clears_workspace_exhaustion() {
    let plan = plan_with_one_epoch_run(
        [
            barrier(7, 1, 1, 0),
            barrier(7, 2, 2, 1),
            control(7, ControlKind::Reset, point(2, 2), 4),
            barrier(7, 3, 4, 2),
        ],
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(plan.partitions()[&7].point, point(3, 4));
}

#[test]
fn repeated_tip_replacements_after_budget_exhaustion_use_one_lookup() {
    let mut budget = ReplayBudget::with_run_limit(0);
    let mut partition = PartitionPrefix {
        frontier: PartitionFrontier::Retained(point(3, 4)),
        state: Prefix::default(),
        logical_error: None,
        reset_in_suffix: false,
    };
    let mut lookups = 0;
    let retained = point(1, 1);
    let replacements = (2..=1025).flat_map(|epoch| {
        [
            barrier(7, 2, epoch, 1),
            control(7, ControlKind::Truncate, retained, epoch),
        ]
    });
    for record in [barrier(7, 1, 1, 0)].into_iter().chain(replacements) {
        partition
            .apply(&record, &mut budget, |position| {
                lookups += 1;
                assert_eq!(position, retained.position);
                Ok(Some(retained))
            })
            .unwrap();
    }
    assert!(
        matches!(partition.finish(), Err(LogError::Io(message)) if message.contains("epoch run budget"))
    );
    assert_eq!(lookups, 1);
}

#[test]
fn plans_repeated_tip_replacements_in_a_large_sealed_extent() {
    const KEEP: u64 = 4096;
    let dir = TempDir::new().unwrap();
    let initial = (1..=KEEP).map(|position| barrier(7, position, 1, u64::from(position > 1)));
    let replacements = (2..=1025).flat_map(|epoch| {
        [
            control(7, ControlKind::Truncate, point(KEEP, 1), epoch),
            barrier(7, KEEP + 1, epoch, 1),
        ]
    });
    write_sealed_segment(dir.path(), FIRST, initial.chain(replacements), 1024 * 1024).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    promise(&mut journal, 7, 1025);
    let cut = journal
        .plan_oldest_trim(&BTreeMap::from([(7, point(KEEP + 2, 1025))]))
        .unwrap()
        .unwrap();
    assert_eq!(cut.partitions()[&7].point, point(KEEP + 1, 1025));
}
