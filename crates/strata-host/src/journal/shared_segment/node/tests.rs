use std::fs;

use strata_substrate::{Epoch, LogPoint};
use tempfile::TempDir;

use super::*;
use crate::journal::segment_names::{active_name, confirmed_end_name};
use crate::journal::shared_format::{CONTROL_RECORD_BYTES, ControlKind, ControlRecord};
use crate::journal::shared_segment::{segment_path, write_sealed_segment};

const FIRST: NonZeroU64 = NonZeroU64::MIN;
const SECOND: NonZeroU64 = FIRST.saturating_add(1);
const LIMIT: u64 = 2 * CONTROL_RECORD_BYTES as u64;

fn reset(partition_id: u64, epoch: u64) -> SegmentRecord {
    SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Reset,
        partition_id,
        epoch: Epoch(epoch),
        point: LogPoint::default(),
    })
}

fn records(journal: &mut NodeJournal, partition: u64) -> Vec<SegmentRecord> {
    let mut replayed = Vec::new();
    journal
        .visit_partition(partition, |record| {
            replayed.push(record);
            Ok(())
        })
        .unwrap();
    replayed
}

#[test]
fn preserves_partition_order_across_rollover_and_reopen() {
    let dir = TempDir::new().unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    journal.append(&[reset(7, 1), reset(12, 1)]).unwrap();
    assert!(!segment_path(dir.path(), FIRST).exists());
    journal.append(&[reset(12, 2), reset(7, 2)]).unwrap();

    assert!(segment_path(dir.path(), FIRST).exists());
    assert!(!dir.path().join(active_name(FIRST)).exists());
    assert!(dir.path().join(active_name(SECOND)).exists());
    assert!(NodeJournal::open(dir.path(), LIMIT).is_err());
    assert!(ActiveSegment::open(dir.path(), SECOND, LIMIT).is_err());
    assert_eq!(records(&mut journal, 7), [reset(7, 1), reset(7, 2)]);
    assert_eq!(records(&mut journal, 12), [reset(12, 1), reset(12, 2)]);
    assert_eq!(records(&mut journal, 8), [] as [SegmentRecord; 0]);
    drop(journal);

    let mut reopened = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(records(&mut reopened, 7), [reset(7, 1), reset(7, 2)]);
    reopened.append(&[reset(7, 3)]).unwrap();
    assert!(segment_path(dir.path(), SECOND).exists());
    assert_eq!(
        records(&mut reopened, 7),
        [reset(7, 1), reset(7, 2), reset(7, 3)]
    );
}

#[test]
fn a_rejected_batch_does_not_force_rotation() {
    let dir = TempDir::new().unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    journal.append(&[reset(1, 1), reset(2, 1)]).unwrap();
    let active = dir.path().join(active_name(FIRST));
    let marker = dir.path().join(confirmed_end_name(FIRST));
    let before = fs::read(&active).unwrap();
    let marker_before = fs::read(&marker).unwrap();
    assert!(matches!(
        journal.append(&[reset(1, 2), reset(2, 2), reset(3, 2)]),
        Err(LogError::Io(message)) if message.contains("size limit")
    ));
    assert_eq!(fs::read(active).unwrap(), before);
    assert_eq!(fs::read(marker).unwrap(), marker_before);
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert_eq!(records(&mut journal, 1), [reset(1, 1)]);
}

#[test]
fn completes_interrupted_rotation_when_the_active_byte_cap_shrinks() {
    const SMALL_LIMIT: u64 = CONTROL_RECORD_BYTES as u64;
    for source_present in [true, false] {
        let dir = TempDir::new().unwrap();
        let confirmed = [reset(2, 1), reset(3, 1)];
        let mut active = ActiveSegment::open(dir.path(), FIRST, LIMIT).unwrap();
        active.append(&confirmed).unwrap();
        drop(active);

        let staged = TempDir::new_in(dir.path()).unwrap();
        write_sealed_segment(staged.path(), FIRST, confirmed.clone(), LIMIT).unwrap();
        fs::hard_link(
            segment_path(staged.path(), FIRST),
            segment_path(dir.path(), FIRST),
        )
        .unwrap();
        sync_dir(dir.path()).unwrap();
        if !source_present {
            fs::remove_file(dir.path().join(active_name(FIRST))).unwrap();
            sync_dir(dir.path()).unwrap();
        }

        let mut journal = NodeJournal::open(dir.path(), SMALL_LIMIT).unwrap();
        assert!(!dir.path().join(active_name(FIRST)).exists());
        assert!(!dir.path().join(confirmed_end_name(FIRST)).exists());
        assert!(dir.path().join(active_name(SECOND)).exists());
        assert_eq!(records(&mut journal, 2), [reset(2, 1)]);
        assert_eq!(records(&mut journal, 3), [reset(3, 1)]);
        assert!(matches!(
            journal.append(&[reset(2, 2), reset(3, 2)]),
            Err(LogError::Io(message)) if message.contains("size limit")
        ));
        journal.append(&[reset(2, 2)]).unwrap();
        assert_eq!(records(&mut journal, 2), [reset(2, 1), reset(2, 2)]);
    }
}

#[test]
fn refuses_reported_history_with_a_sealed_sequence_gap() {
    let dir = TempDir::new().unwrap();
    let third = SECOND.saturating_add(1);
    write_sealed_segment(dir.path(), FIRST, [reset(3, 1)], LIMIT).unwrap();
    write_sealed_segment(dir.path(), third, [reset(3, 2)], LIMIT).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("sequence gap")
    ));
    assert!(
        !dir.path()
            .join(active_name(third.saturating_add(1)))
            .exists()
    );
}

#[test]
fn exhausted_sequence_keeps_the_confirmed_data_readable() {
    let dir = TempDir::new().unwrap();
    let last = NonZeroU64::MAX;
    let mut active = ActiveSegment::open(dir.path(), last, LIMIT).unwrap();
    active.append(&[reset(2, 1), reset(2, 2)]).unwrap();
    drop(active);
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert!(matches!(
        journal.append(&[reset(2, 3)]),
        Err(LogError::Io(message)) if message.contains("sequence exhausted")
    ));
    assert!(!segment_path(dir.path(), last).exists());
    assert_eq!(records(&mut journal, 2), [reset(2, 1), reset(2, 2)]);
}
