use std::fs::File;
use std::time::UNIX_EPOCH;

use strata_node::repl::LogRecord;
use strata_substrate::{Epoch, LogEntry};

use super::super::super::{JournalEntry, write_sealed_segment};
use super::*;

fn barrier(position: u64, prev_epoch: u64) -> SegmentRecord {
    let epoch = Epoch(1);
    SegmentRecord::Entry(JournalEntry {
        partition_id: 7,
        prev_epoch: Epoch(prev_epoch),
        entry: LogEntry {
            position: LogPosition(position),
            epoch,
            payload: LogRecord::Barrier { epoch }.encode().unwrap(),
        },
    })
}

#[test]
fn live_scan_reads_the_prefix_during_an_equal_length_timestamp_change() {
    let dir = tempfile::tempdir().unwrap();
    write_sealed_segment(dir.path(), NonZeroU64::MIN, [barrier(1, 0)], 1024).unwrap();
    let mut journal = NodeJournal::open(dir.path(), 1024).unwrap();
    journal.append(&[barrier(2, 1)]).unwrap();
    let mut snapshot = journal.trim_snapshot(usize::MAX).unwrap().unwrap();
    snapshot.allow_appends = true;
    let active = File::options()
        .write(true)
        .open(dir.path().join(active_name(snapshot.active)))
        .unwrap();

    // Reproduce metadata observed after a buffered write updates timestamps
    // and before it extends the file.
    active.set_modified(UNIX_EPOCH).unwrap();
    let observed = active.metadata().unwrap();
    assert_eq!(snapshot.version.len(), observed.len());
    assert!(!same_file_version(&snapshot.version, &observed));

    let mut records = Vec::new();
    snapshot
        .visit_active(|record| {
            records.push(record);
            Ok(())
        })
        .unwrap();
    assert_eq!(records, [barrier(2, 1)]);
    // A persistent unconfirmed change still fails writer revalidation.
    assert!(matches!(
        journal.trim_snapshot_is_current(&snapshot, &Ok(())),
        Err(LogError::Corrupt(_))
    ));
}

#[test]
fn rotation_supersedes_a_failed_read_of_the_captured_active_file() {
    let dir = tempfile::tempdir().unwrap();
    write_sealed_segment(dir.path(), NonZeroU64::MIN, [barrier(1, 0)], 1024).unwrap();
    let mut journal = NodeJournal::open(dir.path(), 1024).unwrap();
    journal.append(&[barrier(2, 1)]).unwrap();
    let mut snapshot = journal.trim_snapshot(usize::MAX).unwrap().unwrap();
    snapshot.allow_appends = true;
    // Simulate opening a different inode from the one captured for the scan.
    let confirmed = std::mem::replace(&mut snapshot.version, snapshot.first.version.clone());
    let scanned = snapshot.visit_active(|_| panic!("read the wrong inode"));
    assert!(matches!(&scanned, Err(LogError::Corrupt(_))));
    snapshot.version = confirmed;
    assert!(
        journal
            .trim_snapshot_is_current(&snapshot, &scanned)
            .unwrap()
    );

    journal.rotate().unwrap();
    assert!(
        !journal
            .trim_snapshot_is_current(&snapshot, &scanned)
            .unwrap()
    );
}

#[test]
fn covered_fold_boundary_needs_only_the_sealed_index() {
    let dir = tempfile::tempdir().unwrap();
    let point = LogPoint {
        position: LogPosition(1),
        epoch: Epoch(1),
    };
    let sequence = NonZeroU64::MIN;
    write_sealed_segment(dir.path(), sequence, [barrier(1, 0)], 1024).unwrap();
    let segment = SealedSegment::open(dir.path(), sequence).unwrap();
    assert_eq!(
        fold_point_after(&segment, 7, point.position, &|| panic!(
            "read covered records"
        ))
        .unwrap(),
        None
    );
    assert_eq!(
        fold_point_after(&segment, 7, LogPosition(0), &|| Ok(())).unwrap(),
        Some(point)
    );
}
