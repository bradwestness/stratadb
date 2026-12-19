use std::fs::OpenOptions;
use std::io::Write;

use strata_node::repl::LogRecord;
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition};
use tempfile::TempDir;

use super::*;
use crate::journal::shared_format::{ControlKind, ControlRecord};
use crate::journal::shared_segment::{
    ActiveSegment, JournalEntry, SegmentRecord, write_sealed_segment,
};

const SEQUENCE: NonZeroU64 = NonZeroU64::MIN;
const LIMIT: u64 = 1024 * 1024;

fn reset(partition_id: u64) -> SegmentRecord {
    SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Reset,
        partition_id,
        epoch: Epoch(1),
        point: LogPoint::default(),
    })
}

fn barrier(partition_id: u64) -> SegmentRecord {
    SegmentRecord::Entry(JournalEntry {
        partition_id,
        prev_epoch: Epoch(0),
        entry: LogEntry {
            epoch: Epoch(1),
            position: LogPosition(1),
            payload: LogRecord::Barrier { epoch: Epoch(1) }.encode().unwrap(),
        },
    })
}

fn active_path(dir: &TempDir) -> PathBuf {
    dir.path().join(active_name(SEQUENCE))
}

fn marker_path(dir: &TempDir) -> PathBuf {
    dir.path().join(confirmed_end_name(SEQUENCE))
}

fn append(dir: &TempDir, records: &[SegmentRecord]) {
    ActiveSegment::open(dir.path(), SEQUENCE, LIMIT)
        .unwrap()
        .append(records)
        .unwrap();
}

fn sealed_records(dir: &TempDir, partition: u64) -> Vec<SegmentRecord> {
    let mut result = Vec::new();
    SealedSegment::open(dir.path(), SEQUENCE)
        .unwrap()
        .visit_partition(partition, |record| {
            result.push(record);
            Ok(())
        })
        .unwrap();
    result
}

fn install_sealed_copy(dir: &TempDir, records: impl IntoIterator<Item = SegmentRecord>) {
    let staged = TempDir::new_in(dir.path()).unwrap();
    write_sealed_segment(staged.path(), SEQUENCE, records, LIMIT).unwrap();
    let _journal = LockedDirectory::open(dir.path()).unwrap();
    fs::hard_link(
        segment_path(staged.path(), SEQUENCE),
        segment_path(dir.path(), SEQUENCE),
    )
    .unwrap();
}

#[test]
fn seals_the_confirmed_prefix_and_leaves_the_next_sequence_available() {
    let dir = TempDir::new().unwrap();
    append(&dir, &[reset(2), reset(3), barrier(2), barrier(3)]);
    let unconfirmed = reset(5).encode().unwrap();
    OpenOptions::new()
        .append(true)
        .open(active_path(&dir))
        .unwrap()
        .write_all(&unconfirmed)
        .unwrap();

    seal_active_segment(dir.path(), SEQUENCE, LIMIT).unwrap();
    assert_eq!(sealed_records(&dir, 2), [reset(2), barrier(2)]);
    assert_eq!(sealed_records(&dir, 3), [reset(3), barrier(3)]);
    assert_eq!(sealed_records(&dir, 5), [] as [SegmentRecord; 0]);
    assert!(!active_path(&dir).exists());
    assert!(!marker_path(&dir).exists());

    let next = NonZeroU64::new(2).unwrap();
    drop(ActiveSegment::open(dir.path(), next, LIMIT).unwrap());
    SealedSegment::open_for_recovery(dir.path(), SEQUENCE).unwrap();
    let path = segment_path(dir.path(), SEQUENCE);
    let sealed = fs::metadata(&path).unwrap();
    seal_active_segment(dir.path(), SEQUENCE, LIMIT).unwrap();
    assert!(same_file_version(&sealed, &fs::metadata(path).unwrap()));
}

#[test]
fn seals_with_the_maximum_record_byte_limit() {
    let dir = TempDir::new().unwrap();
    let records = [reset(2), barrier(2)];
    append(&dir, &records);

    seal_active_segment(dir.path(), SEQUENCE, u64::MAX).unwrap();

    assert_eq!(sealed_records(&dir, 2), records);
    assert!(!active_path(&dir).exists());
    assert!(!marker_path(&dir).exists());
}

#[test]
fn rotation_reconciles_staging_left_by_interrupted_active_creation() {
    let dir = TempDir::new().unwrap();
    append(&dir, &[]);
    let journal = LockedDirectory::open(dir.path()).unwrap();
    let staged_path = Staging::named_segment(dir.path());
    fs::hard_link(active_path(&dir), &staged_path).unwrap();
    drop(journal);

    seal_active_segment(dir.path(), SEQUENCE, LIMIT).unwrap();

    let sealed = SealedSegment::open_for_recovery(dir.path(), SEQUENCE).unwrap();
    assert_eq!(sealed.index().record_bytes(), RECORD_START..RECORD_START);
    assert!(!staged_path.exists());
    assert!(!active_path(&dir).exists());
    assert!(!marker_path(&dir).exists());
}

#[test]
fn rotation_recovers_after_publication_and_before_active_cleanup() {
    let dir = TempDir::new().unwrap();
    let records = [reset(2), barrier(2)];
    append(&dir, &records);
    install_sealed_copy(&dir, records.clone());
    let staged_path = Staging::named_segment(dir.path());
    fs::hard_link(segment_path(dir.path(), SEQUENCE), &staged_path).unwrap();

    seal_active_segment(dir.path(), SEQUENCE, LIMIT).unwrap();

    assert_eq!(sealed_records(&dir, 2), records);
    assert!(!staged_path.exists());
    assert!(!active_path(&dir).exists());
    assert!(!marker_path(&dir).exists());
}

#[test]
fn rotation_recovers_when_only_the_confirmed_end_marker_remains() {
    let dir = TempDir::new().unwrap();
    let records = [reset(2), barrier(2)];
    append(&dir, &records);
    install_sealed_copy(&dir, records.clone());
    fs::remove_file(active_path(&dir)).unwrap();

    assert_recovery_requires_rotation(&dir);
    seal_active_segment(dir.path(), SEQUENCE, LIMIT).unwrap();
    SealedSegment::open_for_recovery(dir.path(), SEQUENCE).unwrap();
    assert_eq!(sealed_records(&dir, 2), records);
    assert!(!marker_path(&dir).exists());
}

#[test]
fn a_different_sealed_copy_cannot_authorize_removing_active_data() {
    let dir = TempDir::new().unwrap();
    append(&dir, &[reset(2), barrier(2)]);
    install_sealed_copy(&dir, [reset(2), barrier(3)]);
    let active = fs::read(active_path(&dir)).unwrap();
    let marker = fs::read(marker_path(&dir)).unwrap();

    assert!(matches!(
        seal_active_segment(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("confirmed prefix")
    ));
    assert_recovery_requires_rotation(&dir);
    assert_eq!(fs::read(active_path(&dir)).unwrap(), active);
    assert_eq!(fs::read(marker_path(&dir)).unwrap(), marker);

    fs::remove_file(marker_path(&dir)).unwrap();
    assert_recovery_requires_rotation(&dir);
}

fn assert_recovery_requires_rotation(dir: &TempDir) {
    assert!(matches!(
        SealedSegment::open_for_recovery(dir.path(), SEQUENCE),
        Err(LogError::Io(message)) if message.contains("finish rotation")
    ));
}

#[test]
fn rotation_cannot_publish_a_damaged_or_oversized_active_prefix() {
    let dir = TempDir::new().unwrap();
    append(&dir, &[reset(2), barrier(2)]);
    assert!(seal_active_segment(dir.path(), SEQUENCE, 48).is_err());
    assert!(!segment_path(dir.path(), SEQUENCE).exists());
    let mut damaged = fs::read(active_path(&dir)).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(active_path(&dir), &damaged).unwrap();

    assert!(matches!(
        seal_active_segment(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("CRC32C mismatch")
    ));
    assert!(!segment_path(dir.path(), SEQUENCE).exists());
    assert_eq!(fs::read(active_path(&dir)).unwrap(), damaged);
    assert!(marker_path(&dir).exists());
}

#[test]
fn marker_directory_sync_must_succeed_before_sealed_publication() {
    let dir = TempDir::new().unwrap();
    append(&dir, &[reset(2)]);
    let previous = fs::read(marker_path(&dir)).unwrap();
    let journal = LockedDirectory::open(dir.path()).unwrap();
    let staged_dir = TempDir::new().unwrap();
    append(&staged_dir, &[reset(2), barrier(2)]);

    // Model an append interrupted between renaming its synced marker and syncing
    // the journal directory. The new record was already synced.
    let mut file = OpenOptions::new()
        .append(true)
        .open(active_path(&dir))
        .unwrap();
    file.write_all(&barrier(2).encode().unwrap()).unwrap();
    file.sync_data().unwrap();
    let staged = Staging::named_segment(dir.path());
    fs::copy(marker_path(&staged_dir), &staged).unwrap();
    File::open(&staged).unwrap().sync_all().unwrap();
    fs::rename(staged, marker_path(&dir)).unwrap();
    let visible = fs::read(marker_path(&dir)).unwrap();
    assert_ne!(previous, visible);

    let mut bases = BaseStore::open(&journal).unwrap();
    let result = seal_locked(&journal, &mut bases, SEQUENCE, LIMIT, None, |_| {
        assert!(!segment_path(dir.path(), SEQUENCE).exists());
        Err(LogError::Io("injected directory sync failure".into()))
    });
    assert!(matches!(result, Err(LogError::Io(message)) if message.contains("injected")));
    assert!(!segment_path(dir.path(), SEQUENCE).exists());
    assert_eq!(fs::read(marker_path(&dir)).unwrap(), visible);
    assert!(active_path(&dir).exists());

    drop(journal);
    seal_active_segment(dir.path(), SEQUENCE, LIMIT).unwrap();
    assert_eq!(sealed_records(&dir, 2), [reset(2), barrier(2)]);
}

#[test]
fn missing_segment_is_corrupt_only_for_a_nonempty_confirmed_end() {
    let dir = TempDir::new().unwrap();
    assert!(matches!(
        seal_active_segment(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Io(_))
    ));
    append(&dir, &[]);
    fs::remove_file(active_path(&dir)).unwrap();
    assert!(matches!(
        seal_active_segment(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Io(_))
    ));
    append(&dir, &[reset(2)]);
    fs::remove_file(active_path(&dir)).unwrap();
    let marker = fs::read(marker_path(&dir)).unwrap();
    assert!(matches!(
        seal_active_segment(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("confirmed active journal is missing")
    ));
    assert_eq!(fs::read(marker_path(&dir)).unwrap(), marker);
}
