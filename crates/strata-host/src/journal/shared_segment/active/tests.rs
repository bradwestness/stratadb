use std::io::Write;

use strata_node::repl::{LogRecord, STLE_HEADER_LEN, crc32c};
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition};
use tempfile::TempDir;

use super::*;
use crate::journal::shared_format::{ControlKind, ControlRecord};
use crate::journal::shared_segment::{JournalEntry, SealedWriteError, write_sealed_segment};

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

fn path(dir: &TempDir) -> PathBuf {
    dir.path().join("seg-000000000001.open")
}

fn marker_path(dir: &TempDir) -> PathBuf {
    dir.path().join("seg-000000000001.end")
}

fn open(dir: &TempDir) -> ActiveSegment {
    ActiveSegment::open(dir.path(), SEQUENCE, LIMIT).unwrap()
}

fn records(segment: &mut ActiveSegment) -> Vec<SegmentRecord> {
    let mut records = Vec::new();
    segment
        .visit_records(|record| {
            records.push(record);
            Ok(())
        })
        .unwrap();
    records
}

fn inject_tail(dir: &TempDir, bytes: &[u8]) {
    let mut file = OpenOptions::new().append(true).open(path(dir)).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

#[test]
fn active_segment_appends_shared_batches_and_reopens_in_order() {
    let dir = TempDir::new().unwrap();
    let first = [reset(0), reset(17), barrier(0)];
    let second = [barrier(17)];
    let mut active = open(&dir);
    active.append(&first).unwrap();
    assert!(ActiveSegment::open(dir.path(), SEQUENCE, LIMIT).is_err());
    active.append(&second).unwrap();
    let initial = active.record_bytes();
    drop(active);

    let mut reopened = open(&dir);
    assert_eq!(reopened.record_bytes(), initial);
    assert_eq!(reopened.discarded_tail_bytes(), 0);
    assert_eq!(
        records(&mut reopened),
        [first.as_slice(), second.as_slice()].concat()
    );
}

#[test]
fn rejected_batches_leave_the_active_file_unchanged() {
    let dir = TempDir::new().unwrap();
    let mut active = ActiveSegment::open(dir.path(), SEQUENCE, 48).unwrap();
    let before = fs::read(path(&dir)).unwrap();
    assert!(active.append(&[reset(0), barrier(0)]).is_err());
    assert_eq!(fs::read(path(&dir)).unwrap(), before);
    active.append(&[reset(0)]).unwrap();
    assert_eq!(records(&mut active), [reset(0)]);
}

#[test]
fn restart_truncates_a_partial_tail_and_appends_at_the_recovered_end() {
    let dir = TempDir::new().unwrap();
    let mut active = open(&dir);
    active.append(&[reset(0)]).unwrap();
    let end = active.record_bytes().end;
    drop(active);

    let torn = barrier(0).encode().unwrap();
    inject_tail(&dir, &torn[..torn.len() - 1]);
    let mut recovered = open(&dir);
    assert_eq!(recovered.discarded_tail_bytes(), (torn.len() - 1) as u64);
    assert_eq!(recovered.record_bytes().end, end);
    recovered.append(&[barrier(0)]).unwrap();
    drop(recovered);
    assert_eq!(records(&mut open(&dir)), [reset(0), barrier(0)]);
}

#[test]
fn corruption_inside_the_confirmed_prefix_is_preserved_without_truncation() {
    let dir = TempDir::new().unwrap();
    open(&dir)
        .append(&[reset(0), barrier(0), barrier(3)])
        .unwrap();
    let mut damaged = fs::read(path(&dir)).unwrap();
    damaged[HEADER_BYTES + reset(0).encode().unwrap().len()] ^= 1;
    fs::write(path(&dir), &damaged).unwrap();
    assert!(matches!(
        ActiveSegment::open(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("record magic")
    ));
    assert_eq!(fs::read(path(&dir)).unwrap(), damaged);
}

#[test]
fn scanning_faults_on_physical_corruption_but_keeps_visitor_errors_local() {
    let dir = TempDir::new().unwrap();
    let mut active = open(&dir);
    active.append(&[barrier(0)]).unwrap();
    assert!(matches!(
        active.visit_records(|_| Err(LogError::Corrupt("partition replay error".into()))),
        Err(LogError::Corrupt(reason)) if reason == "partition replay error"
    ));
    active.check_writable().unwrap();

    // Simulate damage after the control scan has verified the boundary.
    active.confirmed_version().unwrap();
    let mut damaged = fs::read(path(&dir)).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(path(&dir), damaged).unwrap();
    assert!(matches!(
        active.visit_records(|_| Ok(())),
        Err(LogError::Corrupt(_))
    ));
    assert!(matches!(active.check_writable(), Err(LogError::Io(_))));
}

#[test]
fn a_confirmed_control_with_invalid_contents_is_never_truncated() {
    let dir = TempDir::new().unwrap();
    open(&dir).append(&[reset(0)]).unwrap();
    let mut invalid = fs::read(path(&dir)).unwrap();
    invalid[HEADER_BYTES + 5] = 42;
    let checksum = crc32c(&invalid[HEADER_BYTES..HEADER_BYTES + 44]);
    invalid[HEADER_BYTES + 44..].copy_from_slice(&checksum.to_le_bytes());
    fs::write(path(&dir), &invalid).unwrap();
    assert!(matches!(
        ActiveSegment::open(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("unknown control kind")
    ));
    assert_eq!(fs::read(path(&dir)).unwrap(), invalid);
}

#[test]
fn another_active_sequence_and_an_already_sealed_sequence_are_rejected() {
    let dir = TempDir::new().unwrap();
    open(&dir).append(&[reset(0)]).unwrap();
    let second = NonZeroU64::new(2).unwrap();
    assert!(matches!(
        ActiveSegment::open(dir.path(), second, LIMIT),
        Err(LogError::OutOfOrder {
            expected: 1,
            actual: 2,
        })
    ));
    assert_eq!(records(&mut open(&dir)), [reset(0)]);
    write_sealed_segment(dir.path(), second, [barrier(0)], LIMIT).unwrap();
    assert!(matches!(
        ActiveSegment::open(dir.path(), second, LIMIT),
        Err(LogError::Io(message)) if message.contains("is sealed")
    ));
}

#[test]
fn a_marker_only_sequence_still_reserves_the_active_slot() {
    let dir = TempDir::new().unwrap();
    drop(open(&dir));
    fs::remove_file(path(&dir)).unwrap();
    let second = NonZeroU64::new(2).unwrap();

    assert!(matches!(
        ActiveSegment::open(dir.path(), second, LIMIT),
        Err(LogError::OutOfOrder {
            expected: 1,
            actual: 2,
        })
    ));
    assert_eq!(records(&mut open(&dir)), [] as [SegmentRecord; 0]);
}

#[test]
fn artifacts_for_multiple_active_sequences_are_corrupt() {
    let dir = TempDir::new().unwrap();
    drop(open(&dir));
    let second = NonZeroU64::new(2).unwrap();
    File::create(dir.path().join(confirmed_end_name(second))).unwrap();

    for requested in [SEQUENCE, second, NonZeroU64::new(3).unwrap()] {
        assert!(matches!(
            ActiveSegment::open(dir.path(), requested, LIMIT),
            Err(LogError::Corrupt(message)) if message.contains("multiple active sequences")
        ));
    }
}

#[test]
fn sealed_publication_cannot_shadow_acknowledged_active_records() {
    let dir = TempDir::new().unwrap();
    open(&dir).append(&[reset(0)]).unwrap();
    assert!(matches!(
        write_sealed_segment(dir.path(), SEQUENCE, [barrier(3)], LIMIT),
        Err(SealedWriteError::BeforePublication(_))
    ));
    assert!(!segment_path(dir.path(), SEQUENCE).exists());
    assert_eq!(records(&mut open(&dir)), [reset(0)]);
}

#[test]
fn damage_below_the_confirmed_end_prevents_tail_truncation() {
    let dir = TempDir::new().unwrap();
    let mut active = open(&dir);
    active.append(&[reset(0)]).unwrap();
    assert_eq!(active.record_bytes().end, 80);
    drop(active);
    let marker = fs::read(marker_path(&dir)).unwrap();
    inject_tail(&dir, &barrier(0).encode().unwrap());

    // Model a later append damaging the previous record in a shared sector.
    let mut damaged = fs::read(path(&dir)).unwrap();
    damaged[79] ^= 1;
    fs::write(path(&dir), &damaged).unwrap();

    assert!(matches!(
        ActiveSegment::open(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("CRC32C mismatch")
    ));
    assert_eq!(fs::read(path(&dir)).unwrap(), damaged);
    assert_eq!(fs::read(marker_path(&dir)).unwrap(), marker);
}

#[test]
fn a_shorter_file_cannot_recover_below_the_confirmed_boundary() {
    let dir = TempDir::new().unwrap();
    open(&dir).append(&[reset(0), barrier(0)]).unwrap();
    let mut damaged = fs::read(path(&dir)).unwrap();
    // Truncate at a valid record boundary to model loss of an entire acknowledged frame.
    damaged.truncate(HEADER_BYTES + reset(0).encode().unwrap().len());
    fs::write(path(&dir), &damaged).unwrap();

    assert!(matches!(
        ActiveSegment::open(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("shorter than its confirmed end")
    ));
    assert_eq!(fs::read(path(&dir)).unwrap(), damaged);
}

#[test]
fn a_corrupt_or_missing_boundary_never_authorizes_repair() {
    let dir = TempDir::new().unwrap();
    open(&dir).append(&[reset(0)]).unwrap();
    let before = fs::read(path(&dir)).unwrap();
    let mut marker = fs::read(marker_path(&dir)).unwrap();
    marker[16] ^= 1;
    fs::write(marker_path(&dir), marker).unwrap();
    assert!(matches!(
        ActiveSegment::open(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("invalid active journal confirmed-end")
    ));
    fs::remove_file(marker_path(&dir)).unwrap();
    assert!(matches!(
        ActiveSegment::open(dir.path(), SEQUENCE, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("confirmed-end marker is missing")
    ));
    assert_eq!(fs::read(path(&dir)).unwrap(), before);
}

#[test]
fn an_empty_boundary_survives_interrupted_initial_creation() {
    let dir = TempDir::new().unwrap();
    drop(open(&dir));
    fs::remove_file(path(&dir)).unwrap();
    assert!(matches!(
        write_sealed_segment(dir.path(), SEQUENCE, [barrier(3)], LIMIT),
        Err(SealedWriteError::BeforePublication(_))
    ));
    assert_eq!(records(&mut open(&dir)), [] as [SegmentRecord; 0]);
}

#[test]
fn recovery_after_a_failed_sync_discards_cache_visible_records() {
    let dir = TempDir::new().unwrap();
    let mut active = open(&dir);
    active.append(&[reset(0)]).unwrap();
    let marker_before = fs::read(marker_path(&dir)).unwrap();
    let before = fs::read(path(&dir)).unwrap();

    assert!(
        active
            .append_with_sync(&[barrier(0)], |_| Err(rustix::io::Errno::IO.into()))
            .is_err()
    );
    assert_eq!(fs::read(marker_path(&dir)).unwrap(), marker_before);
    assert!(fs::metadata(path(&dir)).unwrap().len() > before.len() as u64);
    assert_eq!(records(&mut active), [reset(0)]);
    assert!(active.append(&[barrier(3)]).is_err());
    drop(active);

    let mut recovered = open(&dir);
    assert_eq!(fs::read(path(&dir)).unwrap(), before);
    assert_eq!(fs::read(marker_path(&dir)).unwrap(), marker_before);
    assert_eq!(records(&mut recovered), [reset(0)]);
}

#[test]
fn recovery_uses_the_canonical_marker_after_an_interrupted_replacement() {
    for published in [false, true] {
        let dir = TempDir::new().unwrap();
        let mut active = open(&dir);
        active.append(&[reset(0)]).unwrap();
        let batch = barrier(0).encode().unwrap();
        inject_tail(&dir, &batch);
        let end = active.record_bytes().end + batch.len() as u64;

        // Model both durable directory states permitted by crash-atomic replacement.
        let mut marker = fs::read(marker_path(&dir)).unwrap();
        marker[16..24].copy_from_slice(&end.to_le_bytes());
        let checksum = crc32c(&marker[..24]);
        marker[24..].copy_from_slice(&checksum.to_le_bytes());
        let staged = Staging::named_segment(dir.path());
        let mut file = File::create(&staged).unwrap();
        file.write_all(&marker).unwrap();
        file.sync_all().unwrap();
        if published {
            fs::rename(&staged, marker_path(&dir)).unwrap();
        }
        drop(active);

        let mut recovered = open(&dir);
        let mut expected = vec![reset(0)];
        if published {
            expected.push(barrier(0));
            assert_eq!(recovered.discarded_tail_bytes(), 0);
        } else {
            assert_eq!(recovered.discarded_tail_bytes(), batch.len() as u64);
        }
        assert_eq!(records(&mut recovered), expected);
        assert!(!staged.exists());
    }
}

#[test]
fn unconfirmed_bytes_are_discarded_even_if_they_contain_valid_records() {
    let dir = TempDir::new().unwrap();
    open(&dir).append(&[reset(0)]).unwrap();
    let mut torn_batch = barrier(0).encode().unwrap().to_vec();
    let second = barrier(3).encode().unwrap();
    torn_batch.extend_from_slice(&second[..STLE_HEADER_LEN]);
    inject_tail(&dir, &torn_batch);

    let mut recovered = open(&dir);
    assert_eq!(records(&mut recovered), [reset(0)]);
    assert_eq!(recovered.discarded_tail_bytes(), torn_batch.len() as u64);
}

#[test]
fn legacy_recovery_rejects_an_active_file_or_a_marker_only_directory() {
    use crate::journal::{FormattedJournal, JournalConfig};

    let dir = TempDir::new().unwrap();
    open(&dir).append(&[reset(0)]).unwrap();
    let before = fs::read(path(&dir)).unwrap();
    assert!(matches!(
        FormattedJournal::open(dir.path(), JournalConfig::default()),
        Err(LogError::Corrupt(message)) if message.contains("shared journal artifact")
    ));
    assert_eq!(fs::read(path(&dir)).unwrap(), before);
    assert!(!segment_path(dir.path(), SEQUENCE).exists());

    let interrupted = TempDir::new().unwrap();
    drop(open(&interrupted));
    fs::remove_file(path(&interrupted)).unwrap();
    assert!(matches!(
        FormattedJournal::open(interrupted.path(), JournalConfig::default()),
        Err(LogError::Corrupt(message)) if message.contains("shared journal artifact")
    ));
    assert!(!segment_path(interrupted.path(), SEQUENCE).exists());
}

#[test]
fn extent_limit_rejects_an_entire_batch_before_writing() {
    let dir = TempDir::new().unwrap();
    let mut active = open(&dir);
    active
        .append(&[reset(2), reset(3), reset(3), barrier(2)])
        .unwrap();
    drop(active);
    let mut active = open(&dir);
    assert_eq!(active.contents.runs.count, 3);
    assert_eq!(active.contents.runs.last_partition, Some(2));

    active.contents.runs.count = MAX_CHECKED_EXTENTS;
    let before = fs::read(path(&dir)).unwrap();
    let marker = fs::read(marker_path(&dir)).unwrap();
    assert!(matches!(
        active.append(&[barrier(2), barrier(3)]),
        Err(LogError::Io(message)) if message.contains("extent limit")
    ));
    assert_eq!(fs::read(path(&dir)).unwrap(), before);
    assert_eq!(fs::read(marker_path(&dir)).unwrap(), marker);
    active.append(&[barrier(2)]).unwrap();
    assert_eq!(active.contents.runs.count, MAX_CHECKED_EXTENTS);
}
