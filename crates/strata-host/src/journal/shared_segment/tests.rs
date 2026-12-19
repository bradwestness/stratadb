use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;

mod publication;

use strata_node::repl::LogRecord;
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition};
use tempfile::TempDir;

use crate::journal::crc32c::crc32c;
use crate::journal::header::SegmentHeader;
use crate::journal::segment_io::{acquire_dir_lock, write_atomic_segment};
use crate::journal::shared_format::{ControlKind, ControlRecord};

use super::header::encode_header;
use super::staging::Staging;
use super::writer::write_with_sync;
use super::*;

const LIMIT: u64 = 1024 * 1024;
const FIRST: NonZeroU64 = NonZeroU64::MIN;

fn staging_path(dir: &Path) -> PathBuf {
    Staging::open(dir).unwrap();
    Staging::named_segment(dir)
}

fn reset(partition_id: u64) -> SegmentRecord {
    SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Reset,
        partition_id,
        epoch: Epoch(1),
        point: LogPoint::default(),
    })
}

fn barrier(partition_id: u64, position: u64) -> SegmentRecord {
    let epoch = Epoch(position);
    SegmentRecord::Entry(JournalEntry {
        partition_id,
        prev_epoch: Epoch(position - 1),
        entry: LogEntry {
            position: LogPosition(position),
            epoch,
            payload: LogRecord::Barrier { epoch }.encode().unwrap(),
        },
    })
}

fn records_for(
    segment: &mut SealedSegment,
    partition: u64,
) -> Result<Vec<SegmentRecord>, LogError> {
    let mut records = Vec::new();
    segment.visit_partition(partition, |record| {
        records.push(record);
        Ok(())
    })?;
    Ok(records)
}

#[test]
fn sealed_segments_reopen_with_partition_records_in_physical_order() {
    let dir = TempDir::new().unwrap();
    let p0 = [reset(0), barrier(0, 1), barrier(0, 2)];
    let p1 = [reset(9), barrier(9, 1)];
    let interleaved = [
        p0[0].clone(),
        p0[1].clone(),
        p1[0].clone(),
        p1[1].clone(),
        p0[2].clone(),
    ];
    write_sealed_segment(dir.path(), FIRST, interleaved, LIMIT).unwrap();
    let mut sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
    let runs: Vec<_> = sealed
        .index()
        .extents()
        .iter()
        .map(|run| run.partition_id)
        .collect();
    assert_eq!(runs, [0, 9, 0]);
    assert_eq!(records_for(&mut sealed, 0).unwrap(), p0);
    assert_eq!(records_for(&mut sealed, 9).unwrap(), p1);
    assert_eq!(records_for(&mut sealed, 5).unwrap(), []);
}

#[test]
fn a_failed_segment_write_is_retryable_and_a_published_sequence_is_immutable() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    assert!(write_sealed_segment(dir.path(), FIRST, [reset(0), barrier(0, 1)], 48).is_err());
    assert!(!path.exists());
    assert!(!staging_path(dir.path()).exists());
    write_sealed_segment(dir.path(), FIRST, [reset(0)], LIMIT).unwrap();
    let before = fs::read(&path).unwrap();
    assert!(write_sealed_segment(dir.path(), FIRST, [barrier(9, 1)], LIMIT).is_err());
    assert_eq!(fs::read(path).unwrap(), before);
}

#[test]
fn a_shared_segment_cannot_be_added_to_a_legacy_journal_directory() {
    use crate::journal::FormattedJournal;

    let dir = TempDir::new().unwrap();
    drop(FormattedJournal::open_local(dir.path()).unwrap());
    let before: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(matches!(
        write_sealed_segment(dir.path(), FIRST, [reset(0)], LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(_)))
    ));
    let after: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    let names = |files: Vec<_>| files.into_iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(names(before), names(after));
    drop(FormattedJournal::open_local(dir.path()).unwrap());
}

#[test]
fn legacy_recovery_preserves_shared_segments_before_its_latest_snapshot() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [reset(9), reset(9)], LIMIT).unwrap();
    let shared = segment_path(dir.path(), FIRST);
    let header = SegmentHeader {
        segment_id: 2,
        is_snapshot: true,
        base: LogPoint::default(),
        last_position: LogPosition(0),
        trimmed_before: LogPosition(0),
        meta: None,
        snapshot_bytes: 0,
    };
    write_atomic_segment(dir.path(), &header, &[]).unwrap();
    let legacy = crate::journal::segment_io::segment_path(dir.path(), 2);
    let paths = [&shared, &legacy];
    let before = paths.map(|path| fs::read(path).unwrap());
    assert!(matches!(
        crate::journal::FormattedJournal::open_local(dir.path()),
        Err(LogError::Corrupt(message)) if message.contains("shared segment")
    ));
    assert_eq!(paths.map(|path| fs::read(path).unwrap()), before);

    let mut damaged = before[0].clone();
    damaged[0] ^= 1;
    for unknown in [&damaged[..], &damaged[..7], &header.encode()[..]] {
        overwrite_sealed(&shared, unknown);
        assert!(matches!(
            crate::journal::FormattedJournal::open_local(dir.path()),
            Err(LogError::Corrupt(_))
        ));
        assert_eq!(fs::read(&shared).unwrap(), unknown);
        assert_eq!(fs::read(&legacy).unwrap(), before[1]);
    }
}

#[test]
fn alternate_shared_filename_cannot_hide_an_existing_sequence() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [reset(9)], LIMIT).unwrap();
    let canonical = segment_path(dir.path(), FIRST);
    let alternate = dir.path().join("seg-00000000000000000001.log");
    let before = fs::read(&canonical).unwrap();
    fs::rename(&canonical, &alternate).unwrap();
    assert!(matches!(
        write_sealed_segment(dir.path(), FIRST, [reset(0)], LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(message)))
            if message.contains("noncanonical")
    ));
    assert!(!canonical.exists());
    assert_eq!(fs::read(alternate).unwrap(), before);
}

#[test]
fn publication_preserves_a_destination_created_during_the_write() {
    let dir = TempDir::new().unwrap();
    let restored = TempDir::new().unwrap();
    write_sealed_segment(restored.path(), FIRST, [reset(9)], LIMIT).unwrap();
    let restored = fs::read(segment_path(restored.path(), FIRST)).unwrap();
    let path = segment_path(dir.path(), FIRST);
    let records = std::iter::once_with(|| {
        assert!(!path.exists());
        fs::write(&path, &restored).unwrap();
        reset(0)
    });
    assert!(matches!(
        write_sealed_segment(dir.path(), FIRST, records, LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Io(_)))
    ));
    assert_eq!(fs::read(&path).unwrap(), restored);
    assert!(!staging_path(dir.path()).exists());
}

#[test]
fn publication_ignores_a_replaced_temporary_name_in_the_journal_root() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    let public_temp = path.with_extension("log.tmp");
    let records = std::iter::once_with(|| {
        match fs::remove_file(&public_temp) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => panic!("{err}"),
        }
        fs::write(&public_temp, reset(9).encode().unwrap()).unwrap();
        reset(0)
    });
    write_sealed_segment(dir.path(), FIRST, records, LIMIT).unwrap();
    let mut sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
    assert_eq!(records_for(&mut sealed, 0).unwrap(), [reset(0)]);
    assert!(public_temp.exists());
}

#[test]
fn publication_detects_a_replaced_private_staging_file() {
    let dir = TempDir::new().unwrap();
    let staging = staging_path(dir.path());
    let records = std::iter::once_with(|| {
        fs::remove_file(&staging).unwrap();
        fs::write(&staging, b"replacement").unwrap();
        reset(0)
    });
    assert!(matches!(
        write_sealed_segment(dir.path(), FIRST, records, LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(_)))
    ));
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert!(!staging.exists());
    write_sealed_segment(dir.path(), FIRST, [reset(0)], LIMIT).unwrap();
}

#[test]
fn publication_retries_reclaim_stale_links_without_removing_the_final_name() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [reset(9)], LIMIT).unwrap();
    let path = segment_path(dir.path(), FIRST);
    let original = fs::read(&path).unwrap();
    let staging = staging_path(dir.path());
    fs::hard_link(&path, &staging).unwrap();
    assert!(write_sealed_segment(dir.path(), FIRST, [reset(0)], LIMIT).is_err());
    assert!(!staging.exists());
    fs::hard_link(&path, &staging).unwrap();
    write_sealed_segment(dir.path(), NonZeroU64::new(2).unwrap(), [], LIMIT).unwrap();
    assert!(!staging.exists());
    assert_eq!(fs::read(path).unwrap(), original);
}

#[test]
fn an_indeterminate_publication_can_be_confirmed_without_replacing_it() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    let fail_sync = |dir: &Path| {
        assert!(path.exists());
        assert!(acquire_dir_lock(dir).is_err());
        Err(LogError::Io("injected directory sync failure".into()))
    };
    let Err(SealedWriteError::Indeterminate {
        publication,
        source: LogError::Io(message),
    }) = write_with_sync(dir.path(), FIRST, [reset(9)], LIMIT, fail_sync)
    else {
        panic!("expected indeterminate publication");
    };
    assert_eq!(message, "injected directory sync failure");
    SealedSegment::open(dir.path(), FIRST).unwrap();
    assert!(
        publication
            .confirm_with_sync(dir.path(), fail_sync)
            .is_err()
    );

    let original = fs::read(&path).unwrap();
    let parked = path.with_extension("parked");
    fs::rename(&path, &parked).unwrap();
    fs::write(&path, &original).unwrap();
    assert!(matches!(
        publication.confirm(dir.path()),
        Err(LogError::Corrupt(_))
    ));
    fs::rename(parked, &path).unwrap();
    let mut changed = original.clone();
    changed[HEADER_BYTES] ^= 1;
    overwrite_sealed(&path, changed);
    assert!(matches!(
        publication.confirm(dir.path()),
        Err(LogError::Corrupt(_))
    ));
    overwrite_sealed(&path, &original);
    let staging = staging_path(dir.path());
    fs::hard_link(&path, &staging).unwrap();
    publication
        .confirm_with_sync(dir.path(), |dir| {
            assert!(!staging.exists());
            crate::journal::segment_io::sync_dir(dir)
        })
        .unwrap();
    assert_eq!(fs::read(path).unwrap(), original);
}

#[test]
fn a_valid_foreign_control_cannot_replace_the_indexed_record() {
    let dir = TempDir::new().unwrap();
    let second = NonZeroU64::new(2).unwrap();
    let SegmentRecord::Control(mut truncate) = reset(9) else {
        unreachable!();
    };
    truncate.kind = ControlKind::Truncate;
    write_sealed_segment(dir.path(), FIRST, [reset(9), reset(7)], LIMIT).unwrap();
    write_sealed_segment(
        dir.path(),
        second,
        [SegmentRecord::Control(truncate)],
        LIMIT,
    )
    .unwrap();
    let mut other = SealedSegment::open(dir.path(), second).unwrap();
    assert_eq!(
        records_for(&mut other, 9).unwrap(),
        [SegmentRecord::Control(truncate)]
    );

    let first_path = segment_path(dir.path(), FIRST);
    let mut original = fs::read(&first_path).unwrap();
    let foreign = fs::read(segment_path(dir.path(), second)).unwrap();
    let end = usize::try_from(other.index().record_bytes().end).unwrap();
    original[HEADER_BYTES..end].copy_from_slice(&foreign[HEADER_BYTES..end]);
    overwrite_sealed(&first_path, original);

    let mut sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
    assert_eq!(records_for(&mut sealed, 7).unwrap(), [reset(7)]);
    assert!(matches!(
        records_for(&mut sealed, 9),
        Err(LogError::Corrupt(message)) if message.contains("extent digest mismatch")
    ));
}

#[test]
fn an_intact_index_from_another_segment_cannot_hide_a_partition() {
    let dir = TempDir::new().unwrap();
    let second = NonZeroU64::new(2).unwrap();
    write_sealed_segment(dir.path(), FIRST, [reset(7)], LIMIT).unwrap();
    write_sealed_segment(dir.path(), second, [reset(9)], LIMIT).unwrap();
    let first_path = segment_path(dir.path(), FIRST);
    let sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
    let area = sealed.index().record_bytes();
    let mut first = fs::read(&first_path).unwrap();
    let other = fs::read(segment_path(dir.path(), second)).unwrap();
    assert_eq!(first.len(), other.len());
    let index_start = usize::try_from(area.end).unwrap();
    first[index_start..].copy_from_slice(&other[index_start..]);
    overwrite_sealed(&first_path, first);
    assert!(matches!(
        SealedSegment::open(dir.path(), FIRST),
        Err(LogError::Corrupt(message)) if message.contains("checksum does not match the segment header")
    ));
}

#[test]
fn the_reader_does_not_repair_a_torn_sealed_footer() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [barrier(9, 1)], LIMIT).unwrap();
    let file = open_for_corruption(&segment_path(dir.path(), FIRST));
    let length = file.metadata().unwrap().len() - 1;
    file.set_len(length).unwrap();
    assert!(matches!(
        SealedSegment::open(dir.path(), FIRST),
        Err(LogError::Corrupt(_))
    ));
    assert_eq!(file.metadata().unwrap().len(), length);
}

#[test]
fn visiting_a_sealed_extent_checks_record_bounds_and_identity() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [barrier(5, 1)], LIMIT).unwrap();
    let path = segment_path(dir.path(), FIRST);
    let original = fs::read(&path).unwrap();

    for (field, replacement, expected) in [
        (
            8,
            6_u64.to_le_bytes().to_vec(),
            "does not match its STJX extent",
        ),
        (
            48,
            1024_u32.to_le_bytes().to_vec(),
            "overlaps the next STJX extent",
        ),
    ] {
        let mut bytes = original.clone();
        let start = HEADER_BYTES + field;
        bytes[start..start + replacement.len()].copy_from_slice(&replacement);
        let checksum = crc32c(&bytes[HEADER_BYTES..HEADER_BYTES + 52]);
        bytes[HEADER_BYTES + 52..HEADER_BYTES + 56].copy_from_slice(&checksum.to_le_bytes());
        overwrite_sealed(&path, bytes);
        let mut sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
        assert!(matches!(
            records_for(&mut sealed, 5), Err(LogError::Corrupt(message)) if message.contains(expected)
        ));
    }
}

#[test]
fn an_index_cannot_claim_a_position_missing_from_its_extent() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [barrier(5, 1)], LIMIT).unwrap();
    let sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
    let area = sealed.index().record_bytes();
    let extent = JournalExtent {
        partition_id: 5,
        min_position: LogPosition(1),
        max_position: LogPosition(9),
        byte_offset: area.start,
        byte_len: area.end - area.start,
    };
    let (_, digest) = sealed.index().checked_extents().unwrap().next().unwrap();
    let bad = SegmentIndex::with_digests(area.clone(), vec![extent], vec![*digest]).unwrap();
    let path = segment_path(dir.path(), FIRST);
    let mut file = open_for_corruption(&path);
    file.seek(SeekFrom::Start(area.end)).unwrap();
    let checksum = bad.write_checksummed(&mut file).unwrap();
    file.rewind().unwrap();
    file.write_all(&encode_header(FIRST, checksum)).unwrap();
    file.flush().unwrap();

    let mut sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
    assert!(matches!(
        records_for(&mut sealed, 5), Err(LogError::Corrupt(message)) if message.contains("position bounds")
    ));
}

// Corruption fixtures emulate an owner deliberately overriding the sealed file permissions.
fn open_for_corruption(path: &Path) -> File {
    let original = fs::metadata(path).unwrap().permissions();
    fs::set_permissions(path, fs::Permissions::from_mode(original.mode() | 0o200)).unwrap();
    let writer = OpenOptions::new().write(true).open(path).unwrap();
    fs::set_permissions(path, original).unwrap();
    writer
}

fn overwrite_sealed(path: &Path, bytes: impl AsRef<[u8]>) {
    let mut writer = open_for_corruption(path);
    writer.set_len(0).unwrap();
    writer.write_all(bytes.as_ref()).unwrap();
}

#[test]
fn entry_lookup_reads_only_through_the_requested_prefix() {
    let dir = TempDir::new().unwrap();
    let first = barrier(7, 1);
    let before = HEADER_BYTES as u64 + first.encode().unwrap().len() as u64;
    write_sealed_segment(dir.path(), FIRST, [first, barrier(7, 2)], LIMIT).unwrap();
    let sealed = SealedSegment::open(dir.path(), FIRST).unwrap();
    let mut writer = open_for_corruption(&segment_path(dir.path(), FIRST));
    writer.seek(SeekFrom::Start(before)).unwrap();
    writer.write_all(b"BAD!").unwrap();

    assert_eq!(
        sealed
            .entry_point_before(7, LogPosition(1), before, &|| Ok(()))
            .unwrap(),
        Some(LogPoint {
            position: LogPosition(1),
            epoch: Epoch(1)
        })
    );
    assert!(matches!(
        sealed.visit_records(|_| Ok(())),
        Err(LogError::Corrupt(message)) if message.contains("record magic")
    ));
}
