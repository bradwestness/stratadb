mod context;

use std::os::unix::fs::symlink;

use strata_substrate::{Epoch, LogPosition, ReplicaMeta};
use tempfile::TempDir;

use super::*;
use crate::journal::crc32c::crc32c;
use crate::journal::segment_names::{active_name, confirmed_end_name};
use crate::journal::shared_format::{ControlKind, ControlRecord};
use crate::journal::shared_segment::{
    ActiveSegment, NodeJournal, SealedWriteError, SegmentRecord, seal_active_segment, segment_path,
    write_sealed_segment,
};

const FIRST: NonZeroU64 = NonZeroU64::MIN;
const SECOND: NonZeroU64 = FIRST.saturating_add(1);
const LIMIT: u64 = 1024;

fn base(position: u64, epoch: u64) -> JournalBase {
    JournalBase {
        point: LogPoint {
            position: LogPosition(position),
            epoch: Epoch(epoch),
        },
        checkpoint: None,
    }
}

fn bases(sequence: NonZeroU64) -> JournalBases {
    JournalBases::new(sequence, BTreeMap::from([(7, base(sequence.get(), 1))])).unwrap()
}

fn covered(sequence: NonZeroU64) -> CoveredBases {
    CoveredBases {
        table: bases(sequence),
        coverage: Coverage::Prepared {
            first_sealed: FIRST,
        },
    }
}

fn sealed(dir: &Path, sequence: NonZeroU64) {
    seal_partition(dir, sequence, 7);
}

fn seal_partition(dir: &Path, sequence: NonZeroU64, partition_id: u64) {
    let reset = SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Reset,
        partition_id,
        epoch: Epoch(1),
        point: base(sequence.get(), 1).point,
    });
    write_sealed_segment(dir, sequence, [reset], LIMIT).unwrap();
}

#[test]
fn round_trips_points_and_optional_checkpoints_in_slot_order() {
    let table = JournalBases::new(
        SECOND,
        BTreeMap::from([
            (u64::MAX, base(9, 5)),
            (
                7,
                JournalBase {
                    checkpoint: Some(LogRecoveryCheckpoint {
                        point: base(5, 3).point,
                        digest: [42; 32],
                    }),
                    ..base(6, 3)
                },
            ),
            (0, base(0, 0)),
        ]),
    )
    .unwrap();
    let covered = CoveredBases {
        table,
        coverage: Coverage::Prepared {
            first_sealed: SECOND,
        },
    };
    let encoded = codec::encode(&covered);
    assert_eq!(codec::decode(&encoded).unwrap(), covered);
    assert_eq!(u64::from_le_bytes(encoded[32..40].try_into().unwrap()), 0);
    assert_eq!(u64::from_le_bytes(encoded[112..120].try_into().unwrap()), 7);
}

#[test]
fn rejects_malformed_tables_and_noncanonical_rows() {
    let table =
        JournalBases::new(FIRST, BTreeMap::from([(7, base(1, 1)), (8, base(2, 1))])).unwrap();
    let encoded = codec::encode(&CoveredBases {
        table,
        coverage: Coverage::Prepared {
            first_sealed: FIRST,
        },
    });
    for (offset, value) in [
        (0, b'X'), // magic
        (8, 0),    // zero first sequence
        (8, 2),    // first sequence beyond boundary
        (16, 0),   // boundary
        (24, 1),   // count
        (40, 0),   // base position
        (56, 2),   // checkpoint flag
        (64, 1),   // noncanonical absent checkpoint
        (112, 7),  // duplicate slot
        (112, 6),  // descending slot
    ] {
        let mut modified = encoded.clone();
        modified[offset] = value;
        let checksum_offset = modified.len() - 4;
        let checksum = crc32c(&modified[..checksum_offset]);
        modified[checksum_offset..].copy_from_slice(&checksum.to_le_bytes());
        assert!(matches!(
            codec::decode(&modified),
            Err(LogError::Corrupt(_))
        ));
    }
    for len in 0..encoded.len() {
        assert!(matches!(
            codec::decode(&encoded[..len]),
            Err(LogError::Corrupt(_))
        ));
    }
    let mut damaged = encoded;
    damaged[8] ^= 1;
    assert!(matches!(
        codec::decode(&damaged),
        Err(LogError::Corrupt(message)) if message.contains("checksum")
    ));
    assert!(codec::file_len(u64::MAX).is_err());
    assert!(JournalBases::new(NonZeroU64::MAX, BTreeMap::new()).is_err());
}

#[test]
fn committed_table_requires_a_suffix_watermark_above_the_cut() {
    let table = bases(FIRST);
    let covered = CoveredBases {
        table,
        coverage: Coverage::Committed {
            suffix_through: SECOND,
        },
    };
    let mut bytes = codec::encode(&covered);
    assert_eq!(codec::decode(&bytes).unwrap(), covered);

    let checksum_offset = bytes.len() - 4;
    bytes[8..16].copy_from_slice(&FIRST.get().to_le_bytes());
    let checksum = crc32c(&bytes[..checksum_offset]);
    bytes[checksum_offset..].copy_from_slice(&checksum.to_le_bytes());
    assert!(matches!(
        codec::decode(&bytes),
        Err(LogError::Corrupt(message)) if message.contains("coverage sequence")
    ));
}

#[test]
fn node_confirms_monotonic_sealed_boundaries_and_keeps_replaying_records() {
    let dir = TempDir::new().unwrap();
    sealed(dir.path(), FIRST);
    sealed(dir.path(), SECOND);
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(journal.load_bases().unwrap(), None);
    let active = SECOND.saturating_add(1);
    assert!(matches!(
        journal.save_bases(bases(active)),
        Err(SaveBasesError::UnsealedBoundary { sequence }) if sequence == active
    ));
    assert!(!dir.path().join(BASES_FILE).exists());

    journal.save_bases(bases(FIRST)).unwrap();
    let path = dir.path().join(BASES_FILE);
    let first_version = fs::metadata(&path).unwrap();
    journal.save_bases(bases(FIRST)).unwrap();
    assert!(same_file_version(
        &first_version,
        &fs::metadata(&path).unwrap()
    ));
    journal.save_bases(bases(SECOND)).unwrap();
    assert!(journal.save_bases(bases(FIRST)).is_err());
    let conflict = JournalBases::new(SECOND, BTreeMap::new()).unwrap();
    assert!(journal.save_bases(conflict).is_err());
    drop(journal);

    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(journal.load_bases().unwrap(), Some(&bases(SECOND)));
    let mut points = Vec::new();
    journal
        .visit_partition(7, |record| {
            let SegmentRecord::Control(record) = record else {
                panic!("expected a reset")
            };
            points.push(record.point);
            Ok(())
        })
        .unwrap();
    assert_eq!(points, [base(1, 1).point, base(2, 1).point]);
}

#[test]
fn reopen_selects_the_visible_complete_table_after_a_publication_error() {
    for renamed in [false, true] {
        let dir = TempDir::new().unwrap();
        let journal = LockedDirectory::open(dir.path()).unwrap();
        let mut store = BaseStore::open(&journal).unwrap();
        store.save(&journal, covered(FIRST)).unwrap();
        let result = store.save_with(&journal, covered(SECOND), |journal, path, bytes| {
            // Inject failure before rename or after rename while confirmation is uncertain.
            let staging = Staging::open(journal.path()).unwrap();
            fs::write(staging.path(), bytes).unwrap();
            fs::File::open(staging.path()).unwrap().sync_all().unwrap();
            if renamed {
                fs::rename(staging.path(), path).unwrap();
            }
            Err(LogError::Io("injected publication failure".into()))
        });
        assert!(result.is_err());
        assert!(store.load(&journal).is_err());
        assert!(store.save(&journal, covered(SECOND)).is_err());

        let mut reopened = BaseStore::open(&journal).unwrap();
        let expected = covered(if renamed { SECOND } else { FIRST });
        assert_eq!(reopened.load(&journal).unwrap(), Some(&expected));
        reopened.save(&journal, covered(SECOND)).unwrap();
        assert_eq!(reopened.load(&journal).unwrap(), Some(&covered(SECOND)));
    }
}

#[test]
fn rejects_missing_covered_segments_and_nonregular_or_damaged_bases() {
    let dir = TempDir::new().unwrap();
    sealed(dir.path(), FIRST);
    let path = dir.path().join(BASES_FILE);
    symlink("absent", &path).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("regular file")
    ));
    fs::remove_file(&path).unwrap();
    fs::write(&path, b"partial table").unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("table length")
    ));
    fs::remove_file(&path).unwrap();

    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    journal.save_bases(bases(FIRST)).unwrap();
    drop(journal);
    fs::remove_file(segment_path(dir.path(), FIRST)).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("missing sealed sequence 1")
    ));
}

#[test]
fn sealed_restore_rejects_prepending_to_a_published_base_table() {
    let dir = TempDir::new().unwrap();
    let prepend = FIRST.saturating_add(3);
    let first = prepend.saturating_add(1);
    let boundary = first.saturating_add(1);
    sealed(dir.path(), first);
    sealed(dir.path(), boundary);

    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    let table = bases(boundary);
    journal.save_bases(table.clone()).unwrap();
    drop(journal);

    let result = write_sealed_segment(dir.path(), prepend, [], LIMIT);
    assert!(
        matches!(
            result,
            Err(SealedWriteError::BeforePublication(LogError::Io(ref message)))
                if message.contains("first sealed sequence 5")
        ),
        "unexpected restore result: {result:?}"
    );
    assert!(!segment_path(dir.path(), prepend).exists());

    let journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(journal.load_bases().unwrap(), Some(&table));
}

#[test]
fn active_open_rejects_sequences_before_the_published_boundary() {
    let dir = TempDir::new().unwrap();
    let prepend = FIRST.saturating_add(3);
    let boundary = prepend.saturating_add(1);
    sealed(dir.path(), boundary);
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    let table = bases(boundary);
    journal.save_bases(table.clone()).unwrap();
    drop(journal);
    seal_active_segment(dir.path(), boundary.saturating_add(1), LIMIT).unwrap();

    assert!(matches!(
        ActiveSegment::open(dir.path(), prepend, LIMIT),
        Err(LogError::Io(message)) if message.contains("sealed boundary 5")
    ));
    assert!(!dir.path().join(active_name(prepend)).exists());
    assert!(!dir.path().join(confirmed_end_name(prepend)).exists());
    assert!(!segment_path(dir.path(), prepend).exists());
    let journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(journal.load_bases().unwrap(), Some(&table));
}

#[test]
fn rotation_preserves_the_covered_boundary_and_can_retire_a_sealed_copy() {
    let dir = TempDir::new().unwrap();
    let boundary = SECOND;
    write_sealed_segment(dir.path(), boundary, [], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    let table = JournalBases::new(boundary, BTreeMap::new()).unwrap();
    journal.save_bases(table.clone()).unwrap();
    drop(journal);
    seal_active_segment(dir.path(), boundary.saturating_add(1), LIMIT).unwrap();

    let legacy = TempDir::new().unwrap();
    drop(ActiveSegment::open(legacy.path(), boundary, LIMIT).unwrap());
    let active = dir.path().join(active_name(boundary));
    let marker = dir.path().join(confirmed_end_name(boundary));
    fs::copy(legacy.path().join(active_name(boundary)), &active).unwrap();
    fs::copy(legacy.path().join(confirmed_end_name(boundary)), &marker).unwrap();
    let sealed = segment_path(dir.path(), boundary);
    let saved = legacy.path().join("saved.log");
    fs::rename(&sealed, &saved).unwrap();

    assert!(matches!(
        seal_active_segment(dir.path(), boundary, LIMIT),
        Err(LogError::Io(message)) if message.contains("sealed boundary 2")
    ));
    assert!(!sealed.exists());
    assert!(active.is_file());
    assert!(marker.is_file());

    fs::rename(saved, sealed).unwrap();
    seal_active_segment(dir.path(), boundary, LIMIT).unwrap();
    assert!(!active.exists());
    assert!(!marker.exists());
    let journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(journal.load_bases().unwrap(), Some(&table));
}

#[test]
fn reopen_requires_all_covered_segments_and_accepts_exact_sequence_restores() {
    let dir = TempDir::new().unwrap();
    let first = FIRST.saturating_add(4);
    let middle = first.saturating_add(1);
    let boundary = middle.saturating_add(1);
    sealed(dir.path(), first);
    seal_partition(dir.path(), middle, 8);
    seal_partition(dir.path(), boundary, 8);
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    let first_base = base(first.get(), 1);
    let table = JournalBases::new(
        boundary,
        BTreeMap::from([(7, first_base), (8, base(boundary.get(), 1))]),
    )
    .unwrap();
    let promise = ReplicaMeta {
        promised_epoch: Epoch(1),
        min_witness_point: first_base.point,
    };
    journal.save_replica_meta(7, &promise).unwrap();
    journal.save_bases(table.clone()).unwrap();
    drop(journal);

    let journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(journal.load_bases().unwrap(), Some(&table));
    assert_eq!(
        journal.load_replica_meta(7).unwrap().as_ref(),
        Some(&promise)
    );
    drop(journal);

    let sequence = boundary.saturating_add(1);
    let active = dir.path().join(active_name(sequence));
    let marker = dir.path().join(confirmed_end_name(sequence));
    let tail = b"unconfirmed tail";
    OpenOptions::new()
        .append(true)
        .open(&active)
        .unwrap()
        .write_all(tail)
        .unwrap();
    let active_bytes = fs::read(&active).unwrap();
    let marker_bytes = fs::read(&marker).unwrap();
    for (missing, partition, reason) in [
        (first, 7, "first sealed sequence 5"),
        (middle, 8, "sequence gap"),
        (boundary, 8, "missing sealed sequence 7"),
    ] {
        fs::remove_file(segment_path(dir.path(), missing)).unwrap();
        assert!(matches!(
            NodeJournal::open(dir.path(), LIMIT),
            Err(LogError::Corrupt(ref message)) if message.contains(reason)
        ));
        assert!(
            matches!(
                ActiveSegment::open(dir.path(), sequence, LIMIT),
                Err(LogError::Corrupt(ref message)) if message.contains(reason)
            ),
            "standalone active reopen must reject missing covered sequence {missing}"
        );
        assert_eq!(fs::read(&active).unwrap(), active_bytes);
        assert_eq!(fs::read(&marker).unwrap(), marker_bytes);
        seal_partition(dir.path(), missing, partition);
    }

    let writer = ActiveSegment::open(dir.path(), sequence, LIMIT).unwrap();
    assert_eq!(writer.discarded_tail_bytes(), tail.len() as u64);
    drop(writer);
    let journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    assert_eq!(journal.load_bases().unwrap(), Some(&table));
    assert_eq!(journal.load_replica_meta(7).unwrap(), Some(promise));
}

#[test]
fn formatted_journal_rejects_a_stranded_shared_bases_file() {
    let dir = TempDir::new().unwrap();
    fs::write(dir.path().join(BASES_FILE), codec::encode(&covered(FIRST))).unwrap();
    assert!(matches!(
        crate::journal::FormattedJournal::open_local(dir.path()),
        Err(LogError::Corrupt(message)) if message.contains(BASES_FILE)
    ));
    assert!(!segment_path(dir.path(), FIRST).exists());
}
