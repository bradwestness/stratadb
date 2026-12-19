use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};

use strata_substrate::{Epoch, LogPoint};
use tempfile::TempDir;

use super::*;
use crate::journal::NodeJournal;
use crate::journal::segment_names::{BASES_FILE, active_name};
use crate::journal::shared_format::{CONTROL_RECORD_BYTES, ControlKind, ControlRecord};
use crate::journal::shared_segment::bases::{BaseStore, Coverage, CoveredBases, JournalBases};
use crate::journal::shared_segment::staging::Staging;
use crate::journal::shared_segment::{
    ActiveSegment, SealedSegment, SegmentRecord, seal_active_segment, write_sealed_segment,
};

const FIRST: NonZeroU64 = NonZeroU64::MIN;
const LAST: NonZeroU64 = NonZeroU64::MIN.saturating_add(1);
const LIMIT: u64 = 64 * 1024 * 1024;

#[test]
fn node_open_reports_malformed_split_intents_as_corruption() {
    let dir = TempDir::new().unwrap();
    let intent = dir.path().join(INTENT_NAME);
    fs::write(&intent, []).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("shared journal split intent")
    ));
    fs::remove_file(&intent).unwrap();
    fs::create_dir(&intent).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains(INTENT_NAME)
    ));
}

fn reset(partition_id: u64) -> SegmentRecord {
    SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Reset,
        partition_id,
        epoch: Epoch(1),
        point: LogPoint::default(),
    })
}

fn install_legacy_prefix(dir: &Path, sequence: NonZeroU64) -> u64 {
    drop(ActiveSegment::open(dir, sequence, LIMIT).unwrap());
    let journal = LockedDirectory::open(dir).unwrap();
    let mut file = OpenOptions::new()
        .append(true)
        .open(dir.join(active_name(sequence)))
        .unwrap();
    let first = reset(1).encode().unwrap();
    let other = reset(2).encode().unwrap();
    let mut out = BufWriter::new(&mut file);
    for run in 0..MAX_CHECKED_EXTENTS {
        let frame = if run % 2 == 0 { &first } else { &other };
        out.write_all(frame).unwrap();
    }
    out.write_all(&reset(3).encode().unwrap()).unwrap();
    let end = RECORD_START + (MAX_CHECKED_EXTENTS as u64 + 1) * CONTROL_RECORD_BYTES as u64;
    // A complete but unconfirmed record must also stay out of the split.
    out.write_all(&reset(4).encode().unwrap()).unwrap();
    out.flush().unwrap();
    drop(out);
    file.sync_data().unwrap();

    let staging = Staging::open(journal.path()).unwrap();
    ConfirmedEnd::new(journal.path(), sequence)
        .publish(&journal, &staging, end)
        .unwrap();
    end
}

#[test]
fn splits_and_resumes_a_pre_upgrade_prefix_with_the_maximum_record_byte_limit() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let end = install_legacy_prefix(path, FIRST);
    let next = LAST.saturating_add(1);
    write_sealed_segment(path, next.saturating_add(1), [reset(5)], LIMIT).unwrap();
    let active_path = path.join(active_name(FIRST));
    let marker = ConfirmedEnd::new(path, FIRST);
    let original_len = active_path.metadata().unwrap().len();
    assert!(matches!(
        seal_active_segment(path, FIRST, LIMIT),
        Err(LogError::Io(message)) if message.contains("extent limit")
            && message.contains("seal_active_segment_split")
    ));
    assert!(!segment_path(path, FIRST).exists());
    assert_eq!(active_path.metadata().unwrap().len(), original_len);
    assert_eq!(marker.read().unwrap(), Some(end));

    let journal = LockedDirectory::open(path).unwrap();
    let interrupted = Split::new(&journal, FIRST, LAST, u64::MAX).run(|id| {
        assert_eq!(id, FIRST);
        Err(LogError::Io("interrupted after first output".into()))
    });
    assert!(matches!(interrupted, Err(LogError::Io(message)) if message.contains("interrupted")));
    drop(journal);

    assert_eq!(active_path.metadata().unwrap().len(), original_len);
    assert_eq!(marker.read().unwrap(), Some(end));
    assert!(path.join(INTENT_NAME).exists());
    assert!(segment_path(path, FIRST).exists());
    assert!(!segment_path(path, LAST).exists());
    assert_split_blocks_journal_access(path);
    assert!(matches!(
        seal_active_segment_split(path, FIRST, next, u64::MAX),
        Err(LogError::Io(message)) if message.contains("resume")
    ));

    seal_active_segment_split(path, FIRST, LAST, u64::MAX).unwrap();
    assert!(!active_path.exists());
    assert_eq!(marker.read().unwrap(), None);
    assert!(!path.join(INTENT_NAME).exists());
    let copy = SealedSegment::open_for_recovery(path, FIRST).unwrap();
    assert_eq!(
        copy.index.checked_extents().unwrap().count(),
        MAX_CHECKED_EXTENTS
    );
    assert_eq!(
        copy.index.record_bytes().end,
        end - CONTROL_RECORD_BYTES as u64
    );
    drop(copy);
    let mut tail = SealedSegment::open_for_recovery(path, LAST).unwrap();
    assert_eq!(
        tail.index.record_bytes().end,
        RECORD_START + CONTROL_RECORD_BYTES as u64
    );
    let mut found = Vec::new();
    tail.visit_partition(3, |record| {
        found.push(record);
        Ok(())
    })
    .unwrap();
    assert_eq!(found, [reset(3)]);
    drop(ActiveSegment::open(path, next, LIMIT).unwrap());
}

fn assert_split_blocks_journal_access(path: &Path) {
    assert!(matches!(
        NodeJournal::open(path, LIMIT),
        Err(LogError::Io(message)) if message.contains("resume the interrupted shared journal split")
    ));
    assert!(ActiveSegment::open(path, FIRST, LIMIT).is_err());
    assert!(SealedSegment::open(path, FIRST).is_err());
    assert!(SealedSegment::open_for_recovery(path, FIRST).is_err());
    assert!(seal_active_segment(path, FIRST, LIMIT).is_err());
}

#[test]
fn split_cleanup_requires_all_verified_outputs_after_the_active_file_is_gone() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let journal = LockedDirectory::open(path).unwrap();
    let end = RECORD_START + 2 * CONTROL_RECORD_BYTES as u64;
    let staging = Staging::open(journal.path()).unwrap();
    let marker = ConfirmedEnd::new(path, FIRST);
    marker.publish(&journal, &staging, end).unwrap();
    Intent {
        first: FIRST.get(),
        output_last: LAST.get(),
        last: LAST.get(),
        end,
        next: None,
    }
    .publish(&journal)
    .unwrap();
    drop(journal);

    // Install sealed outputs the same way as an interrupted split.
    let source = TempDir::new().unwrap();
    for id in [FIRST, LAST] {
        write_sealed_segment(source.path(), id, [reset(id.get())], LIMIT).unwrap();
    }
    fs::hard_link(
        segment_path(source.path(), FIRST),
        segment_path(path, FIRST),
    )
    .unwrap();
    assert!(matches!(
        seal_active_segment_split(path, FIRST, LAST, LIMIT),
        Err(LogError::Corrupt(_))
    ));
    assert_eq!(marker.read().unwrap(), Some(end));
    assert!(path.join(INTENT_NAME).exists());

    fs::hard_link(segment_path(source.path(), LAST), segment_path(path, LAST)).unwrap();
    seal_active_segment_split(path, FIRST, LAST, LIMIT).unwrap();
    assert_eq!(marker.read().unwrap(), None);
    assert!(!path.join(INTENT_NAME).exists());
    seal_active_segment_split(path, FIRST, LAST, LIMIT).unwrap();
}

#[test]
fn splits_a_legacy_prefix_with_an_occupied_successor_in_replay_order() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    install_legacy_prefix(path, FIRST);
    let third = LAST.saturating_add(1);
    let fourth = third.saturating_add(1);
    let sixth = fourth.saturating_add(2);
    for (sequence, partition) in [(LAST, 6), (third, 7), (sixth, 8)] {
        write_sealed_segment(path, sequence, [reset(partition)], LIMIT).unwrap();
    }

    assert!(matches!(
        seal_active_segment_split(path, FIRST, LAST, LIMIT),
        Err(LogError::Io(message)) if message == "split requires last sequence 4"
    ));
    assert!(!path.join(INTENT_NAME).exists());
    assert_partition(path, LAST, 6);
    assert_partition(path, third, 7);
    assert!(!segment_path(path, fourth).exists());

    seal_active_segment_split(path, FIRST, fourth, LIMIT).unwrap();
    assert!(!path.join(active_name(FIRST)).exists());
    assert_partition(path, LAST, 3);
    assert_partition(path, third, 6);
    assert_partition(path, fourth, 7);
    assert_partition(path, sixth, 8);
    seal_active_segment_split(path, FIRST, fourth, LIMIT).unwrap();
    drop(ActiveSegment::open(path, sixth.saturating_add(1), LIMIT).unwrap());
}

#[test]
fn split_cannot_relocate_a_covered_sealed_successor() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let end = install_legacy_prefix(path, FIRST);
    write_sealed_segment(path, LAST, [], LIMIT).unwrap();
    let journal = LockedDirectory::open(path).unwrap();
    BaseStore::open(&journal)
        .unwrap()
        .save(
            &journal,
            CoveredBases {
                table: JournalBases::new(LAST, BTreeMap::new()).unwrap(),
                coverage: Coverage::Prepared { first_sealed: LAST },
            },
        )
        .unwrap();
    drop(journal);

    let displaced = LAST.saturating_add(1);
    assert!(matches!(
        seal_active_segment_split(path, FIRST, displaced, LIMIT),
        Err(LogError::Io(message)) if message.contains("sealed boundary 2")
    ));
    assert!(!path.join(INTENT_NAME).exists());
    assert!(!segment_path(path, FIRST).exists());
    assert!(!segment_path(path, displaced).exists());
    assert!(segment_path(path, LAST).is_file());
    assert!(path.join(active_name(FIRST)).is_file());
    assert_eq!(ConfirmedEnd::new(path, FIRST).read().unwrap(), Some(end));
}

#[test]
fn split_requires_the_original_committed_successor_before_reusing_its_sequence() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let third = LAST.saturating_add(1);
    let fourth = third.saturating_add(1);
    let end = install_legacy_prefix(path, LAST);
    write_sealed_segment(path, third, [reset(6)], LIMIT).unwrap();
    let journal = LockedDirectory::open(path).unwrap();
    BaseStore::open(&journal)
        .unwrap()
        .save(
            &journal,
            CoveredBases {
                table: JournalBases::new(FIRST, BTreeMap::new()).unwrap(),
                coverage: Coverage::Committed {
                    suffix_through: third,
                },
            },
        )
        .unwrap();
    drop(journal);
    fs::remove_file(segment_path(path, third)).unwrap();

    assert!(matches!(
        seal_active_segment_split(path, LAST, third, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("retained suffix is missing")
    ));
    assert!(!path.join(INTENT_NAME).exists());
    assert!(!segment_path(path, LAST).exists());
    assert!(!segment_path(path, third).exists());
    assert_eq!(ConfirmedEnd::new(path, LAST).read().unwrap(), Some(end));

    write_sealed_segment(path, third, [reset(6)], LIMIT).unwrap();
    let journal = LockedDirectory::open(path).unwrap();
    let interrupted = Split::new(&journal, LAST, fourth, LIMIT).run(|id| {
        assert_eq!(id, LAST);
        Err(LogError::Io("interrupted after first output".into()))
    });
    assert!(matches!(interrupted, Err(LogError::Io(message)) if message.contains("interrupted")));
    drop(journal);
    assert!(path.join(INTENT_NAME).exists());
    assert!(!segment_path(path, third).exists());
    seal_active_segment_split(path, LAST, fourth, LIMIT).unwrap();
    assert_partition(path, third, 3);
    assert_partition(path, fourth, 6);
}

#[test]
fn split_retry_without_intent_requires_a_consecutive_sealed_suffix() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let third = LAST.saturating_add(1);
    let fourth = third.saturating_add(1);
    let fifth = fourth.saturating_add(1);
    for id in [LAST, fourth, fifth] {
        write_sealed_segment(path, id, [reset(id.get())], LIMIT).unwrap();
    }
    let journal = LockedDirectory::open(path).unwrap();
    BaseStore::open(&journal)
        .unwrap()
        .save(
            &journal,
            CoveredBases {
                table: JournalBases::new(FIRST, BTreeMap::new()).unwrap(),
                coverage: Coverage::Committed {
                    suffix_through: LAST,
                },
            },
        )
        .unwrap();
    drop(journal);

    let bases_path = path.join(BASES_FILE);
    let before = fs::read(&bases_path).unwrap();
    assert!(matches!(
        seal_active_segment_split(path, fourth, fifth, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("sequence gap")
    ));
    assert_eq!(fs::read(&bases_path).unwrap(), before);

    // Remove the incomplete restore so an earlier active segment can be opened.
    let parked = TempDir::new_in(path).unwrap();
    for id in [fourth, fifth] {
        fs::rename(segment_path(path, id), segment_path(parked.path(), id)).unwrap();
    }
    drop(ActiveSegment::open(path, third, LIMIT).unwrap());
    for id in [fourth, fifth] {
        fs::rename(segment_path(parked.path(), id), segment_path(path, id)).unwrap();
    }
    let before = fs::read(&bases_path).unwrap();
    assert!(matches!(
        seal_active_segment_split(path, fourth, fifth, LIMIT),
        Err(LogError::Io(message)) if message.contains("finish rotation")
    ));
    assert_eq!(fs::read(&bases_path).unwrap(), before);
    seal_active_segment(path, third, LIMIT).unwrap();
    seal_active_segment_split(path, fourth, fifth, LIMIT).unwrap();
    let journal = LockedDirectory::open(path).unwrap();
    let bases = BaseStore::open(&journal).unwrap();
    assert_eq!(
        bases.load(&journal).unwrap().unwrap().coverage,
        Coverage::Committed {
            suffix_through: fifth
        }
    );
}

#[test]
fn resumes_after_removing_a_relocated_source_before_advancing_the_cursor() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let end = install_legacy_prefix(path, FIRST);
    let third = LAST.saturating_add(1);
    let fourth = third.saturating_add(1);
    write_sealed_segment(path, LAST, [reset(6)], LIMIT).unwrap();
    write_sealed_segment(path, third, [reset(7)], LIMIT).unwrap();

    let journal = LockedDirectory::open(path).unwrap();
    let split = Split::new(&journal, FIRST, fourth, LIMIT);
    let intent = split.begin(LAST.get(), end).unwrap();
    let next = intent.next.unwrap();
    assert_eq!((next.source, next.destination), (third, fourth));
    next.run(&journal).unwrap();
    drop(journal);

    assert!(!segment_path(path, third).exists());
    assert!(SealedSegment::open_for_recovery(path, fourth).is_err());
    assert!(write_sealed_segment(path, third, [reset(8)], LIMIT).is_err());
    seal_active_segment_split(path, FIRST, fourth, LIMIT).unwrap();
    assert_partition(path, LAST, 3);
    assert_partition(path, third, 6);
    assert_partition(path, fourth, 7);
}

fn assert_partition(path: &Path, sequence: NonZeroU64, partition: u64) {
    let mut segment = SealedSegment::open_for_recovery(path, sequence).unwrap();
    let mut seen = Vec::new();
    segment
        .visit_partition(partition, |record| {
            seen.push(record);
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, [reset(partition)]);
}
