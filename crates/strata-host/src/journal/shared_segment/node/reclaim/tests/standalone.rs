use std::path::Path;

use crate::journal::segment_names::BASES_FILE;
use crate::journal::shared_segment::SealedWriteError;
use crate::journal::shared_segment::bases::BaseStore;
use crate::journal::shared_segment::writer::write_with_sync;

use super::*;

fn prepare_active_tail(dir: &TempDir) {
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
}

fn prepare_standalone_tail(dir: &TempDir) {
    prepare_active_tail(dir);
    seal_active_segment(dir.path(), SECOND, LIMIT).unwrap();
}

fn assert_missing_standalone_tail(dir: &TempDir) {
    fs::remove_file(segment_path(dir.path(), THIRD)).unwrap();
    assert!(matches!(
        NodeJournal::open(dir.path(), LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("retained suffix is missing")
    ));
    assert!(!dir.path().join(active_name(THIRD)).exists());
}

#[test]
fn acknowledged_standalone_tail_is_required_after_a_cut() {
    let dir = TempDir::new().unwrap();
    prepare_standalone_tail(&dir);
    write_sealed_segment(dir.path(), THIRD, [entry(7, 3, 2, 2)], LIMIT).unwrap();
    assert_missing_standalone_tail(&dir);
}

#[test]
fn pending_standalone_tail_retries_watermark_publication() {
    let dir = TempDir::new().unwrap();
    prepare_standalone_tail(&dir);
    let bases = dir.path().join(BASES_FILE);
    let parked = dir.path().join("parked-bases");
    let result = write_with_sync(dir.path(), THIRD, [entry(7, 3, 2, 2)], LIMIT, |locked| {
        fs::rename(&bases, &parked).unwrap();
        sync_dir(locked)
    });
    let Err(SealedWriteError::Indeterminate {
        publication,
        source: LogError::Corrupt(message),
    }) = result
    else {
        panic!("expected an indeterminate publication after losing the base table");
    };
    assert!(message.contains("changed after opening"));
    fs::rename(parked, bases).unwrap();
    publication.confirm(dir.path()).unwrap();
    publication.confirm(dir.path()).unwrap();
    assert_missing_standalone_tail(&dir);
}

#[test]
fn standalone_tail_confirmed_by_recovery_is_required_after_a_cut() {
    let dir = TempDir::new().unwrap();
    prepare_standalone_tail(&dir);
    assert!(matches!(
        write_with_sync(dir.path(), THIRD, [entry(7, 3, 2, 2)], LIMIT, |_| {
            Err(LogError::Io("injected publication sync failure".into()))
        }),
        Err(SealedWriteError::Indeterminate { .. })
    ));
    drop(SealedSegment::open_for_recovery(dir.path(), THIRD).unwrap());
    assert_missing_standalone_tail(&dir);
}

#[test]
fn standalone_restore_must_finish_the_active_tail_before_extending_it() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    prepare_active_tail(&dir);
    assert!(matches!(
        write_sealed_segment(path, THIRD, [entry(7, 3, 2, 2)], LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Io(message)))
            if message.contains("finish rotation")
    ));
    assert!(!segment_path(path, THIRD).exists());

    seal_active_segment(path, SECOND, LIMIT).unwrap();
    write_sealed_segment(path, THIRD, [entry(7, 3, 2, 2)], LIMIT).unwrap();
    assert_reopened_positions(&dir);
}

#[test]
fn standalone_restore_repairs_a_required_tail_with_only_its_end_marker() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    prepare_active_tail(&dir);
    fs::remove_file(path.join(active_name(SECOND))).unwrap();
    sync_dir(path).unwrap();
    let marker = path.join(confirmed_end_name(SECOND));
    let confirmed = fs::read(&marker).unwrap();
    assert!(matches!(
        NodeJournal::open(path, LIMIT),
        Err(LogError::Corrupt(message)) if message.contains("retained suffix is missing")
    ));

    assert!(matches!(
        write_sealed_segment(path, SECOND, [], LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(message)))
            if message.contains("confirmed prefix")
    ));
    assert!(!segment_path(path, SECOND).exists());
    assert_eq!(fs::read(&marker).unwrap(), confirmed);

    let Err(SealedWriteError::Indeterminate { publication, .. }) =
        write_with_sync(path, SECOND, [entry(7, 2, 2, 1)], LIMIT, |_| {
            Err(LogError::Io("injected publication sync failure".into()))
        })
    else {
        panic!("expected an indeterminate marker-only restore");
    };
    assert!(segment_path(path, SECOND).exists());
    assert_eq!(fs::read(&marker).unwrap(), confirmed);
    publication.confirm(path).unwrap();
    publication.confirm(path).unwrap();
    assert!(!marker.exists());
    write_sealed_segment(path, THIRD, [entry(7, 3, 2, 2)], LIMIT).unwrap();
    assert_reopened_positions(&dir);
}

#[test]
fn standalone_restore_retires_the_required_marker_before_acknowledging() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    prepare_active_tail(&dir);
    fs::remove_file(path.join(active_name(SECOND))).unwrap();
    sync_dir(path).unwrap();
    write_sealed_segment(path, SECOND, [entry(7, 2, 2, 1)], LIMIT).unwrap();
    assert!(!path.join(confirmed_end_name(SECOND)).exists());
    drop(SealedSegment::open_for_recovery(path, SECOND).unwrap());
}

#[test]
fn rotation_repairs_a_committed_successor_published_above_the_active_segment() {
    for interrupted in [false, true] {
        let dir = TempDir::new().unwrap();
        let path = dir.path();
        prepare_active_tail(&dir);
        install_sealed_copy(path, THIRD, entry(7, 3, 2, 2));
        let journal = LockedDirectory::open(path).unwrap();
        BaseStore::open(&journal)
            .unwrap()
            .advance_suffix(&journal, THIRD)
            .unwrap();
        drop(journal);

        if interrupted {
            install_sealed_copy(path, SECOND, entry(7, 2, 2, 1));
        } else {
            seal_active_segment(path, SECOND, LIMIT).unwrap();
        }
        assert_reopened_positions(&dir);
        assert!(!path.join(active_name(SECOND)).exists());
        assert!(!path.join(confirmed_end_name(SECOND)).exists());
    }
}

#[test]
fn sealing_an_already_published_tail_makes_it_required_after_a_cut() {
    let dir = TempDir::new().unwrap();
    prepare_standalone_tail(&dir);
    assert!(matches!(
        write_with_sync(dir.path(), THIRD, [entry(7, 3, 2, 2)], LIMIT, |_| {
            Err(LogError::Io("injected publication sync failure".into()))
        }),
        Err(SealedWriteError::Indeterminate { .. })
    ));

    seal_active_segment(dir.path(), THIRD, LIMIT).unwrap();
    assert_missing_standalone_tail(&dir);
}

#[test]
fn standalone_restore_cannot_extend_the_watermark_across_a_gap() {
    let dir = TempDir::new().unwrap();
    let path = dir.path();
    let fourth = THIRD.saturating_add(1);
    prepare_standalone_tail(&dir);
    assert!(matches!(
        write_sealed_segment(path, fourth, [entry(7, 4, 2, 2)], LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(_)))
    ));
    assert!(!segment_path(path, fourth).exists());
    install_sealed_copy(path, fourth, entry(7, 4, 2, 2));
    assert!(matches!(
        SealedSegment::open_for_recovery(path, fourth),
        Err(LogError::Corrupt(_))
    ));
    write_sealed_segment(path, THIRD, [entry(7, 3, 2, 2)], LIMIT).unwrap();
    drop(SealedSegment::open_for_recovery(path, fourth).unwrap());
}

fn install_sealed_copy(path: &Path, sequence: NonZeroU64, record: SegmentRecord) {
    let source = TempDir::new_in(path).unwrap();
    write_sealed_segment(source.path(), sequence, [record], LIMIT).unwrap();
    fs::rename(
        segment_path(source.path(), sequence),
        segment_path(path, sequence),
    )
    .unwrap();
    sync_dir(path).unwrap();
}

fn assert_reopened_positions(dir: &TempDir) {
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
    assert_eq!(positions, [2, 3]);
}
