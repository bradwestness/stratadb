use std::os::unix::fs::{DirBuilderExt, FileExt};
use std::time::Duration;

use super::super::writer::write_with_link;
use super::*;

#[test]
fn recovery_reconciles_and_syncs_visible_publication_without_a_handle() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    let staging = staging_path(dir.path());
    // Leave the names a replacement process could see after a crash at publication.
    let result = write_with_sync(dir.path(), FIRST, [reset(9)], LIMIT, |_| {
        fs::hard_link(&path, &staging).unwrap();
        Err(LogError::Io(
            "publication interrupted before directory sync".into(),
        ))
    });
    assert!(matches!(
        result,
        Err(SealedWriteError::Indeterminate { .. })
    ));
    drop(result);
    assert_eq!(
        records_for(&mut SealedSegment::open(dir.path(), FIRST).unwrap(), 9).unwrap(),
        [reset(9)]
    );
    assert!(staging.exists());

    let error = SealedSegment::recover_with_sync(dir.path(), FIRST, |dir| {
        assert!(acquire_dir_lock(dir).is_err());
        assert!(!staging.exists());
        assert!(path.exists());
        Err(LogError::Io("injected recovery sync failure".into()))
    });
    assert!(matches!(error, Err(LogError::Io(message)) if message.contains("recovery sync")));
    let mut recovered = SealedSegment::open_for_recovery(dir.path(), FIRST).unwrap();
    assert_eq!(records_for(&mut recovered, 9).unwrap(), [reset(9)]);
}

#[test]
fn recovery_rechecks_the_final_inode_after_sync() {
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [reset(9)], LIMIT).unwrap();
    let path = segment_path(dir.path(), FIRST);
    let result = SealedSegment::recover_with_sync(dir.path(), FIRST, |dir| {
        fs::rename(&path, path.with_extension("parked")).unwrap();
        fs::copy(path.with_extension("parked"), &path).unwrap();
        sync_dir(dir)
    });
    assert!(
        matches!(result, Err(LogError::Corrupt(message)) if message.contains("changed during recovery"))
    );
}

#[test]
fn alternate_sequence_name_during_streaming_blocks_publication() {
    let dir = TempDir::new().unwrap();
    let alternate = dir.path().join("seg-00000000000000000001.log");
    let restored = TempDir::new().unwrap();
    write_sealed_segment(restored.path(), FIRST, [reset(9)], LIMIT).unwrap();
    let records = std::iter::once_with(|| {
        fs::copy(segment_path(restored.path(), FIRST), &alternate).unwrap();
        reset(0)
    });
    assert!(matches!(
        write_sealed_segment(dir.path(), FIRST, records, LIMIT),
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(message))) if message.contains("noncanonical")
    ));
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert!(!staging_path(dir.path()).exists());
    assert_eq!(
        fs::read(&alternate).unwrap(),
        fs::read(segment_path(restored.path(), FIRST)).unwrap()
    );
}

#[test]
fn alternate_sequence_name_after_link_blocks_confirmation_and_recovery() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    let alternate = dir.path().join("seg-00000000000000000001.log");
    let result = write_with_sync(dir.path(), FIRST, [reset(9)], LIMIT, |dir| {
        fs::hard_link(&path, &alternate).unwrap();
        sync_dir(dir)
    });
    let Err(SealedWriteError::Indeterminate {
        publication,
        source: LogError::Corrupt(message),
    }) = result
    else {
        panic!("expected indeterminate publication");
    };
    assert!(message.contains("noncanonical"));
    assert!(matches!(
        publication.confirm(dir.path()),
        Err(LogError::Corrupt(_))
    ));
    assert!(matches!(
        SealedSegment::open_for_recovery(dir.path(), FIRST),
        Err(LogError::Corrupt(_))
    ));
    fs::remove_file(alternate).unwrap();
    publication.confirm(dir.path()).unwrap();
}

#[test]
fn publication_and_confirmation_reject_corruption_during_directory_sync() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    let mut original = Vec::new();
    let result = write_with_sync(dir.path(), FIRST, [reset(9)], LIMIT, |dir| {
        assert!(fs::metadata(&path).unwrap().permissions().readonly());
        original = fs::read(&path).unwrap();
        corrupt_body(&path, &original);
        sync_dir(dir)
    });
    let Err(SealedWriteError::Indeterminate {
        publication,
        source: LogError::Corrupt(_),
    }) = result
    else {
        panic!("expected indeterminate publication");
    };
    overwrite_sealed(&path, &original);
    assert!(matches!(
        publication.confirm_with_sync(dir.path(), |dir| {
            corrupt_body(&path, &original);
            sync_dir(dir)
        }),
        Err(LogError::Corrupt(_))
    ));
    overwrite_sealed(&path, &original);
    publication.confirm(dir.path()).unwrap();
}

fn corrupt_body(path: &Path, original: &[u8]) {
    let mut changed = original.to_vec();
    changed[HEADER_BYTES] ^= 1;
    overwrite_sealed(path, changed);
}

#[test]
fn publication_and_confirmation_reject_bytes_restored_after_sync() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    let change_during_sync = |dir: &Path| {
        let expected = fs::read(&path).unwrap()[HEADER_BYTES];
        let writer = open_for_corruption(&path);
        let offset = HEADER_BYTES as u64;
        let modified = writer.metadata().unwrap().modified().unwrap();
        writer.write_all_at(&[expected ^ 1], offset).unwrap();
        writer.sync_all().unwrap();
        sync_dir(dir)?;
        writer.write_all_at(&[expected], offset).unwrap();
        writer
            .set_modified(modified + Duration::from_secs(1))
            .unwrap();
        Ok(())
    };
    let Err(SealedWriteError::Indeterminate {
        publication,
        source: LogError::Corrupt(_),
    }) = write_with_sync(dir.path(), FIRST, [reset(9)], LIMIT, change_during_sync)
    else {
        panic!("expected indeterminate publication");
    };
    assert!(matches!(
        publication.confirm_with_sync(dir.path(), change_during_sync),
        Err(LogError::Corrupt(_))
    ));
    publication.confirm(dir.path()).unwrap();
}

#[test]
fn replacing_the_staging_directory_preserves_its_replacement_file() {
    let dir = TempDir::new().unwrap();
    let staged = staging_path(dir.path());
    let staging = staged.parent().unwrap();
    let parked = dir.path().join("parked");
    let records = std::iter::once_with(|| {
        fs::rename(staging, &parked).unwrap();
        fs::DirBuilder::new().mode(0o700).create(staging).unwrap();
        fs::write(&staged, b"replacement").unwrap();
        reset(9)
    });
    let result = write_sealed_segment(dir.path(), FIRST, records, LIMIT);
    assert_eq!(fs::read(&staged).unwrap(), b"replacement");
    assert!(!parked.join("segment").exists());
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert!(matches!(
        result,
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(_)))
    ));
}

#[test]
fn confirmation_stays_in_the_staging_directory_pinned_by_the_writer() {
    let dir = TempDir::new().unwrap();
    let staged = staging_path(dir.path());
    let staging = staged.parent().unwrap();
    let parked = dir.path().join("parked");
    let Err(SealedWriteError::Indeterminate { publication, .. }) =
        write_with_sync(dir.path(), FIRST, [reset(9)], LIMIT, |_| {
            fs::hard_link(segment_path(dir.path(), FIRST), &staged).unwrap();
            fs::rename(staging, &parked).unwrap();
            fs::DirBuilder::new().mode(0o700).create(staging).unwrap();
            fs::write(&staged, b"replacement").unwrap();
            Err(LogError::Io("injected directory sync failure".into()))
        })
    else {
        panic!("expected indeterminate publication");
    };
    publication.confirm(dir.path()).unwrap();
    assert_eq!(fs::read(staged).unwrap(), b"replacement");
    assert!(!parked.join("segment").exists());
}

#[test]
fn a_reported_link_error_with_visible_inode_is_finalized() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    write_with_link(
        dir.path(),
        FIRST,
        [reset(9)],
        LIMIT,
        |dir| {
            assert!(path.exists());
            assert!(!staging_path(dir).exists());
            sync_dir(dir)
        },
        |dir, file, id| {
            dir.link(file, id)?;
            Err(LogError::Io("lost link acknowledgement".into()))
        },
    )
    .unwrap();
    let mut segment = SealedSegment::open_for_recovery(dir.path(), FIRST).unwrap();
    assert_eq!(records_for(&mut segment, 9).unwrap(), [reset(9)]);
}

#[test]
fn an_unresolved_link_error_preserves_staging_and_a_confirmation_handle() {
    let dir = TempDir::new().unwrap();
    let path = segment_path(dir.path(), FIRST);
    let staging = staging_path(dir.path());
    let result = write_with_link(
        dir.path(),
        FIRST,
        [reset(9)],
        LIMIT,
        |_| panic!("cannot finalize an unverified link"),
        |_, _, _| Err(LogError::Io("link outcome unknown".into())),
    );
    let Err(SealedWriteError::Indeterminate {
        publication,
        source: LogError::Io(message),
    }) = result
    else {
        panic!("expected indeterminate publication");
    };
    assert_eq!(message, "link outcome unknown");
    assert!(!path.exists());
    assert!(publication.confirm(dir.path()).is_err());
    assert!(staging.exists());

    // Model the published link becoming observable after the ambiguous reply.
    fs::hard_link(&staging, &path).unwrap();
    publication.confirm(dir.path()).unwrap();
    assert!(!staging.exists());
}

#[test]
fn the_final_link_uses_the_pinned_file_even_if_staging_is_substituted() {
    let dir = TempDir::new().unwrap();
    let staging = staging_path(dir.path());
    let parked = dir.path().join("parked");
    write_with_link(
        dir.path(),
        FIRST,
        [reset(9)],
        LIMIT,
        sync_dir,
        |dir, file, id| {
            fs::rename(&staging, &parked).unwrap();
            fs::write(&staging, b"substituted stage").unwrap();
            dir.link(file, id)
        },
    )
    .unwrap();
    let mut segment = SealedSegment::open_for_recovery(dir.path(), FIRST).unwrap();
    assert_eq!(records_for(&mut segment, 9).unwrap(), [reset(9)]);
    assert_eq!(
        fs::read(segment_path(dir.path(), FIRST)).unwrap(),
        fs::read(&parked).unwrap()
    );
}

#[test]
fn the_final_link_stays_in_the_directory_held_under_lock() {
    let parent = TempDir::new().unwrap();
    let original = parent.path().join("journal");
    let parked = parent.path().join("parked");
    fs::create_dir(&original).unwrap();
    let result = write_with_link(
        &original,
        FIRST,
        [reset(9)],
        LIMIT,
        sync_dir,
        |dir, file, id| {
            fs::rename(&original, &parked).unwrap();
            fs::create_dir(&original).unwrap();
            dir.link(file, id)
        },
    );
    let Err(SealedWriteError::Indeterminate {
        publication,
        source: LogError::Corrupt(_),
    }) = result
    else {
        panic!("expected directory identity error");
    };
    let replacement = segment_path(&original, FIRST);
    assert!(!replacement.exists());
    fs::hard_link(segment_path(&parked, FIRST), replacement).unwrap();
    assert!(matches!(
        publication.confirm(&original),
        Err(LogError::Corrupt(_))
    ));
}

#[test]
fn invalid_record_errors_keep_their_type_and_leave_the_sequence_retryable() {
    let dir = TempDir::new().unwrap();
    let SegmentRecord::Control(mut invalid) = reset(9) else {
        unreachable!();
    };
    invalid.point.position = LogPosition(1);
    assert!(matches!(
        write_sealed_segment(
            dir.path(),
            FIRST,
            [reset(0), SegmentRecord::Control(invalid)],
            LIMIT
        ),
        Err(SealedWriteError::BeforePublication(LogError::Corrupt(_)))
    ));
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert!(!staging_path(dir.path()).exists());
    write_sealed_segment(dir.path(), FIRST, [reset(9)], LIMIT).unwrap();
}
