use std::fs::{self, OpenOptions};
use std::os::unix::fs::{FileExt, PermissionsExt};

use crate::journal::shared_segment::SealedSegment;

use super::*;

#[tokio::test]
async fn sealed_corruption_faults_the_writer_even_after_active_rotation() {
    static PAYLOAD: [u8; 700] = [b'a'; 700];
    let dir = TempDir::new().unwrap();
    let (pool, log) = open_partition(&dir).await;
    let path = segment_path(dir.path(), FIRST);
    let segment = SealedSegment::open(dir.path(), FIRST).unwrap();
    let offset = segment.index().extents()[0].byte_offset;
    let (scanned, observed) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let trimmer = pool.trimmer().for_live_maintenance();
    let trim = tokio::spawn(async move {
        trimmer
            .verify(
                BTreeMap::from([(SLOT, point(2))]),
                move |snapshot, applied, check| {
                    let mut permissions = fs::metadata(&path).unwrap().permissions();
                    permissions.set_mode(permissions.mode() | 0o200);
                    fs::set_permissions(&path, permissions).unwrap();
                    OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .unwrap()
                        .write_all_at(&[0], offset)
                        .unwrap();
                    let result = snapshot.fold_targets(applied, check);
                    scanned
                        .send(matches!(&result, Err(LogError::Corrupt(_))))
                        .unwrap();
                    paused.recv().unwrap();
                    result
                },
                |_, targets, _| Ok(targets),
            )
            .await
    });

    assert!(observed.await.unwrap());
    log.append(None, &[entry(3, &PAYLOAD)]).await.unwrap();
    log.append(None, &[entry(4, &PAYLOAD)]).await.unwrap();
    assert!(segment_path(dir.path(), SECOND).is_file());
    assert_unpublished(&dir);
    resume.send(()).unwrap();
    assert!(matches!(trim.await.unwrap(), Err(LogError::Corrupt(_))));
    super::super::faults::assert_faulted(&log, 5).await;
}

#[tokio::test]
async fn a_retained_sealed_gap_faults_after_rotation_and_an_unrelated_promise_update() {
    static PAYLOAD: [u8; 700] = [b'a'; 700];
    let dir = TempDir::new().unwrap();
    write_sealed_segment(dir.path(), FIRST, [record(SLOT, 1)], LIMIT).unwrap();
    write_sealed_segment(dir.path(), SECOND, [record(SLOT, 3)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    journal.save_replica_meta(SLOT, &promise(1)).unwrap();
    journal
        .save_replica_meta(CARRIED_SLOT, &promise(1))
        .unwrap();
    drop(journal);
    let config = JournalConfig {
        max_segment_bytes: LIMIT,
        ..JournalConfig::default()
    };
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let log = pool.partition(CARRIED_SLOT).await.unwrap();
    let (scanned, observed) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let trimmer = pool.trimmer().for_live_maintenance();
    let trim = tokio::spawn(async move {
        trimmer
            .verify(
                BTreeMap::from([(SLOT, point(3))]),
                move |snapshot, applied, check| {
                    let result = snapshot.fold_targets(applied, check);
                    scanned
                        .send(matches!(&result, Err(LogError::Corrupt(_))))
                        .unwrap();
                    paused.recv().unwrap();
                    result
                },
                |_, targets, _| Ok(targets),
            )
            .await
    });

    assert!(observed.await.unwrap());
    log.append(None, &[entry(1, &PAYLOAD)]).await.unwrap();
    log.append(None, &[entry(2, &PAYLOAD)]).await.unwrap();
    log.save_meta(&promise(2)).await.unwrap();
    assert!(segment_path(dir.path(), SECOND.saturating_add(1)).is_file());
    resume.send(()).unwrap();
    assert!(matches!(trim.await.unwrap(), Err(LogError::Corrupt(_))));
    assert_unpublished(&dir);
    super::super::faults::assert_faulted(&log, 3).await;
}
