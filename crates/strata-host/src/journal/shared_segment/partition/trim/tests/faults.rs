use std::fs::{self, OpenOptions};
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use crate::journal::segment_names::confirmed_end_name;
use crate::journal::shared_format::ControlKind;
use crate::journal::shared_segment::partition::state::control;

use super::*;

pub(super) async fn assert_faulted(log: &PartitionJournal, next: u64) {
    assert!(matches!(
        log.read(LogPosition(1), 1).await,
        Err(LogError::Io(reason)) if reason.contains("writer faulted")
    ));
    assert!(matches!(
        log.append(None, &[entry(next, b"after fault")]).await,
        Err(LogError::Io(reason)) if reason.contains("writer faulted")
    ));
    assert!(matches!(
        log.with_promised_epoch(Epoch(1), || panic!("faulted promise used")),
        Err(LogError::Io(reason)) if reason.contains("writer faulted")
    ));
}

#[tokio::test]
async fn cut_rejects_valid_retained_reset_replaced_before_scan() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let left = pool.partition(7).await.unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    assert_view(
        &left,
        LogPoint::default(),
        None,
        &[entry(1, b"sealed"), entry(2, b"sealed")],
    )
    .await;

    let replacement = TempDir::new_in(dir.path()).unwrap();
    write_sealed_segment(
        replacement.path(),
        SECOND,
        [
            control(ControlKind::Reset, 7, Epoch(1), point(1)),
            record(7, 2),
        ],
        LIMIT,
    )
    .unwrap();
    fs::rename(
        segment_path(replacement.path(), SECOND),
        segment_path(dir.path(), SECOND),
    )
    .unwrap();

    assert!(matches!(
        trimmer.reclaim_oldest(frontiers, plan).await,
        Err(LogError::Corrupt(reason)) if reason.contains("sealed segment changed")
    ));
    assert!(segment_path(dir.path(), FIRST).exists());
    assert!(
        !dir.path()
            .join(crate::journal::segment_names::BASES_FILE)
            .exists()
    );
    assert_faulted(&left, 3).await;
    drop((left, right, trimmer, pool));

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    let left = reopened.partition(7).await.unwrap();
    assert_view(&left, point(1), None, &[entry(2, b"sealed")]).await;
}

#[tokio::test]
async fn snapshot_faults_readers_when_the_confirmed_marker_is_invalid() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    let marker = dir
        .path()
        .join(confirmed_end_name(SECOND.saturating_add(1)));
    fs::write(marker, b"unreadable confirmed end").unwrap();

    assert!(matches!(
        trimmer.reclaim_oldest(frontiers, plan).await,
        Err(LogError::Corrupt(_))
    ));
    assert!(matches!(
        right.read(LogPosition(2), 1).await,
        Err(LogError::Io(_))
    ));
    assert!(segment_path(dir.path(), FIRST).exists());
}

#[tokio::test]
async fn revalidation_faults_readers_when_the_confirmed_marker_moves_back() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let marker = dir
        .path()
        .join(confirmed_end_name(SECOND.saturating_add(1)));
    let empty_end = fs::read(&marker).unwrap();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;

    let result = trimmer
        .verify(
            frontiers,
            move |snapshot, frontiers, check| {
                let cut = snapshot
                    .prepare_cut(frontiers, Some(&plan), check)?
                    .unwrap();
                fs::write(marker, empty_end).unwrap();
                Ok(Some(cut))
            },
            |writer, prepared, check| writer.reclaim_trim(prepared, None, check),
        )
        .await;
    assert!(matches!(result, Err(LogError::Corrupt(_))));
    assert!(matches!(
        right.read(LogPosition(2), 1).await,
        Err(LogError::Io(_))
    ));
    assert!(segment_path(dir.path(), FIRST).exists());
    drop((trimmer, right, pool));

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    let right = reopened.partition(9).await.unwrap();
    assert_eq!(right.read(LogPosition(2), 1).await.unwrap(), []);
}

#[tokio::test]
async fn cut_rejects_retained_sealed_file_truncated_after_scan() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let left = pool.partition(7).await.unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    let retained = segment_path(dir.path(), SECOND);

    assert_eq!(
        left.read(LogPosition(2), 1).await.unwrap(),
        [entry(2, b"sealed")]
    );
    let result = trimmer
        .verify(
            frontiers,
            move |snapshot, frontiers, check| {
                let cut = snapshot
                    .prepare_cut(frontiers, Some(&plan), check)?
                    .unwrap();
                let mode = fs::metadata(&retained).unwrap().permissions().mode();
                fs::set_permissions(&retained, fs::Permissions::from_mode(mode | 0o200)).unwrap();
                OpenOptions::new()
                    .write(true)
                    .open(retained)
                    .unwrap()
                    .set_len(1)
                    .unwrap();
                Ok(Some(cut))
            },
            |writer, prepared, check| writer.reclaim_trim(prepared, None, check),
        )
        .await;
    assert!(
        matches!(result, Err(LogError::Corrupt(reason)) if reason.contains("sealed segment changed"))
    );
    assert!(segment_path(dir.path(), FIRST).exists());
    assert!(
        !dir.path()
            .join(crate::journal::segment_names::BASES_FILE)
            .exists()
    );
    assert_faulted(&left, 3).await;
    assert_faulted(&right, 3).await;
}

#[tokio::test]
async fn cut_rejects_a_missing_promise_for_an_attached_suffix_only_slot() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let suffix_only = pool.partition(11).await.unwrap();
    let promise = ReplicaMeta {
        promised_epoch: Epoch(1),
        ..ReplicaMeta::default()
    };
    suffix_only.save_meta(&promise).await.unwrap();
    let suffix = entry(1, b"suffix only");
    suffix_only
        .append(None, std::slice::from_ref(&suffix))
        .await
        .unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    assert!(!plan.bases().partitions().contains_key(&11));
    let path = dir.path().join("promises").join(format!("{:020}.bin", 11));
    let saved = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();

    assert!(matches!(
        trimmer.reclaim_oldest(frontiers, plan).await,
        Err(LogError::Corrupt(reason)) if reason.contains("attached partition 11")
    ));
    assert!(segment_path(dir.path(), FIRST).exists());
    assert!(
        !dir.path()
            .join(crate::journal::segment_names::BASES_FILE)
            .exists()
    );
    assert_faulted(&suffix_only, 2).await;
    drop((trimmer, suffix_only, right, pool));

    fs::write(path, saved).unwrap();
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let suffix_only = pool.partition(11).await.unwrap();
    let unpromised = pool.partition(12).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = plan_first_cut(&trimmer).await;
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(FIRST)
    );
    assert_eq!(unpromised.load_meta().await.unwrap(), None);
    assert_view(
        &suffix_only,
        LogPoint::default(),
        None,
        std::slice::from_ref(&suffix),
    )
    .await;
    drop((trimmer, unpromised, suffix_only, pool));

    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let suffix_only = pool.partition(11).await.unwrap();
    assert_eq!(suffix_only.load_meta().await.unwrap(), Some(promise));
    assert_view(&suffix_only, LogPoint::default(), None, &[suffix]).await;
}

#[tokio::test]
async fn ineligible_cut_faults_when_an_attached_oldest_slot_loses_its_promise() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    assert!(plan.bases().partitions().contains_key(&9));
    fs::remove_file(dir.path().join("promises").join(format!("{:020}.bin", 9))).unwrap();

    assert!(matches!(
        trimmer.reclaim_oldest(frontiers, plan).await,
        Err(LogError::Corrupt(reason)) if reason.contains("attached partition 9")
    ));
    assert!(segment_path(dir.path(), FIRST).exists());
    assert_faulted(&right, 3).await;
}

#[tokio::test]
async fn control_scans_publish_shared_sealed_faults() {
    for (initialize, replace) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = TempDir::new().unwrap();
        let config = prepare(&dir);
        let pool = PartitionJournals::open(dir.path(), config).unwrap();
        let left = pool.partition(7).await.unwrap();
        let unpromised = pool.partition(11).await.unwrap();
        assert_eq!(
            left.read(LogPosition(2), 1).await.unwrap(),
            [entry(2, b"sealed")]
        );
        let replacement = TempDir::new_in(dir.path()).unwrap();
        let path = segment_path(replacement.path(), SECOND);
        if replace {
            write_sealed_segment(replacement.path(), SECOND, [record(9, 2)], LIMIT).unwrap();
        } else {
            fs::write(&path, [0]).unwrap();
        }
        fs::rename(path, segment_path(dir.path(), SECOND)).unwrap();

        let result = if initialize {
            unpromised
                .save_meta(&ReplicaMeta {
                    promised_epoch: Epoch(1),
                    ..ReplicaMeta::default()
                })
                .await
        } else {
            pool.partition(9).await.map(drop)
        };
        assert!(matches!(result, Err(LogError::Corrupt(_))));
        assert_faulted(&left, 3).await;
    }
}

#[tokio::test]
async fn trim_retries_marker_open_io_on_the_same_writer() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    let marker = dir
        .path()
        .join(confirmed_end_name(SECOND.saturating_add(1)));
    let permissions = fs::metadata(&marker).unwrap().permissions();
    fs::set_permissions(&marker, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&marker).is_ok() {
        // A privileged test runner can bypass the marker's permission bits.
        return;
    }
    let result = trimmer.plan_oldest_trim(frontiers.clone()).await;
    fs::set_permissions(marker, permissions).unwrap();

    assert!(matches!(result, Err(LogError::Io(reason)) if reason.contains("open shared segment")));
    let active = right.read(LogPosition(2), 1).await.unwrap();
    assert_eq!(active, [entry(2, b"active")]);
    assert_eq!(
        right.with_promised_epoch(Epoch(1), || true).unwrap(),
        Some(true)
    );
    let next = entry(3, b"after retry");
    right.append(None, &[next]).await.unwrap();
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(FIRST)
    );
}

#[tokio::test]
async fn control_scans_publish_a_latched_confirmed_end_fault() {
    for initialize in [false, true] {
        let dir = TempDir::new().unwrap();
        let config = prepare(&dir);
        let pool = PartitionJournals::open(dir.path(), config).unwrap();
        let right = pool.partition(9).await.unwrap();
        let unpromised = pool.partition(11).await.unwrap();
        let marker = dir
            .path()
            .join(confirmed_end_name(SECOND.saturating_add(1)));
        let empty_end = fs::read(&marker).unwrap();
        right.append(None, &[entry(2, b"confirmed")]).await.unwrap();
        fs::write(marker, empty_end).unwrap();

        let result = if initialize {
            unpromised
                .save_meta(&ReplicaMeta {
                    promised_epoch: Epoch(1),
                    ..ReplicaMeta::default()
                })
                .await
        } else {
            pool.partition(7).await.map(drop)
        };
        assert!(matches!(
            result,
            Err(LogError::Corrupt(reason)) if reason.contains("marker disagrees")
        ));
        assert_faulted(&right, 3).await;
    }
}

#[tokio::test]
async fn cut_rejects_an_attached_promise_with_an_older_epoch_or_witness() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    right.append(None, &[entry(2, b"active")]).await.unwrap();
    let path = dir.path().join("promises").join(format!("{:020}.bin", 9));
    let older_epoch = fs::read(&path).unwrap();
    let mut promise = ReplicaMeta {
        promised_epoch: Epoch(2),
        min_witness_point: point(1),
    };
    right.save_meta(&promise).await.unwrap();
    let older_witness = fs::read(&path).unwrap();
    promise.min_witness_point = point(2);
    right.save_meta(&promise).await.unwrap();
    let current = fs::read(&path).unwrap();
    drop((right, pool));

    for rollback in [older_epoch, older_witness] {
        let pool = PartitionJournals::open(dir.path(), config).unwrap();
        let right = pool.partition(9).await.unwrap();
        let trimmer = pool.trimmer();
        let (frontiers, plan) = plan_first_cut(&trimmer).await;
        fs::write(&path, rollback).unwrap();
        assert!(matches!(
            trimmer.reclaim_oldest(frontiers, plan).await,
            Err(LogError::Corrupt(reason)) if reason.contains("attached partition 9")
        ));
        assert!(segment_path(dir.path(), FIRST).exists());
        assert_faulted(&right, 3).await;
        drop((trimmer, right, pool));
        fs::write(&path, &current).unwrap();
    }

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    assert_eq!(
        reopened
            .partition(9)
            .await
            .unwrap()
            .load_meta()
            .await
            .unwrap(),
        Some(promise),
    );
}

#[tokio::test]
async fn cancelled_snapshot_holds_the_permit_until_the_writer_drains_it() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let trimmer = pool.trimmer();
    let worker = trimmer.clone();
    let (blocked, ready) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let writer = tokio::spawn(async move {
        worker
            .run_on_writer(move |_, _| {
                blocked.send(()).unwrap();
                paused.recv().unwrap();
                Ok(())
            })
            .await
    });
    ready.await.unwrap();

    let mut cx = Context::from_waker(Waker::noop());
    {
        let request = pin!(trimmer.plan_oldest_trim(BTreeMap::new()));
        assert!(request.poll(&mut cx).is_pending());
    }
    for _ in 0..3 {
        let retry = pin!(trimmer.plan_oldest_trim(BTreeMap::new()));
        assert!(
            matches!(retry.poll(&mut cx), Poll::Ready(Err(LogError::Io(reason))) if reason.contains("already running"))
        );
    }
    resume.send(()).unwrap();
    writer.await.unwrap().unwrap();
    let _permit = trimmer.runtime.trim_permit.acquire().await.unwrap();
}

#[tokio::test]
async fn cancelled_scan_releases_the_directory_lock_on_writer_shutdown() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let permit = Arc::clone(&trimmer.runtime.trim_permit);
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    let (started, ready) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let (observed, cancelled) = oneshot::channel();
    let worker = trimmer.clone();
    let trim = tokio::spawn(async move {
        worker.verify(
            frontiers,
            move |snapshot, frontiers, check| {
                started.send(()).unwrap();
                paused.recv().unwrap();
                let result = snapshot.prepare_cut(frontiers, Some(&plan), check);
                observed.send(matches!(&result, Err(LogError::Io(reason)) if reason.contains("cancelled"))).unwrap();
                result
            },
            |writer, prepared, check| writer.reclaim_trim(prepared, None, check),
        ).await
    });
    ready.await.unwrap();
    trim.abort();
    assert!(trim.await.unwrap_err().is_cancelled());
    assert!(permit.try_acquire().is_err());

    drop((trimmer, right, pool));
    let reopened = NodeJournal::open(dir.path(), LIMIT);
    resume.send(()).unwrap();
    assert!(cancelled.await.unwrap());
    let _permit = permit.acquire().await.unwrap();
    assert!(reopened.unwrap().load_bases().unwrap().is_none());
    assert!(segment_path(dir.path(), FIRST).exists());
}
