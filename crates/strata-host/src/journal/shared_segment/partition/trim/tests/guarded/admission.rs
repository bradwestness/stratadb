use std::sync::mpsc;
use std::time::Duration;

use strata_substrate::{ObjectPath, ObjectStore, PutMode};
use tokio::sync::{Mutex, RwLock};
use tokio::time::timeout;

use crate::FilesystemObjectStore;

use super::*;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn pause_writer(
    trimmer: &JournalTrimmer,
) -> (mpsc::Sender<()>, oneshot::Receiver<Result<(), LogError>>) {
    let (resume, paused) = mpsc::channel();
    let (reply, acknowledged) = oneshot::channel();
    trimmer
        .runtime
        .queue
        .submit(WriteRequest {
            op: Command::Trim(Box::new(move |_| {
                let _ = paused.recv();
            })),
            approx_bytes: usize::MAX,
            reply,
        })
        .unwrap();
    (resume, acknowledged)
}

#[tokio::test]
async fn shutdown_releases_queued_cut_authority_before_the_writer_drains() {
    assert_queued_authority_is_revoked(Revocation::Shutdown).await;
}

#[tokio::test]
async fn dropping_reclaim_releases_queued_cut_authority_before_the_writer_drains() {
    assert_queued_authority_is_revoked(Revocation::Drop).await;
}

#[tokio::test]
async fn queue_deadline_releases_cut_authority_before_the_writer_drains() {
    assert_queued_authority_is_revoked(Revocation::Deadline).await;
}

#[tokio::test]
async fn writer_declines_a_queued_cut_when_shutdown_precedes_claim() {
    let dir = TempDir::new().unwrap();
    let (_, log) = open_partition(&dir).await;
    let guard = guard(&log);
    let plan = plan(&log).await;
    let trimmer = log.trimmer();
    let (shutdown, cancel) = watch::channel(false);
    let authority = Arc::new(Mutex::new(()));
    let reservation = Arc::clone(&authority).lock_owned().await;
    let (authorized, ready) = oneshot::channel();
    let mut reclaim = std::pin::pin!(log.reclaim_oldest_reserved(
        point(2),
        plan,
        &guard,
        async {
            authorized.send(pause_writer(&trimmer)).unwrap();
            Ok(Some(reservation))
        },
        Some(cancel),
    ));
    tokio::select! {
        result = ready => {
            let (resume, paused) = result.unwrap();
            assert!(futures::poll!(&mut reclaim).is_pending());
            shutdown.send(true).unwrap();
            resume.send(()).unwrap();
            paused.await.unwrap().unwrap();
        }
        result = &mut reclaim => panic!("cut completed before shutdown: {result:?}"),
    }

    // Drain the cut command without polling its waiting future again.
    trimmer.run_on_writer(|_, _| Ok(())).await.unwrap();
    assert!(authority.try_lock().is_ok());
    assert_unpublished(&dir);
    assert_eq!(reclaim.await.unwrap(), None);
}

enum Revocation {
    Shutdown,
    Drop,
    Deadline,
}

async fn assert_queued_authority_is_revoked(revocation: Revocation) {
    let dir = TempDir::new().unwrap();
    let (_, log) = open_partition(&dir).await;
    let guard = guard(&log);
    let plan = plan(&log).await;
    let trimmer = log.trimmer();
    let objects = TempDir::new().unwrap();
    let primary = FilesystemObjectStore::open(objects.path()).unwrap();
    let takeover = FilesystemObjectStore::open(objects.path()).unwrap();
    let documents = Arc::new(Mutex::new(()));
    let active = Arc::new(RwLock::new(()));
    let (shutdown, cancel) = watch::channel(false);
    let (authorized, ready) = oneshot::channel();
    let mut reclaim = Box::pin(log.reclaim_oldest_reserved(
        point(2),
        plan,
        &guard,
        async {
            let authority = (
                primary.reserve_writes().await.unwrap(),
                Arc::clone(&documents).lock_owned().await,
                Arc::clone(&active).read_owned().await,
            );
            authorized.send(pause_writer(&trimmer)).unwrap();
            Ok(Some(authority))
        },
        Some(cancel),
    ));
    let (resume, paused) = tokio::select! {
        result = ready => result.unwrap(),
        result = &mut reclaim => panic!("cut completed before shutdown: {result:?}"),
    };

    match revocation {
        Revocation::Shutdown => shutdown.send(true).unwrap(),
        Revocation::Deadline => {
            tokio::time::pause();
            assert!(futures::poll!(&mut reclaim).is_pending());
            tokio::time::advance(AUTHORIZED_QUEUE_BUDGET).await;
        }
        Revocation::Drop => {}
    }
    if !matches!(revocation, Revocation::Drop) {
        assert_eq!(
            timeout(TEST_TIMEOUT, &mut reclaim).await.unwrap().unwrap(),
            None
        );
    }
    if matches!(revocation, Revocation::Deadline) {
        tokio::time::resume();
    }
    drop(reclaim);
    assert!(documents.try_lock().is_ok());
    assert!(active.try_write().is_ok());
    let head = ObjectPath::parse("partitions/p0/head").unwrap();
    timeout(
        TEST_TIMEOUT,
        takeover.put(&head, Bytes::from_static(b"new owner"), PutMode::Create),
    )
    .await
    .unwrap()
    .unwrap();

    resume.send(()).unwrap();
    paused.await.unwrap().unwrap();
    log.append(None, &[entry(3, b"after cancelled cut")])
        .await
        .unwrap();
    assert_eq!(anchor(&log).base.point, LogPoint::default());
    assert_unpublished(&dir);
}

#[tokio::test]
async fn revocation_waits_for_the_cut_after_the_writer_claims_authority() {
    let dir = TempDir::new().unwrap();
    let (_, log) = open_partition(&dir).await;
    let guard = guard(&log);
    let plan = plan(&log).await;
    let (shutdown, cancel) = watch::channel(false);
    let trimmer = JournalTrimmer {
        shutdown: Some(cancel),
        queue_budget: Some(AUTHORIZED_QUEUE_BUDGET),
        ..log.trimmer().for_live_maintenance()
    };
    let authority = Arc::new(Mutex::new(()));
    let reservation = Arc::clone(&authority).lock_owned().await;
    let (claimed, ready) = oneshot::channel();
    let (resume, paused) = mpsc::channel();
    let mut reclaim = std::pin::pin!(trimmer.verify_with_authority(
        BTreeMap::from([(SLOT, point(2))]),
        move |snapshot, frontiers, check| snapshot.prepare_cut(frontiers, Some(&plan), check),
        std::future::ready(Ok(Some(reservation))),
        move |writer, prepared, check| {
            claimed.send(()).unwrap();
            paused.recv().unwrap();
            writer.reclaim_trim(prepared, Some(&guard), check)
        },
    ));
    tokio::select! {
        result = ready => result.unwrap(),
        result = &mut reclaim => panic!("cut completed before shutdown: {result:?}"),
    }

    tokio::time::pause();
    assert!(futures::poll!(&mut reclaim).is_pending());
    tokio::time::advance(AUTHORIZED_QUEUE_BUDGET).await;
    assert!(futures::poll!(&mut reclaim).is_pending());
    shutdown.send(true).unwrap();
    assert!(futures::poll!(&mut reclaim).is_pending());
    assert!(authority.try_lock().is_err());
    tokio::time::resume();
    resume.send(()).unwrap();

    let outcome = timeout(TEST_TIMEOUT, reclaim).await.unwrap().unwrap();
    assert!(matches!(outcome, ScanOutcome::Current(Some(FIRST))));
    assert!(authority.try_lock().is_ok());
    assert_eq!(anchor(&log).base.point, point(1));
    assert!(!segment_path(dir.path(), FIRST).exists());
}
