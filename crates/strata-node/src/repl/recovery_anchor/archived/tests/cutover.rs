use strata_substrate::{Epoch, ReplicaMeta};

use crate::archive::CheckpointRetentionPolicy;
use crate::repl::recovery_anchor::verify_startup_claim_checkpoint;
use crate::repl::shared_a5::verify_cutover_anchor;

use super::*;

#[tokio::test]
async fn cutover_checkpoint_obeys_explicit_historical_classes() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 3);
    let entries = vec![
        barrier(1, 1),
        write(2, b"historical"),
        barrier(3, 2),
        LogEntry {
            epoch: second.epoch,
            ..write(4, b"retained")
        },
    ];
    let fixture = Fixture::with_history(second, entries).await;
    fixture.publish_for(&first, &fixture.entries[..2]).await;
    fixture
        .publish_for(&fixture.head, &fixture.entries[2..3])
        .await;
    fixture.install().await;

    // Standard is protected, but the first uploader explicitly requires Hot.
    let retention = CheckpointRetentionPolicy::new(
        [RetentionClass::Standard, RetentionClass::Hot].into(),
        [(first.epoch, [RetentionClass::Hot].into())].into(),
    );
    assert!(matches!(
        verify_checkpoint(&fixture, &retention).await,
        Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point
    ));
    fixture
        .publish_windows(
            &first,
            120_000,
            &[(RetentionClass::Hot, 1, &fixture.entries[..2])],
        )
        .await;
    verify_checkpoint(&fixture, &retention).await.unwrap();
}

async fn verify_checkpoint(
    fixture: &Fixture,
    retention: &CheckpointRetentionPolicy,
) -> Result<(), FencedRestoreError> {
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(retention));
    verify_startup_claim_checkpoint(
        &fixture.log,
        &fixture.local,
        &snapshot,
        &fixture.cut,
        &fixture.cut,
    )
    .await
}

#[tokio::test]
async fn reclaimed_cutover_checkpoint_retries_contention_and_rejects_an_advanced_promise() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    let lookup = || {
        fixture
            .local
            .reclaimed_cutover_checkpoint(&fixture.log, &fixture.head)
    };
    {
        let _busy = fixture.log.write_guard.lock().await;
        assert!(matches!(
            lookup().await,
            Err(ReplError::ReplayAnchorUnavailable)
        ));
    }
    assert_eq!(
        lookup().await.unwrap(),
        Some((fixture.log.live_anchor(), fixture.cut.clone()))
    );

    let successor = Epoch(fixture.head.epoch.0 + 1);
    fixture
        .log
        .save_meta(&ReplicaMeta {
            promised_epoch: successor,
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    assert!(matches!(
        lookup().await,
        Err(ReplError::Fenced { promised_epoch }) if promised_epoch == successor
    ));
}

#[tokio::test]
async fn cutover_anchor_guard_reports_a_promise_advanced_after_the_initial_check() {
    let epoch = Epoch(1);
    let log = CutLog::new(LogPoint::default(), epoch, &[]).await;
    let expected = log.live_anchor();
    let local = ReplicaState::open(PARTITION, &log).await.unwrap();
    assert_eq!(local.sync_promised_epoch(&log).await.unwrap(), epoch);
    // Model a recovery probe completing while the CAS callback verifies the boot.
    let successor = Epoch(2);
    log.save_meta(&ReplicaMeta {
        promised_epoch: successor,
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    assert!(matches!(
        verify_cutover_anchor(&log, epoch, &expected).await,
        Err(ReplError::Fenced { promised_epoch }) if promised_epoch == successor
    ));
}

#[tokio::test]
async fn cutover_anchor_guard_distinguishes_contention_from_attachment_replacement() {
    let epoch = Epoch(1);
    let log = CutLog::new(LogPoint::default(), epoch, &[]).await;
    let expected = log.live_anchor();
    {
        let _busy = log.write_guard.lock().await;
        assert!(matches!(
            verify_cutover_anchor(&log, epoch, &expected).await,
            Err(ReplError::ReplayAnchorUnavailable)
        ));
    }
    verify_cutover_anchor(&log, epoch, &expected).await.unwrap();
    log.reset(expected.base.point).await.unwrap();
    assert!(matches!(
        verify_cutover_anchor(&log, epoch, &expected).await,
        Err(ReplError::ReplayAnchorChanged)
    ));
}
