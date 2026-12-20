use std::collections::BTreeMap;
use std::sync::Arc;

use strata_substrate::{Epoch, LogRecoveryCheckpoint};

use crate::archive::CheckpointRetentionPolicy;
use crate::repl::recovery_anchor::prepare_checkpoint;
use crate::repl::rpc::AppendRequest;

use super::*;

#[tokio::test]
async fn protected_preparation_captures_the_committed_point_after_a_cut() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    fixture.publish(&fixture.entries[..3]).await;
    let expected = persisted_checkpoint(&fixture, &fixture.entries).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();

    let prepared = prepare_checkpoint(&fixture.log, &fixture.local, &snapshot, fixture.head.epoch)
        .await
        .unwrap();

    assert_eq!(prepared.anchor.as_ref(), Some(&expected));
    assert_eq!(
        fixture.log.load_recovery_checkpoint().await.unwrap(),
        Some(saved(&expected))
    );
    assert_eq!(
        fixture.log.read(LogPosition(1), 5).await.unwrap(),
        fixture.entries[3..]
    );
}

#[tokio::test]
async fn protected_preparation_plans_unindexed_slots_and_rechecks_their_retention() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    fixture.publish(&fixture.entries[..1]).await;
    fixture
        .persist_slot(
            &fixture.head,
            RetentionClass::Standard,
            2,
            &fixture.entries[1..3],
        )
        .await;
    let retention =
        CheckpointRetentionPolicy::new([RetentionClass::Standard].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let prepared = prepare_checkpoint(&fixture.log, &fixture.local, &snapshot, fixture.head.epoch)
        .await
        .unwrap();
    let plan = prepared.plan.unwrap();
    let planned = snapshot.with_checkpoint_plan(Arc::clone(&plan));
    let mut budget = 2;
    scan_through_cut(&planned, &fixture.cut, None, Some(&mut budget))
        .await
        .unwrap();
    assert_eq!(budget, 0);

    let different_history = CheckpointRetentionPolicy::new(
        [RetentionClass::Standard, RetentionClass::Hot].into(),
        [(fixture.head.epoch, [RetentionClass::Hot].into())].into(),
    );
    let planned = snapshot
        .with_checkpoint_retention(Some(&different_history))
        .with_checkpoint_plan(plan);
    assert!(
        scan_through_cut(&planned, &fixture.cut, None, Some(&mut 2))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn protected_preparation_requires_an_admitted_reclaimed_cut() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..3]).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();

    let result =
        prepare_checkpoint(&fixture.log, &fixture.local, &snapshot, fixture.head.epoch).await;

    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point));
    assert_eq!(fixture.log.load_recovery_checkpoint().await.unwrap(), None);
}

#[tokio::test]
async fn protected_preparation_prefers_a_verified_saved_point_after_commit() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    fixture.publish(&fixture.entries[..3]).await;
    let later = write(5, b"saved suffix");
    let mut entries = fixture.entries.clone();
    entries.push(later.clone());
    let expected = persisted_checkpoint(&fixture, &entries).await;
    fixture
        .local
        .handle_append(
            &fixture.log,
            &AppendRequest {
                partition_id: PARTITION.to_owned(),
                epoch: fixture.head.epoch,
                prev: point(&fixture.entries[3]),
                entries: vec![later],
                leader_commit: LogPosition(4),
                catchup_target: None,
            },
        )
        .await
        .unwrap();
    fixture
        .log
        .save_recovery_checkpoint(saved(&expected))
        .await
        .unwrap();
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();

    let prepared = prepare_checkpoint(&fixture.log, &fixture.local, &snapshot, fixture.head.epoch)
        .await
        .unwrap();

    assert_eq!(prepared.anchor, Some(expected));
    assert_eq!(fixture.local.commit_index().await, LogPosition(4));
}

#[tokio::test]
async fn protected_preparation_does_not_trust_a_saved_digest_without_canonical_bytes() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    let expected = persisted_checkpoint(&fixture, &fixture.entries).await;
    fixture
        .log
        .save_recovery_checkpoint(saved(&expected))
        .await
        .unwrap();
    let mut canonical = fixture.entries[..3].to_vec();
    canonical[2] = write(3, b"wrong prefix");
    fixture.publish(&canonical).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();

    let result =
        prepare_checkpoint(&fixture.log, &fixture.local, &snapshot, fixture.head.epoch).await;

    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point));
    assert_eq!(
        fixture.log.load_recovery_checkpoint().await.unwrap(),
        Some(saved(&expected))
    );
}

#[tokio::test]
async fn guarded_checkpoint_save_uses_the_initially_admitted_promise() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    fixture.publish(&fixture.entries[..3]).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let admitted = fixture
        .local
        .sync_promised_epoch(&fixture.log)
        .await
        .unwrap();
    let successor = Epoch(admitted.0 + 1);
    assert_eq!(
        fixture
            .local
            .fence_epoch(&fixture.log, successor)
            .await
            .unwrap(),
        successor
    );

    let result = prepare_checkpoint(&fixture.log, &fixture.local, &snapshot, admitted).await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
    ));
    assert_eq!(fixture.log.load_recovery_checkpoint().await.unwrap(), None);
}

#[tokio::test]
async fn planned_checkpoint_rechecks_the_cut_digest_after_selection() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    fixture.publish(&fixture.entries[..3]).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let prepared = prepare_checkpoint(&fixture.log, &fixture.local, &snapshot, fixture.head.epoch)
        .await
        .unwrap();

    let head = &fixture.head;
    let slot = crate::archive::segment_path(
        head.generation,
        head.retention_class,
        &head.owner,
        head.owner_node_epoch,
        1,
    )
    .unwrap();
    fixture.store.delete(&slot).await.unwrap();
    let mut divergent = fixture.entries[..3].to_vec();
    divergent[2] = write(3, b"divergent after selection");
    fixture
        .persist_slot(head, head.retention_class, 1, &divergent)
        .await;
    let planned = snapshot.with_checkpoint_plan(prepared.plan.unwrap());

    let result = verify_durable(
        &fixture.log,
        &fixture.local,
        &planned,
        prepared.anchor.as_ref(),
    )
    .await;

    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point));
}

async fn persisted_checkpoint(fixture: &Fixture, entries: &[LogEntry]) -> SealedRecoveryAnchor {
    let full = MemoryLogDevice::default();
    full.append(None, entries).await.unwrap();
    checkpoint(&full, &fixture.head, point(entries.last().unwrap())).await
}

fn saved(anchor: &SealedRecoveryAnchor) -> LogRecoveryCheckpoint {
    LogRecoveryCheckpoint {
        point: anchor.point,
        digest: anchor.digest,
    }
}
