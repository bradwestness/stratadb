use crate::coord::{
    ArchiveFenceRef, HeadCasOutcome, PartitionHead, RetentionClass, cas_update_head, create_head,
    load_head,
};
use crate::repl::recovery_anchor::verify_durable;
use strata_substrate::memory::{MemoryLogDevice, MemoryObjectStore};

use super::*;

mod catalog_cursor;
mod cutover;
mod fixture;
mod planned_overlap;
mod selection;
mod trim;
mod unreadable;
use fixture::*;

#[tokio::test]
async fn reclaimed_checkpoint_requires_the_barrier_record_at_its_published_position() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..3]).await;
    fixture.install().await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let verify = |barrier| {
        crate::repl::verify_startup_protected_cut(
            &fixture.log,
            &fixture.local,
            &snapshot,
            &fixture.cut,
            Some(barrier),
        )
    };
    let published = LogPoint {
        position: LogPosition(1),
        epoch: fixture.head.epoch,
    };
    verify(published).await.unwrap();

    let mutation = LogPoint {
        position: LogPosition(2),
        ..published
    };
    assert!(matches!(
        verify(mutation).await,
        Err(FencedRestoreError::Anchor(point)) if point == mutation
    ));
}

#[tokio::test]
async fn archived_checkpoint_spans_historical_retention_classes() {
    let first = initial_head();
    let mut second = next_owner(&first, "node-b", 3);
    second.retention_class = RetentionClass::Hot;
    let entries = vec![
        barrier(1, 1),
        write(2, b"standard"),
        barrier(3, 2),
        LogEntry {
            epoch: second.epoch,
            ..write(4, b"hot")
        },
    ];
    let fixture = Fixture::with_history(second.clone(), entries).await;
    fixture.publish_for(&first, &fixture.entries[..2]).await;
    fixture.publish_for(&second, &fixture.entries[2..3]).await;
    fixture.install().await;

    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn a_class_window_can_resume_after_another_class_fills_its_gap() {
    let fixture = Fixture::new().await;
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[
                (RetentionClass::Standard, 1, &fixture.entries[..1]),
                (RetentionClass::Standard, 2, &fixture.entries[2..3]),
            ],
        )
        .await;
    fixture
        .publish_windows(
            &fixture.head,
            120_000,
            &[(RetentionClass::Hot, 1, &fixture.entries[1..2])],
        )
        .await;
    fixture.install().await;

    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn checkpoint_uses_prior_uploads_from_the_unactivated_heads_incarnation() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..3]).await;
    fixture.install().await;
    let (head, token) = load_head(&fixture.store, PARTITION).await.unwrap();
    let claim = head
        .next_takeover(NODE, head.write_nonce + 1, Some(outgoing_fence(&head)))
        .unwrap();
    assert_eq!(claim.owner_node_epoch, head.owner_node_epoch);
    assert!(!claim.activated);
    assert!(matches!(
        cas_update_head(&fixture.store, &token, &claim)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));

    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn checkpoint_revisits_an_incarnation_after_an_intervening_owner() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 2);
    let third = return_to_first_owner(&first, &second);
    let entries = vec![
        barrier(1, 1),
        barrier(2, 2),
        barrier(3, 3),
        LogEntry {
            epoch: third.epoch,
            ..write(4, b"retained")
        },
    ];
    let fixture = Fixture::with_history(third.clone(), entries).await;
    fixture.publish_for(&first, &fixture.entries[..1]).await;
    fixture.publish_for(&second, &fixture.entries[..2]).await;
    fixture
        .publish_windows(
            &third,
            120_000,
            &[(third.retention_class, 2, &fixture.entries[2..3])],
        )
        .await;
    fixture.install().await;

    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn checkpoint_hashes_each_position_once_across_recovered_copies() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 2);
    let third = return_to_first_owner(&first, &second);
    let entries = vec![barrier(1, 1), barrier(2, 2), barrier(3, 3), barrier(4, 4)];
    let fourth = next_owner(&third, "node-c", 4);
    let fixture = Fixture::with_history(fourth, entries).await;
    fixture.publish_for(&first, &fixture.entries[..1]).await;
    fixture.publish_for(&second, &fixture.entries[1..2]).await;
    fixture
        .publish_windows(
            &third,
            120_000,
            &[(third.retention_class, 2, &fixture.entries[..3])],
        )
        .await;
    fixture.install().await;

    verify_older(&fixture).await.unwrap();
}

fn return_to_first_owner(first: &PartitionHead, second: &PartitionHead) -> PartitionHead {
    return_to_uploader(first, second, 3)
}

fn return_to_uploader(owner: &PartitionHead, head: &PartitionHead, at: u64) -> PartitionHead {
    head.next_takeover_with_node_epoch(
        &owner.owner,
        owner.owner_node_epoch,
        head.write_nonce + 1,
        Some(outgoing_fence(head)),
    )
    .unwrap()
    .next_activate_at(head.write_nonce + 2, Some(LogPosition(at)))
    .unwrap()
}

#[tokio::test]
async fn checkpoint_reaches_the_origin_after_65_prior_incarnations() {
    let store = MemoryObjectStore::default();
    let mut head = initial_head();
    let mut token = create_head(&store, &head).await.unwrap();
    let mut owners = vec![head.clone()];
    for epoch in 2..=66 {
        let claim = head
            .next_takeover_with_node_epoch(
                NODE,
                head.owner_node_epoch + 1,
                head.write_nonce + 1,
                Some(outgoing_fence(&head)),
            )
            .unwrap();
        let (_, claim_token) = commit_head(&store, &token, &claim).await;
        let active = claim
            .next_activate_at(claim.write_nonce + 1, Some(LogPosition(epoch)))
            .unwrap();
        (head, token) = commit_head(&store, &claim_token, &active).await;
        owners.push(head.clone());
    }
    assert!(!head.owner_history.contains_key(&1));
    let entries = (1..=66).map(|epoch| barrier(epoch, epoch)).collect();
    let fixture = Fixture::with_existing_head(store, head, entries).await;
    for (owner, entry) in owners.iter().zip(&fixture.entries) {
        fixture
            .publish_for(owner, std::slice::from_ref(entry))
            .await;
    }
    fixture.install().await;

    verify_older(&fixture).await.unwrap();
}

async fn commit_head(
    store: &MemoryObjectStore,
    current: &strata_substrate::VersionToken,
    proposed: &PartitionHead,
) -> (PartitionHead, strata_substrate::VersionToken) {
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, current, proposed).await.unwrap()
    else {
        panic!("expected the head update to commit");
    };
    (head, token)
}

fn outgoing_fence(head: &PartitionHead) -> ArchiveFenceRef {
    ArchiveFenceRef {
        survivor_node: head.owner.clone(),
        next_seq: 2,
    }
}

#[tokio::test]
async fn forward_position_gap_uses_a_later_recovered_copy() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 4);
    let third = next_owner(&second, "node-c", 5);
    let entries = vec![
        barrier(1, 1),
        write(2, b"a"),
        write(3, b"recovered"),
        barrier(4, 2),
        barrier(5, 3),
    ];
    let fixture = Fixture::with_history(third.clone(), entries).await;
    fixture.publish_for(&first, &fixture.entries[..2]).await;
    fixture.publish_for(&second, &fixture.entries[3..4]).await;
    fixture.install().await;
    assert!(
        matches!(verify_older(&fixture).await, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point)
    );

    // The last uploader fills the gap. Only the middle uploader holds position 4.
    fixture.publish_for(&third, &fixture.entries[2..3]).await;
    verify_older(&fixture).await.unwrap();
}

fn next_owner(head: &PartitionHead, node: &str, barrier: u64) -> PartitionHead {
    head.next_takeover_with_node_epoch(
        node,
        head.owner_node_epoch + 1,
        head.write_nonce + 1,
        Some(outgoing_fence(head)),
    )
    .unwrap()
    .next_activate_at(head.write_nonce + 2, Some(LogPosition(barrier)))
    .unwrap()
}

async fn verify_older(fixture: &Fixture) -> Result<(), FencedRestoreError> {
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await
}

#[tokio::test]
async fn older_checkpoint_is_verified_through_the_admitted_cut() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..3]).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();

    let result = verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await;
    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point));
    fixture.install().await;
    verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await
    .unwrap();

    let mut other = fixture.older.clone();
    other.digest[0] ^= 1;
    let result = verify_durable(&fixture.log, &fixture.local, &snapshot, Some(&other)).await;
    assert!(
        matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.older.point)
    );
}

#[tokio::test]
async fn archived_prefix_must_match_past_the_older_checkpoint() {
    let fixture = Fixture::new().await;
    let mut archived = fixture.entries[..3].to_vec();
    archived[1] = write(2, b"other document");
    fixture.publish(&archived).await;
    fixture.install().await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();

    let result = verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await;
    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point));
}

#[tokio::test]
async fn archive_exhaustion_cannot_verify_an_older_checkpoint() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..2]).await;
    fixture.install().await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();

    let result = verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await;
    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point));
}

#[tokio::test]
async fn a_checkpoint_above_the_cut_uses_the_confirmed_retained_suffix() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..3]).await;
    fixture.install().await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let full = MemoryLogDevice::default();
    full.append(None, &fixture.entries).await.unwrap();
    let expected = checkpoint(&full, &fixture.head, point(fixture.entries.last().unwrap())).await;

    verify_durable(&fixture.log, &fixture.local, &snapshot, Some(&expected))
        .await
        .unwrap();
    let another_attachment = Fixture::new().await;
    let changed = verify_durable(
        &another_attachment.log,
        &fixture.local,
        &snapshot,
        Some(&expected),
    )
    .await;
    assert!(matches!(
        changed,
        Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
    ));
}

#[tokio::test]
async fn archived_checkpoint_requires_the_current_takeover_head() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..3]).await;
    fixture.install().await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let (head, token) = load_head(&fixture.store, PARTITION).await.unwrap();
    let successor = head
        .next_takeover(
            "node-b",
            head.write_nonce + 1,
            Some(ArchiveFenceRef {
                survivor_node: NODE.to_owned(),
                next_seq: 2,
            }),
        )
        .unwrap();
    assert!(matches!(
        cas_update_head(&fixture.store, &token, &successor)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));

    let result = verify_durable(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.older),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::HeadChanged))
    ));
}
