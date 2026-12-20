use strata_substrate::PutMode;

use crate::archive::{SegmentFence, segment_path};

use super::*;

#[tokio::test]
async fn checkpoint_skips_a_superseded_archive_tail_at_activation() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 3);
    let entries = vec![
        barrier(1, 1),
        write(2, b"committed"),
        barrier(3, 2),
        LogEntry {
            epoch: second.epoch,
            ..write(4, b"retained")
        },
    ];
    let fixture = Fixture::with_history(second.clone(), entries).await;
    let mut superseded = fixture.entries[..2].to_vec();
    superseded.push(write(3, b"superseded"));
    fixture.publish_for(&first, &superseded).await;
    fixture.publish_for(&second, &fixture.entries[2..3]).await;
    fixture.install().await;

    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn checkpoint_scans_later_slots_after_a_forward_position_gap() {
    let fixture = Fixture::new().await;
    let class = fixture.head.retention_class;
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[
                (class, 1, &fixture.entries[..1]),
                (class, 2, &fixture.entries[2..3]),
                (class, 3, &fixture.entries[1..2]),
            ],
        )
        .await;
    fixture.install().await;

    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn checkpoint_scans_newly_cataloged_slots_for_recovered_copies() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 4);
    let third = return_to_uploader(&second, &second, 5);
    let entries = vec![
        barrier(1, 1),
        write(2, b"committed"),
        write(3, b"delayed"),
        barrier(4, 2),
        barrier(5, 3),
    ];
    let fixture = Fixture::with_history(third.clone(), entries).await;
    fixture.publish_for(&first, &fixture.entries[..2]).await;
    fixture.publish_for(&second, &fixture.entries[3..4]).await;
    fixture.install().await;
    assert_cut_unproved(&fixture).await;

    fixture
        .publish_windows(
            &third,
            120_000,
            &[(third.retention_class, 2, &fixture.entries[2..3])],
        )
        .await;
    verify_older(&fixture).await.unwrap();
}

#[tokio::test]
async fn checkpoint_stops_at_physical_gaps_and_fences() {
    let fixture = Fixture::new().await;
    let class = fixture.head.retention_class;
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[
                (class, 1, &fixture.entries[..1]),
                (class, 2, &fixture.entries[2..3]),
                (class, 4, &fixture.entries[1..2]),
            ],
        )
        .await;
    fixture.install().await;
    assert_cut_unproved(&fixture).await;

    let node_epoch = fixture.head.owner_node_epoch;
    let path = segment_path(fixture.head.generation, class, NODE, node_epoch, 3).unwrap();
    let fence = SegmentFence {
        fenced_node_epoch: node_epoch,
        sequence: 3,
        fenced_by_epoch: 2,
        created_at_ms: 120_000,
    };
    fixture
        .store
        .put(&path, fence.encode().unwrap(), PutMode::Create)
        .await
        .unwrap();
    assert_cut_unproved(&fixture).await;
}

async fn assert_cut_unproved(fixture: &Fixture) {
    assert!(
        matches!(verify_older(fixture).await, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point)
    );
}
