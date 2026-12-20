use std::sync::atomic::{AtomicU64, Ordering};

use strata_substrate::{Epoch, ObjectPath};

use crate::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, ArchiveReadError, FenceRetention, FenceStep,
    plan_sealed_recovery, segment_path,
};
use crate::repl::fenced_restore::verify_claim_coverage;
use crate::repl::{FencedRestoreOutcome, MAX_PLANNED_RESTORE_SLOTS, restore_fenced_journal};

use super::unreadable::{CatalogRead, ReadAction};
use super::*;

mod activation;
pub(super) mod attachment;
mod legacy_uploads;

#[tokio::test]
async fn planned_restore_matches_reclaimed_overlaps_on_both_passes() {
    let fixture = Fixture::new().await;
    let outcome = restore_overlap(&fixture, fixture.entries[1].clone())
        .await
        .unwrap();
    assert_eq!(outcome.archived_through.position, LogPosition(5));
    assert_eq!(outcome.barrier, LogPosition(6));
    assert_eq!(fixture.local.commit_index().await, LogPosition(4));
    let entries = fixture.log.read(LogPosition(1), 8).await.unwrap();
    assert_eq!(entries[0], fixture.entries[3]);
    assert_eq!(entries[1], write(5, b"restored"));
    assert_eq!(entries[2], barrier(6, 2));
}

#[tokio::test]
async fn planned_restore_rejects_a_different_reclaimed_copy_before_staging() {
    let fixture = Fixture::new().await;
    let result = restore_overlap(&fixture, write(2, b"different copy")).await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::JournalChain(LogPosition(2))
        )))
    ));
    assert_eq!(fixture.local.commit_index().await, LogPosition(4));
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        fixture.entries[3..]
    );
    assert_eq!(
        fixture
            .log
            .load_meta()
            .await
            .unwrap()
            .unwrap()
            .promised_epoch,
        Epoch(1)
    );
}

#[tokio::test]
async fn planned_restore_checks_the_transcript_past_the_last_reclaimed_overlap() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    let mut canonical = fixture.entries[..3].to_vec();
    canonical[2] = write(3, b"different canonical tail");
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[(RetentionClass::Hot, 1, &canonical)],
        )
        .await;
    let class = fixture.head.retention_class;
    fixture
        .persist_slot(&fixture.head, class, 1, &fixture.entries[..1])
        .await;
    fixture
        .persist_slot(&fixture.head, class, 2, &[write(5, b"restored")])
        .await;
    claim(&fixture, 3).await;
    let cursor = seal(&fixture, &fixture.store, 3).await;

    let result = restore_planned(&fixture, &fixture.store, &cursor).await;
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point
        ),
        "{result:?}"
    );
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        fixture.entries[3..]
    );
}

#[tokio::test]
async fn planned_restore_reports_head_handoff_during_failed_reclaimed_comparison() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    let path = fixture
        .publish_for(&fixture.head, &fixture.entries[..1])
        .await;
    fixture
        .persist_slot(
            &fixture.head,
            fixture.head.retention_class,
            2,
            &fixture.entries[1..],
        )
        .await;
    claim(&fixture, 3).await;
    let cursor = seal(&fixture, &fixture.store, 3).await;
    assert!(matches!(
        restore_planned(&fixture, &fixture.store, &cursor).await,
        Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point
    ));

    let (head, token) = load_head(&fixture.store, PARTITION).await.unwrap();
    let successor = head
        .next_takeover(
            "node-c",
            head.write_nonce + 1,
            Some(ArchiveFenceRef {
                survivor_node: head.owner.clone(),
                next_seq: 3,
            }),
        )
        .unwrap();
    let store = CatalogRead {
        store: &fixture.store,
        path,
        action: ReadAction::HandOff(Box::new(successor), token),
    };
    let cursor = seal(&fixture, &store, 3).await;
    let result = restore_planned(&fixture, &store, &cursor).await;
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replay(FencedReplayError::HeadChanged))
        ),
        "{result:?}"
    );
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        fixture.entries[3..]
    );
}

#[tokio::test]
async fn planned_claim_preflight_reserves_both_sealed_scans() {
    check_claim_slot_budget(253).await;
    check_claim_slot_budget(128).await;
}

async fn check_claim_slot_budget(copies: u64) {
    const CUT: u64 = 256;
    let fixture = repeated_overlaps(CUT, copies).await;
    let cursor = seal(&fixture, &fixture.store, CUT + copies + 2).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let anchor = point(fixture.entries.last().unwrap());
    let planned = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();
    let previous = &snapshot.head().owner_history[&1];

    let result = verify_claim_coverage(
        &snapshot,
        planned.sources(),
        &fixture.local,
        &fixture.log,
        anchor,
        previous,
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    assert_eq!(
        load_head(&fixture.store, PARTITION).await.unwrap(),
        (snapshot.head().clone(), snapshot.token().clone())
    );
    assert_eq!(fixture.local.promised_epoch().await, fixture.head.epoch);
}

#[tokio::test]
async fn planned_restore_counts_pinned_checkpoint_reads_across_the_attempt() {
    check_pinned_slot_budget(256, true).await;
    check_pinned_slot_budget(257, false).await;
}

async fn check_pinned_slot_budget(cut: u64, fits: bool) {
    const COPIES: u64 = 125;
    let sequence = cut + COPIES + 2;
    let fixture = repeated_overlaps(cut, COPIES).await;
    publish_claim(&fixture, cut + 1, Some(&fixture.older)).await;
    let reads = AtomicU64::new(0);
    let store = counting_store(&fixture, &reads);
    let cursor = seal(&fixture, &store, sequence).await;
    reads.store(0, Ordering::Relaxed);
    let result = restore_planned(&fixture, &store, &cursor).await;

    if fits {
        result.unwrap();
        assert_eq!(
            reads.load(Ordering::Relaxed),
            2 * (sequence + cut * (COPIES + 1)) + cut
        );
    } else {
        assert!(
            matches!(
                result,
                Err(FencedRestoreError::Replay(FencedReplayError::Replay(
                    ReplayError::Archive(ArchiveReadError::SlotReadLimit)
                )))
            ),
            "{result:?}"
        );
        assert!(reads.load(Ordering::Relaxed) <= MAX_PLANNED_RESTORE_SLOTS);
        assert_eq!(
            fixture.log.read(LogPosition(1), 8).await.unwrap(),
            fixture.entries[fixture.entries.len() - 1..]
        );
    }
}

#[tokio::test]
async fn backward_overlaps_over_budget_fail_before_fencing_the_replica() {
    const CUT: u64 = 256;
    const COPIES: u64 = 128;
    const SEAL: u64 = CUT + COPIES + 2;
    let fixture = repeated_overlaps(CUT, COPIES).await;
    claim(&fixture, CUT + 1).await;
    let reads = AtomicU64::new(0);
    let store = counting_store(&fixture, &reads);
    let cursor = seal(&fixture, &store, SEAL).await;
    reads.store(0, Ordering::Relaxed);
    let result = restore_planned(&fixture, &store, &cursor).await;
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replay(FencedReplayError::Replay(
                ReplayError::Archive(ArchiveReadError::SlotReadLimit)
            )))
        ),
        "{result:?}"
    );
    let reads = reads.load(Ordering::Relaxed);
    let first_pass_reads = SEAL + CUT * (COPIES + 1);
    assert_eq!(reads, first_pass_reads);
    assert_eq!(fixture.local.promised_epoch().await, fixture.head.epoch);
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        [write(CUT + 1, b"canonical")]
    );
}

fn slot_path(fixture: &Fixture, sequence: u64) -> ObjectPath {
    segment_path(
        fixture.head.generation,
        fixture.head.retention_class,
        &fixture.head.owner,
        fixture.head.owner_node_epoch,
        sequence,
    )
    .unwrap()
}

fn counting_store<'a>(fixture: &'a Fixture, reads: &'a AtomicU64) -> CatalogRead<'a> {
    let first_path = slot_path(fixture, 1);
    let (directory, _) = first_path.as_str().rsplit_once('/').unwrap();
    CatalogRead {
        store: &fixture.store,
        path: ObjectPath::parse(directory).unwrap(),
        action: ReadAction::CountSlots(reads),
    }
}

async fn repeated_overlaps(cut: u64, copies: u64) -> Fixture {
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(cut + 1));
    let entries = std::iter::once(barrier(1, 1))
        .chain((2..=cut + 1).map(|position| write(position, b"canonical")))
        .collect();
    let fixture = Fixture::with_history(head, entries).await;
    fixture.install().await;
    let class = fixture.head.retention_class;
    let windows: Vec<_> = (1..=cut)
        .zip(fixture.entries.iter())
        .map(|(sequence, entry)| (class, sequence, std::slice::from_ref(entry)))
        .collect();
    fixture
        .publish_windows(&fixture.head, 60_000, &windows)
        .await;
    for sequence in cut + 1..=cut + copies {
        fixture
            .persist_slot(&fixture.head, class, sequence, &fixture.entries[..2])
            .await;
    }
    fixture
        .persist_slot(
            &fixture.head,
            class,
            cut + copies + 1,
            &[write(cut + 2, b"restored")],
        )
        .await;
    fixture
}

async fn restore_overlap(
    fixture: &Fixture,
    recovered: LogEntry,
) -> Result<FencedRestoreOutcome, FencedRestoreError> {
    prepare_overlap(fixture, recovered).await;
    claim(fixture, 3).await;
    let cursor = seal(fixture, &fixture.store, 3).await;
    restore_planned(fixture, &fixture.store, &cursor).await
}

async fn prepare_overlap(fixture: &Fixture, recovered: LogEntry) -> ObjectPath {
    fixture.install().await;
    let catalog = fixture
        .publish_for(&fixture.head, &fixture.entries[..3])
        .await;
    fixture
        .persist_slot(
            &fixture.head,
            fixture.head.retention_class,
            2,
            &[
                recovered,
                fixture.entries[2].clone(),
                fixture.entries[3].clone(),
                write(5, b"restored"),
            ],
        )
        .await;
    catalog
}

async fn seal<'a, S: ObjectStore>(
    fixture: &Fixture,
    store: &'a S,
    sequence: u64,
) -> ArchiveFenceCursor<'a, S> {
    let mut cursor = ArchiveFenceCursor::new(
        PARTITION,
        fixture.head.generation,
        fixture.head.retention_class,
        ArchiveIncarnation {
            node_id: fixture.head.owner.clone(),
            node_epoch: fixture.head.owner_node_epoch,
        },
        Epoch(2),
        120_000,
        &FenceRetention::Protected(store),
    )
    .unwrap();
    for occupied in 1..sequence {
        assert_eq!(
            cursor.next().await.unwrap(),
            FenceStep::Occupied { sequence: occupied }
        );
    }
    assert!(matches!(
        cursor.next().await.unwrap(),
        FenceStep::Sealed { fence, .. } if fence.sequence == sequence
    ));
    cursor
}

async fn claim(fixture: &Fixture, next_seq: u64) {
    publish_claim(fixture, next_seq, None).await;
}

async fn publish_claim(fixture: &Fixture, next_seq: u64, pinned: Option<&SealedRecoveryAnchor>) {
    publish_claim_for(fixture, next_seq, pinned, 10).await;
}

async fn publish_claim_for(
    fixture: &Fixture,
    next_seq: u64,
    pinned: Option<&SealedRecoveryAnchor>,
    boot: u64,
) {
    let (head, token) = load_head(&fixture.store, PARTITION).await.unwrap();
    let mut successor = head
        .next_takeover_with_node_epoch(
            "node-b",
            boot,
            head.write_nonce + 1,
            Some(ArchiveFenceRef {
                survivor_node: NODE.to_owned(),
                next_seq,
            }),
        )
        .unwrap();
    if let Some(pinned) = pinned {
        successor.sealed_recovery_required = true;
        successor.sealed_recovery_anchor = Some(Box::new(pinned.clone()));
    }
    assert!(matches!(
        cas_update_head(&fixture.store, &token, &successor)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
}

async fn restore_planned<S: ObjectStore>(
    fixture: &Fixture,
    store: &S,
    cursor: &ArchiveFenceCursor<'_, S>,
) -> Result<FencedRestoreOutcome, FencedRestoreError> {
    let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let anchor = point(fixture.entries.last().unwrap());
    let planned = plan_sealed_recovery(&snapshot, anchor, &[cursor])
        .await
        .unwrap();
    restore_fenced_journal(
        &snapshot,
        planned.sources(),
        &fixture.local,
        &fixture.log,
        anchor,
    )
    .await
}
