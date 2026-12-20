use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use bytes::Bytes;
use strata_substrate::{
    ByteRange, ChildObjectPage, Object, ObjectMeta, PutMode, Redundancy, StoreError, Stored,
};

use crate::coord::head::head_path;
use crate::repl::failover::ClaimReadiness;
use crate::repl::fenced_restore::{preflight_restore, write_restore};
use crate::repl::{DegradedSegment, degraded_segment_path, encode_rpc};

use super::*;

mod paging;

#[tokio::test]
async fn restore_verifies_overlapping_legacy_uploads_across_the_cut() {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    put_upload(&fixture, &fixture.entries[..3]).await;
    let repeated = [
        fixture.entries[1].clone(),
        fixture.entries[2].clone(),
        fixture.entries[3].clone(),
        write(5, b"restored"),
    ];
    put_upload(&fixture, &repeated).await;
    claim(&fixture, 3).await;
    let cursor = seal(&fixture, &fixture.store, 3).await;

    let outcome = restore_planned(&fixture, &fixture.store, &cursor)
        .await
        .unwrap();

    assert_eq!(outcome.barrier, LogPosition(6));
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        [
            fixture.entries[3].clone(),
            write(5, b"restored"),
            barrier(6, 2)
        ]
    );
}

#[tokio::test]
async fn restore_rejects_conflicting_legacy_upload_at_a_reclaimed_position() {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    put_upload(&fixture, &fixture.entries[..3]).await;
    put_upload(&fixture, &[write(2, b"conflicting legacy copy")]).await;
    claim(&fixture, 3).await;
    let cursor = seal(&fixture, &fixture.store, 3).await;

    let result = restore_planned(&fixture, &fixture.store, &cursor).await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::DegradedCoverage(point)) if point == super::point(&fixture.entries[1])
    ));
    assert_eq!(fixture.local.promised_epoch().await, fixture.head.epoch);
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        fixture.entries[3..]
    );
}

#[tokio::test]
async fn legacy_coverage_requires_the_complete_canonical_cut() {
    check_corrupt_cut_entry(2).await;
    check_corrupt_cut_entry(3).await;
}

async fn check_corrupt_cut_entry(position: u64) {
    let fixture = Fixture::new().await;
    let mut canonical = fixture.entries[..3].to_vec();
    canonical[usize::try_from(position - 1).unwrap()] =
        write(position, b"different canonical entry");
    prepare_suffix(&fixture, &canonical).await;
    claim(&fixture, 2).await;
    let cursor = seal(&fixture, &fixture.store, 2).await;
    put_upload(&fixture, &fixture.entries[1..2]).await;

    let result = restore_planned(&fixture, &fixture.store, &cursor).await;

    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point));
    assert_eq!(fixture.local.promised_epoch().await, fixture.head.epoch);
}

#[tokio::test]
async fn legacy_coverage_reports_attachment_change_before_a_reclaimed_mismatch() {
    check_reset_during_legacy_coverage(false, None).await;
    check_reset_during_legacy_coverage(false, Some(4)).await;
}

#[tokio::test]
async fn matching_legacy_coverage_rechecks_attachment_after_both_final_head_reads() {
    check_reset_during_legacy_coverage(true, Some(3)).await;
    check_reset_during_legacy_coverage(true, Some(4)).await;
}

async fn check_reset_during_legacy_coverage(matching: bool, head_read: Option<u64>) {
    let fixture = Fixture::new().await;
    prepare_suffix(&fixture, &fixture.entries[..3]).await;
    let entry = if matching {
        fixture.entries[1].clone()
    } else {
        write(2, b"conflicting legacy copy")
    };
    put_upload(&fixture, &[entry]).await;
    claim(&fixture, 2).await;
    let catalog_only_slot = segment_path(
        fixture.head.generation,
        RetentionClass::Hot,
        NODE,
        fixture.head.owner_node_epoch,
        1,
    )
    .unwrap();
    assert_ne!(catalog_only_slot, slot_path(&fixture, 1));
    let store = LegacyStore {
        fixture: &fixture,
        action: match head_read {
            Some(after_reads) => LegacyAction::ResetOnFinalHead {
                slot: catalog_only_slot,
                reads: AtomicU64::new(0),
                after_reads,
            },
            None => LegacyAction::ResetOnRead(catalog_only_slot),
        },
    };
    let cursor = seal(&fixture, &store, 2).await;

    let result = restore_planned(&fixture, &store, &cursor).await;

    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
        ),
        "{result:?}"
    );
    assert_eq!(
        fixture
            .log
            .load_meta()
            .await
            .unwrap()
            .unwrap()
            .promised_epoch,
        fixture.head.epoch
    );
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        fixture.entries[3..]
    );
}

async fn prepare_suffix(fixture: &Fixture, canonical: &[LogEntry]) {
    fixture.install().await;
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[(RetentionClass::Hot, 1, canonical)],
        )
        .await;
    fixture
        .persist_slot(
            &fixture.head,
            fixture.head.retention_class,
            1,
            &[write(5, b"restored")],
        )
        .await;
}

#[tokio::test]
async fn activation_rechecks_legacy_upload_landed_after_claim_preflight() {
    let fixture = Fixture::new().await;
    prepare_suffix(&fixture, &fixture.entries[..3]).await;
    check_activation_recheck(&fixture, &fixture.store, async || {
        put_upload(&fixture, &fixture.entries[1..2]).await;
    })
    .await;
}

#[tokio::test]
async fn activation_rechecks_legacy_uploads_listed_in_reverse_order() {
    let fixture = Fixture::new().await;
    prepare_suffix(&fixture, &fixture.entries[..3]).await;
    put_upload(&fixture, &fixture.entries[..1]).await;
    put_upload(&fixture, &fixture.entries[1..2]).await;
    let store = LegacyStore {
        fixture: &fixture,
        action: LegacyAction::ReverseAfterFirstList(AtomicBool::new(false)),
    };

    check_activation_recheck(&fixture, &store, async || {}).await;
}

#[tokio::test]
async fn activation_checks_same_claim_uploads_against_the_local_prefix() {
    let fixture = Fixture::new().await;
    prepare_suffix(&fixture, &fixture.entries[..3]).await;
    claim(&fixture, 2).await;
    put_upload_in_epoch(&fixture, Epoch(2), &fixture.entries[1..2]).await;
    let cursor = seal(&fixture, &fixture.store, 2).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let anchor = point(fixture.entries.last().unwrap());
    let planned = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();

    let result = preflight_restore(
        &snapshot,
        planned.sources(),
        &fixture.local,
        &fixture.log,
        anchor,
        true,
        None,
    )
    .await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::ActivationUploadMismatch(LogPosition(2)))
    ));
}

async fn check_activation_recheck<S: ObjectStore>(
    fixture: &Fixture,
    store: &S,
    after_preflight: impl AsyncFnOnce(),
) {
    let cursor = seal(fixture, store, 2).await;
    let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let anchor = point(fixture.entries.last().unwrap());
    let planned = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();
    let prefix = Arc::new(
        verify_claim_coverage(
            &snapshot,
            planned.sources(),
            &fixture.local,
            &fixture.log,
            anchor,
            &snapshot.head().owner_history[&1],
        )
        .await
        .unwrap()
        .0,
    );
    after_preflight().await;
    snapshot.verify_current().await.unwrap();
    let target = Epoch(2);
    ClaimReadiness::new(Arc::clone(&prefix), None)
        .fence(&fixture.log, &fixture.local, &snapshot, target)
        .await
        .unwrap();
    claim(fixture, 2).await;
    let claimed = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let (prefix, _) = preflight_restore(
        &claimed,
        planned.sources(),
        &fixture.local,
        &fixture.log,
        anchor,
        true,
        Some(prefix),
    )
    .await
    .unwrap();
    prefix
        .fence_checkpoint(&fixture.log, &fixture.local, &claimed, target, None)
        .await
        .unwrap();
    let outcome = write_restore(
        &claimed,
        planned.sources(),
        &fixture.local,
        &fixture.log,
        &prefix,
    )
    .await
    .unwrap();
    assert_eq!(outcome.barrier, LogPosition(6));
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        [
            fixture.entries[3].clone(),
            write(5, b"restored"),
            barrier(6, 2)
        ]
    );
}

#[tokio::test]
async fn legacy_coverage_reserves_a_second_scan_before_claiming() {
    const CUT: u64 = 256;
    const COPIES: u64 = 125;
    let fixture = repeated_overlaps(CUT, COPIES).await;
    put_upload(&fixture, &fixture.entries[..1]).await;
    let cursor = seal(&fixture, &fixture.store, CUT + COPIES + 2).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let anchor = point(fixture.entries.last().unwrap());
    let planned = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();

    let result = verify_claim_coverage(
        &snapshot,
        planned.sources(),
        &fixture.local,
        &fixture.log,
        anchor,
        &snapshot.head().owner_history[&1],
    )
    .await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    assert_eq!(fixture.local.promised_epoch().await, fixture.head.epoch);
}

pub(super) async fn put_upload(fixture: &Fixture, entries: &[LogEntry]) {
    put_upload_in_epoch(fixture, fixture.head.epoch, entries).await;
}

pub(super) async fn put_upload_in_epoch(fixture: &Fixture, epoch: Epoch, entries: &[LogEntry]) {
    let path = degraded_segment_path(
        PARTITION,
        epoch,
        entries.first().unwrap().position,
        entries.last().unwrap().position,
    )
    .unwrap();
    let upload = DegradedSegment {
        partition_id: PARTITION.to_owned(),
        epoch,
        entries: entries.to_vec(),
    };
    fixture
        .store
        .put(&path, encode_rpc(&upload).unwrap(), PutMode::Create)
        .await
        .unwrap();
}

enum LegacyAction {
    ResetOnRead(ObjectPath),
    ResetOnFinalHead {
        slot: ObjectPath,
        reads: AtomicU64,
        after_reads: u64,
    },
    ReverseAfterFirstList(AtomicBool),
    SingleEntryPages(paging::SingleEntryPages),
    ScriptedPages {
        tokens: &'static [&'static str],
        requests: AtomicU64,
    },
}

impl LegacyAction {
    fn resets_on(&self, path: &ObjectPath) -> bool {
        match self {
            Self::ResetOnRead(slot) => path == slot,
            Self::ResetOnFinalHead {
                slot,
                reads,
                after_reads,
            } if path == slot => {
                // The mismatch adds one head read before the two checks in
                // overlap.finish and the final checks in coverage and preflight.
                reads.store(*after_reads, Ordering::Relaxed);
                false
            }
            Self::ResetOnFinalHead { reads, .. } if path == &head_path(PARTITION).unwrap() => reads
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok_and(|n| n == 1),
            _ => false,
        }
    }
}

struct LegacyStore<'a> {
    fixture: &'a Fixture,
    action: LegacyAction,
}

impl ObjectStore for LegacyStore<'_> {
    fn redundancy(&self) -> Redundancy {
        self.fixture.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let mut object = self.fixture.store.get(path, range).await?;
        if let LegacyAction::SingleEntryPages(pages) = &self.action {
            pages.replace_on_reread(path, &mut object);
        }
        if self.action.resets_on(path) {
            let fixture = self.fixture;
            fixture.log.reset(fixture.cut.point).await.unwrap();
            fixture
                .log
                .append(None, &fixture.entries[3..])
                .await
                .unwrap();
        }
        Ok(object)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.fixture.store.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.fixture.store.put(path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.fixture.store.list(prefix, after).await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        if prefix.as_str().ends_with("/degraded") {
            match &self.action {
                LegacyAction::SingleEntryPages(pages) => {
                    return pages.list(self.fixture, prefix, continuation).await;
                }
                LegacyAction::ScriptedPages { tokens, requests } => {
                    let index = usize::try_from(requests.fetch_add(1, Ordering::Relaxed)).unwrap();
                    return Ok(ChildObjectPage {
                        paths: Vec::new(),
                        continuation: tokens.get(index).map(ToString::to_string),
                    });
                }
                _ => {}
            }
        }
        let mut page = self
            .fixture
            .store
            .list_child_objects_page(prefix, continuation, limit)
            .await?;
        if let LegacyAction::ReverseAfterFirstList(listed) = &self.action
            && prefix.as_str().ends_with("/degraded")
        {
            assert!(continuation.is_none() && page.continuation.is_none());
            assert_eq!(page.paths.len(), 2);
            if listed.swap(true, Ordering::Relaxed) {
                page.paths.reverse();
            }
        }
        Ok(page)
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.fixture.store.delete(path).await
    }
}
