use strata_substrate::VersionToken;

use crate::repl::fenced_restore::verify_trim_uploads;
use crate::repl::{LogRecord, MAX_ENTRIES_PER_RPC, MAX_FENCED_RESTORE_ENTRIES};

use super::*;

#[tokio::test]
async fn legacy_trim_listing_rejects_cursor_cycles_and_accepts_advancing_empty_pages() {
    let fixture = Fixture::new().await;
    for (tokens, cyclic, expected_requests) in [
        (&["A", "A"][..], true, 2),
        (&["A", "B", "A"][..], true, 3),
        (&["A", "B"][..], false, 3),
    ] {
        let store = LegacyStore {
            fixture: &fixture,
            action: LegacyAction::ScriptedPages {
                tokens,
                requests: AtomicU64::new(0),
            },
        };
        let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
        let result = verify_trim_uploads(&snapshot, fixture.cut.point.position).await;
        if cyclic {
            assert!(matches!(
                result,
                Err(FencedRestoreError::Replica(ReplError::DegradedListingCycle))
            ));
        } else {
            result.unwrap();
        }
        let LegacyAction::ScriptedPages { requests, .. } = store.action else {
            unreachable!()
        };
        assert_eq!(requests.into_inner(), expected_requests);
    }
}

#[tokio::test]
async fn protected_coverage_checks_legacy_uploads_past_the_first_window() {
    let boundary = MAX_FENCED_RESTORE_ENTRIES;
    let cut = boundary + 2;
    let end = cut as u64 + 1;
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(end));
    let entries = std::iter::once(barrier(1, 1))
        .chain((2..=end).map(|position| write(position, b"canonical")))
        .collect();
    let fixture = Fixture::with_history(head, entries).await;
    prepare_large_prefix(&fixture, cut).await;

    let conflict = write(boundary as u64 + 1, b"conflicting copy");
    let mut spanning = fixture.entries[boundary - 1..=cut].to_vec();
    spanning[1] = conflict.clone();
    let conflicting_upload = spanning.clone();
    spanning[1] = fixture.entries[boundary].clone();
    *spanning.last_mut().unwrap() = write(end, b"changed suffix");
    let mut pages = SingleEntryPages::new(true);
    pages.swap = Some(UploadSwap {
        path: degraded_segment_path(
            PARTITION,
            Epoch(1),
            LogPosition(boundary as u64),
            LogPosition(end),
        )
        .unwrap(),
        replacement: encode_rpc(&DegradedSegment {
            partition_id: PARTITION.to_owned(),
            epoch: Epoch(1),
            entries: spanning,
        })
        .unwrap(),
        reads: AtomicU64::new(0),
    });
    let store = LegacyStore {
        fixture: &fixture,
        action: LegacyAction::SingleEntryPages(pages),
    };
    let cursor = seal(&fixture, &store, 2).await;
    assert_eq!(
        verify_large_prefix(&fixture, &store, &cursor)
            .await
            .unwrap(),
        fixture.cut.point.position
    );
    put_upload(&fixture, &conflicting_upload).await;
    assert!(matches!(
        verify_large_prefix(&fixture, &store, &cursor).await,
        Err(FencedRestoreError::DegradedCoverage(point))
            if point == super::super::point(&conflict)
    ));
    let LegacyAction::SingleEntryPages(pages) = &store.action else {
        unreachable!()
    };
    assert_eq!(pages.starts.load(Ordering::Relaxed), 2);
    assert_eq!(
        pages.swap.as_ref().unwrap().reads.load(Ordering::Relaxed),
        1
    );
}

async fn verify_large_prefix(
    fixture: &Fixture,
    store: &LegacyStore<'_>,
    cursor: &ArchiveFenceCursor<'_, LegacyStore<'_>>,
) -> Result<LogPosition, FencedRestoreError> {
    let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let anchor = super::super::point(fixture.entries.last().unwrap());
    let planned = plan_sealed_recovery(&snapshot, anchor, &[cursor])
        .await
        .unwrap();
    verify_claim_coverage(
        &snapshot,
        planned.sources(),
        &fixture.local,
        &fixture.log,
        anchor,
        &snapshot.head().owner_history[&1],
    )
    .await
    .map(|(_, uploaded)| uploaded)
}

async fn prepare_large_prefix(fixture: &Fixture, cut: usize) {
    fixture.install().await;
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[(RetentionClass::Hot, 1, &fixture.entries[..cut])],
        )
        .await;
    fixture
        .persist_slot(
            &fixture.head,
            fixture.head.retention_class,
            1,
            &fixture.entries[cut..],
        )
        .await;
    for entries in fixture.entries.chunks(MAX_ENTRIES_PER_RPC) {
        put_upload(fixture, entries).await;
    }
    // This second copy spans the boundary and arrives before earlier pages.
    put_upload(
        fixture,
        &fixture.entries[MAX_FENCED_RESTORE_ENTRIES - 1..cut],
    )
    .await;
}

#[tokio::test]
async fn legacy_coverage_fits_the_same_slot_budget_in_both_page_orders() {
    check_legacy_page_order(false).await;
    check_legacy_page_order(true).await;
}

async fn check_legacy_page_order(reverse: bool) {
    const CUT: u64 = 256;
    const COPIES: u64 = 124;
    const SEAL: u64 = CUT + COPIES + 2;
    let fixture = repeated_overlaps(CUT, COPIES).await;
    for entry in &fixture.entries[..4] {
        put_upload(&fixture, std::slice::from_ref(entry)).await;
    }
    claim(&fixture, CUT + 1).await;
    let store = LegacyStore {
        fixture: &fixture,
        action: LegacyAction::SingleEntryPages(SingleEntryPages::new(reverse)),
    };
    let cursor = seal(&fixture, &store, SEAL).await;
    let result = restore_planned(&fixture, &store, &cursor).await;
    assert_eq!(result.unwrap().barrier, LogPosition(CUT + 3));
}

#[tokio::test]
async fn large_conflicting_legacy_copies_report_the_same_position_in_both_page_orders() {
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(10));
    let entries = std::iter::once(barrier(1, 1))
        .chain((2..=10).map(|position| write(position, b"canonical")))
        .collect();
    let fixture = Fixture::with_history(head, entries).await;
    fixture.install().await;
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[(RetentionClass::Hot, 1, &fixture.entries[..9])],
        )
        .await;
    fixture
        .persist_slot(
            &fixture.head,
            fixture.head.retention_class,
            1,
            &[write(11, b"restored")],
        )
        .await;
    claim(&fixture, 11).await;

    // The uploads exceed 64 MiB of wire bytes in aggregate. Fixed-size
    // fingerprints let either listing order reach the conflict at position 2.
    let payload = data_payload(8 * 1024 * 1024 - 128 * 1024);
    for position in 4..=9 {
        let entry = LogEntry {
            payload: payload.clone(),
            ..write(position, b"canonical")
        };
        put_upload(&fixture, &[entry]).await;
    }
    put_upload(&fixture, &fixture.entries[1..2]).await;
    let larger = LogEntry {
        payload: data_payload(2 * 1024 * 1024),
        ..fixture.entries[1].clone()
    };
    put_upload(&fixture, &[larger, fixture.entries[2].clone()]).await;

    for reverse in [false, true] {
        let store = LegacyStore {
            fixture: &fixture,
            action: LegacyAction::SingleEntryPages(SingleEntryPages::new(reverse)),
        };
        let cursor = seal(&fixture, &store, 2).await;
        let result = restore_planned(&fixture, &store, &cursor).await;
        assert!(
            matches!(result, Err(FencedRestoreError::DegradedCoverage(point))
                if point == super::super::point(&fixture.entries[1])),
            "reverse={reverse}: {result:?}"
        );
    }
}

fn data_payload(size: usize) -> Bytes {
    LogRecord::Data {
        payload: Bytes::from(vec![b'a'; size]),
    }
    .encode()
    .unwrap()
}

pub(super) struct SingleEntryPages {
    reverse: bool,
    starts: AtomicU64,
    swap: Option<UploadSwap>,
}

struct UploadSwap {
    path: ObjectPath,
    replacement: Bytes,
    reads: AtomicU64,
}

impl SingleEntryPages {
    fn new(reverse: bool) -> Self {
        Self {
            reverse,
            starts: AtomicU64::new(0),
            swap: None,
        }
    }

    pub(super) fn replace_on_reread(&self, path: &ObjectPath, object: &mut Object) {
        if let Some(swap) = &self.swap
            && path == &swap.path
            && swap.reads.fetch_add(1, Ordering::Relaxed) > 0
        {
            object.bytes = swap.replacement.clone();
            object.token = VersionToken::new("replacement");
        }
    }

    pub(super) async fn list(
        &self,
        fixture: &Fixture,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildObjectPage, StoreError> {
        if continuation.is_none() {
            self.starts.fetch_add(1, Ordering::Relaxed);
        }
        let mut uploads = fixture.store.list(Some(prefix), None).await?;
        if self.reverse {
            uploads.reverse();
        }
        // A provider can repeat a path across pages. The coverage proof still
        // uses a single body read for the boundary-spanning upload.
        let copies = if self.swap.is_some() { 2 } else { 1 };
        let index = continuation.map_or(0, |cursor| cursor.parse::<usize>().unwrap());
        Ok(ChildObjectPage {
            paths: uploads
                .get(index / copies)
                .map(|object| object.path.clone())
                .into_iter()
                .collect(),
            continuation: (index + 1 < uploads.len() * copies).then(|| (index + 1).to_string()),
        })
    }
}
