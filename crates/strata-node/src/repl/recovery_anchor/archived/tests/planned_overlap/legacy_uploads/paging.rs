use crate::repl::LogRecord;

use super::*;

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
        action: LegacyAction::SingleEntryPages { reverse },
    };
    let cursor = seal(&fixture, &store, SEAL).await;
    let result = restore_planned(&fixture, &store, &cursor).await;
    assert_eq!(result.unwrap().barrier, LogPosition(CUT + 3));
}

#[tokio::test]
async fn conflicting_legacy_copies_charge_the_largest_entry_in_both_page_orders() {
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

    // Six uploads contribute roughly 63 MiB of wire bytes. Either copy
    // can appear first at position 2, where the larger one crosses 64 MiB.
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
            action: LegacyAction::SingleEntryPages { reverse },
        };
        let cursor = seal(&fixture, &store, 2).await;
        let result = restore_planned(&fixture, &store, &cursor).await;
        assert!(
            matches!(result, Err(FencedRestoreError::ReplayBudgetExceeded { .. })),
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
