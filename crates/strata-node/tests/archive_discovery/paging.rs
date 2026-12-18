use std::sync::Mutex;
use std::sync::atomic::Ordering;

use strata_node::coord::{ARCHIVE_DISCOVERY_BATCH_SIZE, CoordError};
use strata_substrate::{ChildPrefixPage, ObjectPath, StoreError};

use super::support::ListPage;
use super::{
    INCARNATION, OWNER, TestStore, TierProfile, assert_scan_finished, candidate_ids, create_head,
    head, heartbeat, next_batch, observe_expired, open_scan,
};

pub(super) fn page(
    requested_continuation: Option<&'static str>,
    ids: &[String],
    continuation: Option<&str>,
) -> ListPage {
    let root = ObjectPath::parse("partitions").unwrap();
    ListPage {
        requested_continuation,
        result: Ok(ChildPrefixPage {
            prefixes: ids.iter().map(|id| root.child(id).unwrap()).collect(),
            continuation: continuation.map(str::to_owned),
        }),
    }
}

#[tokio::test]
async fn processes_each_page_in_bounded_batches_and_retries_the_failed_continuation() {
    let first: Vec<_> = (0..=ARCHIVE_DISCOVERY_BATCH_SIZE)
        .rev()
        .map(|i| format!("a-{i:03}"))
        .collect();
    let last = ["z-last".into(), "hinted".into()];
    let store = TestStore {
        pages: Some(Mutex::new(
            [
                page(None, &first, Some("empty-page")),
                page(Some("empty-page"), &[], Some("last-page")),
                ListPage {
                    requested_continuation: Some("last-page"),
                    result: Err(StoreError::Unavailable("last page failed".into())),
                },
                page(Some("last-page"), &last, None),
            ]
            .into(),
        )),
        ..TestStore::default()
    };
    let mut record = heartbeat();
    record.degraded_owned.push("hinted".into());
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    for id in first.iter().chain(&last) {
        create_head(&store, &head(id, OWNER, INCARNATION, TierProfile::Full))
            .await
            .unwrap();
    }
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let hinted = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&hinted.candidates), ["hinted"]);
    assert_eq!(store.head_reads.swap(0, Ordering::Relaxed), 1);
    assert_eq!(store.pages.as_ref().unwrap().lock().unwrap().len(), 4);

    let batch = next_batch(&mut scan, &mut tracker, &clock).await;
    let expected: Vec<_> = first[1..].iter().rev().map(String::as_str).collect();
    assert_eq!(candidate_ids(&batch.candidates), expected);
    assert_eq!(
        store.head_reads.swap(0, Ordering::Relaxed),
        ARCHIVE_DISCOVERY_BATCH_SIZE
    );
    let remainder = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&remainder.candidates), [first[0].as_str()]);
    assert_eq!(store.head_reads.swap(0, Ordering::Relaxed), 1);
    let empty = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&empty.candidates), [] as [&str; 0]);
    assert!(matches!(
        scan.next_batch(&mut tracker, &clock).await,
        Err(CoordError::Store(StoreError::Unavailable(_)))
    ));
    assert_eq!(store.head_reads.load(Ordering::Relaxed), 0);
    let recovered = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&recovered.candidates), ["z-last"]);
    assert_eq!(store.head_reads.load(Ordering::Relaxed), 1);
    assert_scan_finished(&mut scan, &mut tracker, &clock).await;
}
