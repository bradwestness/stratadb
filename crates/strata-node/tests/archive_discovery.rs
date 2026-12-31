use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use strata_node::coord::{
    ARCHIVE_DISCOVERY_BATCH_SIZE, ArchiveDiscoveryBatch, ArchiveTakeoverScan, CoordError,
    DEFAULT_LIVENESS_EXPIRY, HeadCasOutcome, LivenessRecord, LivenessTracker, NodeCapabilities,
    PartitionHead, PartitionState, TierProfile, cap_owned_partition_list, cas_update_head,
    create_head, head_path, liveness_path, load_head,
};
use strata_substrate::memory::{ManualClock, MemoryObjectStore};
use strata_substrate::{ObjectStore, PutMode, StoreError};

use support::TestStore;

#[path = "archive_discovery/paging.rs"]
mod paging;
#[path = "archive_discovery/support.rs"]
mod support;

#[path = "archive_discovery/takeover.rs"]
mod takeover;

const OWNER: &str = "node-a";
const INCARNATION: u64 = 41;

fn heartbeat() -> LivenessRecord {
    LivenessRecord {
        node_id: OWNER.into(),
        zone: "zone-a".into(),
        advertise_addr: "http://localhost:3300".into(),
        incarnation: INCARNATION,
        heartbeat_seq: 1,
        write_nonce: 1,
        wall_us: 0,
        renewed_at_ms: 0,
        capabilities: NodeCapabilities::default(),
        degraded_owned: Vec::new(),
        degraded_owned_truncated: false,
        oblog_owned: Vec::new(),
        oblog_owned_truncated: false,
        warm_following: Vec::new(),
    }
}

async fn observe_expired(
    store: &impl ObjectStore,
    record: &LivenessRecord,
) -> (LivenessTracker, ManualClock) {
    let clock = ManualClock::default();
    let mut tracker = LivenessTracker::default();
    store
        .put(
            &liveness_path(OWNER).unwrap(),
            record.to_json_bytes().unwrap(),
            PutMode::Create,
        )
        .await
        .unwrap();
    assert!(tracker.poll_node(store, OWNER, &clock).await.unwrap());
    clock.advance(DEFAULT_LIVENESS_EXPIRY);
    (tracker, clock)
}

async fn update_heartbeat(store: &impl ObjectStore, record: &LivenessRecord) {
    let path = liveness_path(OWNER).unwrap();
    let token = store.head(&path).await.unwrap().token;
    store
        .put(
            &path,
            record.to_json_bytes().unwrap(),
            PutMode::Update(token),
        )
        .await
        .unwrap();
}

fn head(id: &str, owner: &str, incarnation: u64, profile: TierProfile) -> PartitionHead {
    let mut head =
        PartitionHead::initial(id, owner, BTreeSet::from([owner.to_owned()]), 1).unwrap();
    head.tier_profile = profile;
    head.degraded = profile == TierProfile::Full;
    head.owner_node_epoch = incarnation;
    head.owner_history.get_mut(&1).unwrap().node_epoch = incarnation;
    head
}

async fn open_scan<'a, S: ObjectStore>(
    store: &'a S,
    tracker: &mut LivenessTracker,
    clock: &ManualClock,
) -> ArchiveTakeoverScan<'a, S> {
    tracker
        .archive_takeover_scan(store, OWNER, clock)
        .await
        .unwrap()
}

async fn next_batch(
    scan: &mut ArchiveTakeoverScan<'_, impl ObjectStore>,
    tracker: &mut LivenessTracker,
    clock: &ManualClock,
) -> ArchiveDiscoveryBatch {
    scan.next_batch(tracker, clock).await.unwrap().unwrap()
}

fn candidate_ids(candidates: &[PartitionHead]) -> Vec<&str> {
    candidates
        .iter()
        .map(|head| head.partition_id.as_str())
        .collect()
}

async fn assert_scan_finished(
    scan: &mut ArchiveTakeoverScan<'_, impl ObjectStore>,
    tracker: &mut LivenessTracker,
    clock: &ManualClock,
) {
    assert!(scan.next_batch(tracker, clock).await.unwrap().is_none());
}

#[tokio::test]
async fn untruncated_hints_prioritize_known_heads_and_reconcile_new_ownership() {
    let store = MemoryObjectStore::default();
    let mut record = heartbeat();
    record.degraded_owned = ["z-owned", "a-stale", "m-deleted"]
        .map(str::to_owned)
        .to_vec();
    record.oblog_owned = ["z-owned", "b-object"].map(str::to_owned).to_vec();
    let replicated = PartitionHead::initial(
        "c-later",
        OWNER,
        BTreeSet::from([OWNER.into(), "node-b".into()]),
        1,
    )
    .unwrap()
    .next_activate(2)
    .unwrap();
    let token = create_head(&store, &replicated).await.unwrap();
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    let heads = [
        head("z-owned", OWNER, INCARNATION, TierProfile::Full),
        head("b-object", OWNER, INCARNATION, TierProfile::Object),
        head("a-stale", "node-b", INCARNATION, TierProfile::Full),
        head("d-unlisted", OWNER, INCARNATION, TierProfile::Object),
    ];
    for head in heads {
        create_head(&store, &head).await.unwrap();
    }
    let shrunk = replicated
        .next_shrink_degraded_with_node_epoch(OWNER, INCARNATION, 3)
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &shrunk).await.unwrap()
    else {
        panic!("expected the shrink to commit");
    };
    let activated = head.next_activate(4).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &activated).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let hinted = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&hinted.candidates), ["b-object", "z-owned"]);
    let listed = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&listed.candidates), ["c-later", "d-unlisted"]);
    assert_scan_finished(&mut scan, &mut tracker, &clock).await;
}

#[tokio::test]
async fn degraded_truncation_finds_partitions_beyond_the_liveness_cap_in_bounded_batches() {
    let store = TestStore::default();
    let mut record = heartbeat();
    let all_ids = (0..1_001)
        .map(|index| format!("p-{index:04}"))
        .collect::<Vec<_>>();
    (record.degraded_owned, record.degraded_owned_truncated) =
        cap_owned_partition_list(all_ids.clone());
    assert!(record.degraded_owned_truncated);
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    for id in &all_ids {
        create_head(&store, &head(id, OWNER, INCARNATION, TierProfile::Full))
            .await
            .unwrap();
    }
    create_head(
        &store,
        &head("z-obj", OWNER, INCARNATION, TierProfile::Object),
    )
    .await
    .unwrap();
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let mut discovered = Vec::new();
    while let Some(batch) = scan.next_batch(&mut tracker, &clock).await.unwrap() {
        let reads = store.head_reads.swap(0, Ordering::Relaxed);
        assert!(reads <= ARCHIVE_DISCOVERY_BATCH_SIZE);
        assert_eq!(reads, batch.candidates.len());
        discovered.extend(batch.candidates.into_iter().map(|head| head.partition_id));
    }
    assert_eq!(discovered, [all_ids, vec!["z-obj".into()]].concat());
}

#[tokio::test]
async fn object_log_truncation_finds_both_stateless_profiles_and_ignores_terminal_heads() {
    let store = MemoryObjectStore::default();
    let mut record = heartbeat();
    record.degraded_owned.push("p-hinted".into());
    record.oblog_owned_truncated = true;
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    let mut terminal = head("p-dropped", OWNER, INCARNATION, TierProfile::MemoryObject);
    terminal.state = PartitionState::Dropped;
    for head in [
        head("p-object", OWNER, INCARNATION, TierProfile::Object),
        head(
            "p-memory",
            OWNER,
            INCARNATION - 1,
            TierProfile::MemoryObject,
        ),
        head("p-other-full", OWNER, INCARNATION, TierProfile::Full),
        terminal,
    ] {
        create_head(&store, &head).await.unwrap();
    }

    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let hinted = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(hinted.candidates, Vec::<PartitionHead>::new());
    let listed = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(
        candidate_ids(&listed.candidates),
        ["p-memory", "p-object", "p-other-full"]
    );
}

#[tokio::test]
async fn renewed_regressed_heartbeat_does_not_hide_newer_head_or_block_rediscovery() {
    let store = MemoryObjectStore::default();
    let mut record = heartbeat();
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    for (id, incarnation) in [("older", INCARNATION), ("newer", INCARNATION + 1)] {
        create_head(&store, &head(id, OWNER, incarnation, TierProfile::Full))
            .await
            .unwrap();
    }
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    record.heartbeat_seq += 1;
    update_heartbeat(&store, &record).await;
    assert_eq!(
        candidate_ids(&next_batch(&mut scan, &mut tracker, &clock).await.candidates),
        ["newer"]
    );

    let path = liveness_path(OWNER).unwrap();
    store.delete(&path).await.unwrap();
    tracker.mark_missing(OWNER);
    store
        .put(&path, record.to_json_bytes().unwrap(), PutMode::Create)
        .await
        .unwrap();
    let mut reopened = open_scan(&store, &mut tracker, &clock).await;
    assert_eq!(
        candidate_ids(
            &next_batch(&mut reopened, &mut tracker, &clock)
                .await
                .candidates
        ),
        ["newer"]
    );
}

#[tokio::test]
async fn newer_heartbeat_seen_during_scan_uses_a_fresh_monotonic_expiry_window() {
    let store = MemoryObjectStore::default();
    let mut record = heartbeat();
    record.degraded_owned.push("newer".into());
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    create_head(
        &store,
        &head("newer", OWNER, INCARNATION + 1, TierProfile::Full),
    )
    .await
    .unwrap();
    let mut scan = open_scan(&store, &mut tracker, &clock).await;

    record.incarnation += 1;
    update_heartbeat(&store, &record).await;
    let batch = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(batch.candidates, Vec::<PartitionHead>::new());

    clock.set_wall(u64::MAX);
    let mut live_scan = open_scan(&store, &mut tracker, &clock).await;
    let batch = next_batch(&mut live_scan, &mut tracker, &clock).await;
    assert_eq!(batch.candidates, Vec::<PartitionHead>::new());
    create_head(
        &store,
        &head("latest", OWNER, INCARNATION + 2, TierProfile::Object),
    )
    .await
    .unwrap();
    let listed = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&listed.candidates), ["latest"]);

    clock.advance(DEFAULT_LIVENESS_EXPIRY);
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let batch = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&batch.candidates), ["newer"]);
    let listed = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&listed.candidates), ["latest"]);
}

#[tokio::test]
async fn fresh_observer_reconciles_unhinted_heads_during_live_heartbeat_renewals() {
    let store = MemoryObjectStore::default();
    let clock = ManualClock::default();
    let mut tracker = LivenessTracker::default();
    let mut record = heartbeat();
    let path = liveness_path(OWNER).unwrap();
    store
        .put(&path, record.to_json_bytes().unwrap(), PutMode::Create)
        .await
        .unwrap();
    for (id, incarnation) in [("current", INCARNATION), ("newer", INCARNATION + 1)] {
        create_head(&store, &head(id, OWNER, incarnation, TierProfile::Full))
            .await
            .unwrap();
    }

    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    clock.advance(DEFAULT_LIVENESS_EXPIRY / 2);
    record.heartbeat_seq += 1;
    update_heartbeat(&store, &record).await;
    clock.advance(DEFAULT_LIVENESS_EXPIRY / 2);
    let candidates = next_batch(&mut scan, &mut tracker, &clock).await.candidates;
    assert_eq!(candidate_ids(&candidates), ["newer"]);
    assert_scan_finished(&mut scan, &mut tracker, &clock).await;

    store.delete(&path).await.unwrap();
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let candidates = next_batch(&mut scan, &mut tracker, &clock).await.candidates;
    assert_eq!(candidate_ids(&candidates), ["current", "newer"]);
}

#[tokio::test]
async fn corrupt_head_is_reported_without_blocking_other_partitions() {
    let store = MemoryObjectStore::default();
    let mut record = heartbeat();
    record.degraded_owned_truncated = true;
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    create_head(
        &store,
        &head("a-first", OWNER, INCARNATION, TierProfile::Full),
    )
    .await
    .unwrap();
    let path = head_path("b-second").unwrap();
    let wrong = store
        .put(&path, Bytes::from_static(b"invalid"), PutMode::Create)
        .await
        .unwrap();
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let batch = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(batch.candidates[0].partition_id, "a-first");
    assert_eq!(batch.issues[0].partition_id, "b-second");
    assert!(matches!(batch.issues[0].error, CoordError::Codec(_)));
    assert_scan_finished(&mut scan, &mut tracker, &clock).await;

    let fixed = head("b-second", OWNER, INCARNATION, TierProfile::Full)
        .to_json_bytes()
        .unwrap();
    store
        .put(&path, fixed, PutMode::Update(wrong.token))
        .await
        .unwrap();
    let (repaired, _) = load_head(&store, &batch.issues[0].partition_id)
        .await
        .unwrap();
    assert_eq!(repaired.partition_id, "b-second");
}

#[tokio::test]
async fn unreadable_head_preserves_candidates_and_does_not_stall_later_batches() {
    let store = TestStore {
        unavailable: Some(head_path("b-unreadable").unwrap()),
        ..TestStore::default()
    };
    let mut record = heartbeat();
    record.degraded_owned = ["a-first", "b-unreadable"].map(str::to_owned).to_vec();
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    for id in ["a-first", "b-unreadable", "z-later"] {
        create_head(&store, &head(id, OWNER, INCARNATION, TierProfile::Full))
            .await
            .unwrap();
    }
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    let batch = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&batch.candidates), ["a-first"]);
    let [issue] = batch.issues.as_slice() else {
        panic!("expected exactly one unreadable head");
    };
    assert_eq!(issue.partition_id, "b-unreadable");
    assert!(matches!(
        issue.error,
        CoordError::Store(StoreError::Unavailable(_))
    ));
    let later = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&later.candidates), ["z-later"]);
    assert!(later.issues.is_empty());
    assert_scan_finished(&mut scan, &mut tracker, &clock).await;
    assert!(matches!(
        load_head(&store, &issue.partition_id).await,
        Err(CoordError::Store(StoreError::Unavailable(_)))
    ));
}

#[tokio::test]
async fn cancelling_a_partial_batch_leaves_all_its_heads_available() {
    let store = TestStore {
        pause: Some(head_path("b-second").unwrap()),
        pages: Some(std::sync::Mutex::new(
            [paging::page(
                None,
                &["a-first".into(), "b-second".into()],
                None,
            )]
            .into(),
        )),
        ..TestStore::default()
    };
    let (mut tracker, clock) = observe_expired(&store, &heartbeat()).await;
    for id in ["a-first", "b-second"] {
        create_head(&store, &head(id, OWNER, INCARNATION, TierProfile::Full))
            .await
            .unwrap();
    }
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    tokio::select! {
        biased;
        result = scan.next_batch(&mut tracker, &clock) => panic!("batch completed before cancellation: {result:?}"),
        () = store.paused.notified() => {}
    }
    assert_eq!(store.head_reads.load(Ordering::Relaxed), 2);

    store.resume.notify_one();
    let batch = next_batch(&mut scan, &mut tracker, &clock).await;
    assert_eq!(candidate_ids(&batch.candidates), ["a-first", "b-second"]);
    assert_eq!(store.head_reads.load(Ordering::Relaxed), 4);
    assert_scan_finished(&mut scan, &mut tracker, &clock).await;
}

#[tokio::test]
async fn heartbeat_deleted_during_body_read_leaves_candidates_and_head_issues() {
    let path = liveness_path(OWNER).unwrap();
    let mut record = heartbeat();
    let store = TestStore {
        pause: Some(path.clone()),
        ..TestStore::default()
    };
    store.resume.notify_one();
    let (mut tracker, clock) = observe_expired(&store, &record).await;
    store.paused.notified().await;
    create_head(
        &store,
        &head("a-valid", OWNER, INCARNATION, TierProfile::Full),
    )
    .await
    .unwrap();
    store
        .put(
            &head_path("b-invalid").unwrap(),
            Bytes::from_static(b"invalid"),
            PutMode::Create,
        )
        .await
        .unwrap();
    let mut scan = open_scan(&store, &mut tracker, &clock).await;
    record.heartbeat_seq += 1;
    update_heartbeat(&store, &record).await;

    let delete_during_read = async {
        store.paused.notified().await;
        store.delete(&path).await.unwrap();
        store.resume.notify_one();
    };
    let (batch, ()) = tokio::join!(
        biased;
        next_batch(&mut scan, &mut tracker, &clock),
        delete_during_read,
    );
    assert_eq!(candidate_ids(&batch.candidates), ["a-valid"]);
    assert_eq!(batch.issues.len(), 1);
    assert_eq!(batch.issues[0].partition_id, "b-invalid");
    assert!(matches!(batch.issues[0].error, CoordError::Codec(_)));
    assert!(tracker.peer(OWNER).is_none());
    assert_scan_finished(&mut scan, &mut tracker, &clock).await;
}
