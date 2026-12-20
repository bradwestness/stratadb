use strata_substrate::memory::ManualClock;

use crate::coord::{
    ArchiveFenceRef, BootRetirement, HeadCasOutcome, LivenessTracker, MAX_OWNER_HISTORY,
    cas_update_head, create_head, head_path, liveness_path, load_head, load_owner_history_entry,
    pin_archived_journal_cut,
};

use super::*;

mod quorum;
mod races;
mod staged;

#[derive(Deserialize)]
struct PreCutRevision {
    #[serde(
        rename = "revision",
        alias = "checkpoint_revision",
        alias = "staged_a5_revision",
        alias = "shared_a5_revision",
        alias = "retirement_revision",
        alias = "retirement_checkpoint_revision",
        alias = "retirement_staged_a5_revision",
        alias = "retirement_shared_a5_revision"
    )]
    _revision: u64,
}

#[tokio::test]
async fn cut_pin_survives_takeover_and_cannot_be_replaced_by_an_ordinary_cas() {
    let store = MemoryObjectStore::default();
    let head = head().next_acknowledge_a5(3, LogPosition(8)).unwrap();
    let token = create_head(&store, &head).await.unwrap();
    let first_replay = replay(3);
    let first_cut = ArchivedJournalCut::new(&head, &first_replay, None).unwrap();
    let first = first_cut
        .publish(&store, &first_replay.scope)
        .await
        .unwrap();
    let HeadCasOutcome::Committed {
        head: pinned,
        token: pinned_token,
    } = pin_archived_journal_cut(&store, "p0", &token, first)
        .await
        .unwrap()
    else {
        panic!("expected the first cut pin to commit");
    };
    assert_eq!(pinned.archived_journal_cut(), Some(first));
    assert_eq!(pinned.revision, head.revision);
    assert_ne!(pinned_token, token);
    assert_eq!(pinned.epoch, head.epoch);
    assert!(matches!(
        pin_archived_journal_cut(&store, "p0", &token, first).await.unwrap(),
        HeadCasOutcome::Conflict { current, .. } if current == pinned
    ));

    let later_replay = replay(5);
    let same = ArchivedJournalCut::new(&pinned, &first_replay, Some(first)).unwrap();
    assert!(matches!(
        same.publish(&store, &first_replay.scope).await,
        Err(ArchivedJournalCutError::Invalid(_))
    ));
    let bypass = ArchivedJournalCut::new(&pinned, &later_replay, None).unwrap();
    let bypass = bypass.publish(&store, &later_replay.scope).await.unwrap();
    assert!(matches!(
        pin_archived_journal_cut(&store, "p0", &pinned_token, bypass).await,
        Err(CoordError::InvalidTransition(_))
    ));
    let later_cut = ArchivedJournalCut::new(&pinned, &later_replay, Some(first)).unwrap();
    let later = later_cut
        .publish(&store, &later_replay.scope)
        .await
        .unwrap();
    let mut ordinary = pinned.next_acknowledge_a5(5, LogPosition(9)).unwrap();
    ordinary.archived_journal_cut = Some(Box::new(later));
    assert!(matches!(
        cas_update_head(&store, &pinned_token, &ordinary).await,
        Err(CoordError::InvalidTransition(_))
    ));
    let HeadCasOutcome::Committed {
        head: pinned,
        token,
    } = pin_archived_journal_cut(&store, "p0", &pinned_token, later)
        .await
        .unwrap()
    else {
        panic!("expected the later cut pin to commit");
    };
    assert_eq!(pinned.revision, head.revision);
    assert_ne!(token, pinned_token);
    let next = pinned
        .next_takeover_with_node_epoch(
            "node-b",
            8,
            6,
            Some(ArchiveFenceRef {
                survivor_node: "node-a".into(),
                next_seq: 9,
            }),
        )
        .unwrap();
    let mut dropping = next.clone();
    dropping.archived_journal_cut = None;
    assert!(matches!(
        cas_update_head(&store, &token, &dropping).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert!(matches!(
        cas_update_head(&store, &token, &next).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let (successor, _) = load_head(&store, "p0").await.unwrap();
    assert_eq!(successor.archived_journal_cut(), Some(later));
    assert_eq!(successor.owner, "node-b");
    let latest = ArchivedJournalCut::load(&store, &later_replay.scope, later)
        .await
        .unwrap();
    assert_eq!(latest.previous(), Some(first));
}

#[tokio::test]
async fn cut_pin_and_fence_leave_the_head_revisions_available_for_recovery() {
    let store = MemoryObjectStore::default();
    let mut head = head().next_acknowledge_a5(3, LogPosition(8)).unwrap();
    head.revision = u64::MAX - 3;
    let token = create_head(&store, &head).await.unwrap();
    let replay = replay(3);
    let reference = ArchivedJournalCut::new(&head, &replay, None)
        .unwrap()
        .publish(&store, &replay.scope)
        .await
        .unwrap();
    let HeadCasOutcome::Committed {
        head: pinned,
        token: pinned_token,
    } = pin_archived_journal_cut(&store, "p0", &token, reference)
        .await
        .unwrap()
    else {
        panic!("expected the cut pin to commit");
    };
    assert_eq!(pinned.revision, head.revision);
    crate::sst::manifest::boot_fence::fence_older_boots(&store, "node-a", 8)
        .await
        .unwrap();
    let (fenced, token) = load_head(&store, "p0").await.unwrap();
    assert_eq!(fenced, pinned);
    assert_ne!(token, pinned_token);

    let proposal = fenced
        .next_takeover_with_node_epoch(
            "node-b",
            9,
            4,
            Some(ArchiveFenceRef {
                survivor_node: "node-a".into(),
                next_seq: 9,
            }),
        )
        .unwrap();
    let (claim, token) = commit_head(&store, &token, &proposal).await;
    let proposal = claim
        .next_activate_with_node_epoch(
            5,
            Some(LogPosition(9)),
            NonZeroU64::new(9),
            A5ArchiveMode::Legacy,
        )
        .unwrap();
    let (active, token) = commit_head(&store, &token, &proposal).await;
    let proposal = active.next_acknowledge_a5(6, LogPosition(10)).unwrap();
    let (acknowledged, _) = commit_head(&store, &token, &proposal).await;
    assert_eq!(acknowledged.revision, u64::MAX);
    assert_eq!(acknowledged.archived_journal_cut(), Some(reference));
}

#[tokio::test]
async fn cut_pin_requires_the_exact_owner_watermark_and_no_retirement_reservation() {
    let store = MemoryObjectStore::default();
    let head = head();
    let token = create_head(&store, &head).await.unwrap();
    let replay = replay(3);
    let cut = ArchivedJournalCut::new(&head, &replay, None).unwrap();
    let reference = cut.publish(&store, &replay.scope).await.unwrap();
    assert!(matches!(
        pin_archived_journal_cut(&store, "p0", &token, reference).await,
        Err(CoordError::InvalidTransition(_))
    ));

    let next = head.next_acknowledge_a5(3, LogPosition(8)).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &next).await.unwrap()
    else {
        panic!("expected the watermark to commit");
    };
    let mut different_boot = head.clone();
    different_boot.owner_node_epoch += 1;
    let wrong_boot = ArchivedJournalCut::new(&different_boot, &replay, None).unwrap();
    let wrong_boot = wrong_boot.publish(&store, &replay.scope).await.unwrap();
    assert!(matches!(
        pin_archived_journal_cut(&store, "p0", &token, wrong_boot).await,
        Err(CoordError::InvalidTransition(_))
    ));
    let exact = ArchivedJournalCut::new(&head, &replay, None).unwrap();
    let exact = exact.publish(&store, &replay.scope).await.unwrap();
    let heartbeat = liveness_path("node-a").unwrap();
    store
        .put(
            &heartbeat,
            Bytes::from_static(br#"{"node_id":"node-a","retired_through":7}"#),
            PutMode::Create,
        )
        .await
        .unwrap();
    assert!(matches!(
        pin_archived_journal_cut(&store, "p0", &token, exact).await,
        Err(CoordError::SupersededBoot { boot: 7, .. })
    ));
    store.delete(&heartbeat).await.unwrap();
    let BootRetirement::Pending(retirement) = LivenessTracker::default()
        .prepare_retirement(&store, "node-a", 7, &ManualClock::default())
        .await
        .unwrap()
    else {
        panic!("expected a boot retirement intent");
    };
    assert!(
        retirement
            .reserve(
                &store,
                "p0",
                &token,
                || Ok(()),
                async || Ok::<_, CoordError>(())
            )
            .await
            .unwrap()
    );
    assert!(matches!(
        pin_archived_journal_cut(&store, "p0", &token, exact).await,
        Err(CoordError::Store(StoreError::Unavailable(_)))
    ));
    assert_eq!(load_head(&store, "p0").await.unwrap(), (head, token));
}

#[tokio::test]
async fn cut_pin_head_revision_marker_and_checksum_are_mandatory() {
    let store = MemoryObjectStore::default();
    let head = head().next_acknowledge_a5(3, LogPosition(8)).unwrap();
    let token = create_head(&store, &head).await.unwrap();
    let replay = replay(3);
    let reference = ArchivedJournalCut::new(&head, &replay, None)
        .unwrap()
        .publish(&store, &replay.scope)
        .await
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        pin_archived_journal_cut(&store, "p0", &token, reference)
            .await
            .unwrap()
    else {
        panic!("expected the cut pin to commit");
    };
    let path = head_path("p0").unwrap();
    let bytes = store.get(&path, None).await.unwrap().bytes;
    let encoded: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(serde_json::from_slice::<PreCutRevision>(&bytes).is_err());
    assert!(encoded.get("revision").is_none());
    assert_eq!(encoded["journal_cut_revision"], head.revision);
    let mut missing = encoded.clone();
    missing
        .as_object_mut()
        .unwrap()
        .remove("archived_journal_cut");
    assert!(PartitionHead::from_json_bytes(&serde_json::to_vec(&missing).unwrap()).is_err());
    let mut corrupt = encoded;
    corrupt["archived_journal_cut"]["digest"][0] = (u64::from(reference.digest[0]) ^ 1).into();
    assert!(PartitionHead::from_json_bytes(&serde_json::to_vec(&corrupt).unwrap()).is_err());

    let BootRetirement::Pending(retirement) = LivenessTracker::default()
        .prepare_retirement(&store, "node-a", 7, &ManualClock::default())
        .await
        .unwrap()
    else {
        panic!("expected a boot retirement intent");
    };
    assert!(
        retirement
            .reserve(
                &store,
                "p0",
                &token,
                || Ok(()),
                async || Ok::<_, CoordError>(())
            )
            .await
            .unwrap()
    );
    let object = store.get(&path, None).await.unwrap();
    assert!(serde_json::from_slice::<PreCutRevision>(&object.bytes).is_err());
    let envelope: serde_json::Value = serde_json::from_slice(&object.bytes).unwrap();
    assert_eq!(envelope["retirement_journal_cut_revision"], head.revision);
    assert_eq!(load_head(&store, "p0").await.unwrap(), (head, token));
}

#[tokio::test]
async fn pinned_legacy_head_rejects_loss_of_both_checkpoint_fields() {
    let store = MemoryObjectStore::default();
    let original = head();
    let mut token = create_head(&store, &original).await.unwrap();
    let mut head = original.clone();
    for _ in 0..MAX_OWNER_HISTORY {
        let next = head
            .next_shrink_degraded("node-a", head.write_nonce + 1)
            .unwrap();
        (head, token) = commit_head(&store, &token, &next).await;
    }
    let next = head
        .next_activate_with_node_epoch(
            head.write_nonce + 1,
            Some(LogPosition(2)),
            NonZeroU64::new(7),
            A5ArchiveMode::Legacy,
        )
        .unwrap();
    (head, token) = commit_head(&store, &token, &next).await;
    let next = head
        .next_acknowledge_a5(head.write_nonce + 1, LogPosition(8))
        .unwrap();
    (head, token) = commit_head(&store, &token, &next).await;

    let reference = publish_cut(&store, &head, &replay(3)).await;
    let HeadCasOutcome::Committed {
        head: pinned,
        token,
    } = pin_archived_journal_cut(&store, "p0", &token, reference)
        .await
        .unwrap()
    else {
        panic!("expected the cut pin to commit");
    };
    assert!(!pinned.owner_history.contains_key(&1));
    assert_eq!(
        load_owner_history_entry(&store, &pinned, Epoch(1))
            .await
            .unwrap()
            .as_ref(),
        original.owner_history.get(&1)
    );

    let path = head_path("p0").unwrap();
    let bytes = store.get(&path, None).await.unwrap().bytes;
    let mut fields: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&bytes).unwrap();
    assert!(fields.remove("history_checkpoint").is_some());
    assert!(fields.remove("history_checkpoint_crc32c").is_some());
    store
        .put(
            &path,
            Bytes::from(serde_json::to_vec(&fields).unwrap()),
            PutMode::Update(token),
        )
        .await
        .unwrap();
    assert!(matches!(
        load_head(&store, "p0").await,
        Err(CoordError::Codec(_))
    ));
}

async fn commit_head(
    store: &MemoryObjectStore,
    token: &strata_substrate::VersionToken,
    next: &PartitionHead,
) -> (PartitionHead, strata_substrate::VersionToken) {
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, token, next).await.unwrap()
    else {
        panic!("expected the head update to commit");
    };
    (head, token)
}

async fn publish_cut(
    store: &MemoryObjectStore,
    head: &PartitionHead,
    replay: &DocumentReplayContext,
) -> ArchivedJournalCutRef {
    ArchivedJournalCut::new(head, replay, head.archived_journal_cut())
        .unwrap()
        .publish(store, &replay.scope)
        .await
        .unwrap()
}

#[test]
fn journal_cut_checksum_matches_the_documented_wire_order() {
    let mut head = head().next_acknowledge_a5(3, LogPosition(8)).unwrap();
    head.archived_journal_cut = Some(Box::new(ArchivedJournalCutRef {
        head_revision: NonZeroU64::new(2).unwrap(),
        digest: [0; 32],
    }));
    let value: serde_json::Value = serde_json::from_slice(&head.to_json_bytes().unwrap()).unwrap();
    assert_eq!(value["journal_cut_crc32c"], 0xbbff_1688_u32);
}

#[test]
fn cut_reference_survives_shared_a5_cutover_and_preserves_history_checksums() {
    let original = head();
    let cut = ArchivedJournalCut::new(&original, &replay(3), None).unwrap();
    let reference =
        ArchivedJournalCutRef::for_bytes(cut.head_revision, &serde_json::to_vec(&cut).unwrap());
    let next = original
        .next_takeover_with_node_epoch(
            "node-b",
            8,
            3,
            Some(ArchiveFenceRef {
                survivor_node: "node-a".into(),
                next_seq: 2,
            }),
        )
        .unwrap();
    let mut staged = next
        .next_activate_with_node_epoch(
            4,
            Some(LogPosition(2)),
            NonZeroU64::new(8),
            A5ArchiveMode::Staged,
        )
        .unwrap();
    staged.archived_journal_cut = Some(Box::new(reference));
    staged.history_checkpoint =
        Some(ObjectPath::parse("gen-1/partitions/p0/history/e-000000000001.json").unwrap());
    staged.owner_history.remove(&1);
    let shared = staged.next_enable_shared_a5(5).unwrap();
    let bytes = shared.to_json_bytes().unwrap();
    assert_eq!(PartitionHead::from_json_bytes(&bytes).unwrap(), shared);
    let shared_wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let mut no_shared = shared_wire.clone();
    no_shared
        .as_object_mut()
        .unwrap()
        .remove("shared_a5_since_epoch");
    assert!(PartitionHead::from_json_bytes(&serde_json::to_vec(&no_shared).unwrap()).is_err());
    let mut no_checksum = shared_wire;
    no_checksum
        .as_object_mut()
        .unwrap()
        .remove("history_checkpoint_crc32c");
    assert!(PartitionHead::from_json_bytes(&serde_json::to_vec(&no_checksum).unwrap()).is_err());
}
