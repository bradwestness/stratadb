use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use serde::Deserialize;
use strata_node::coord::{
    ArchiveFenceRef, CoordError, HeadCasOutcome, LivenessTracker, MAX_OWNER_HISTORY,
    OwnerHistoryEntry, PartitionHead, StormGuard, archive_fence_path, attempt_takeover,
    cas_update_head, create_head, head_path, load_head, load_owner_history_entry,
    reserve_boot_incarnation,
};
use strata_node::repl::{
    FailoverOutcome, PartitionOwner, ReplError, ReplicaState, takeover_and_activate,
};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    Env, Epoch, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken, WallTime,
};

#[path = "archive_history/boot.rs"]
mod boot;
#[path = "archive_history/integrity.rs"]
mod integrity;
#[path = "archive_history/restart.rs"]
mod restart;
#[path = "archive_history/support.rs"]
mod support;
#[path = "archive_history/takeover.rs"]
mod takeover;
use support::{CheckpointFaultStore, TestEnv};

const PARTITION: &str = "0000000000000001";
const GENERATION: u64 = 7;
const OWNER: &str = "node-a";
const NODE_EPOCH: u64 = 12;

async fn initial(store: &impl ObjectStore) -> (PartitionHead, VersionToken) {
    let mut head =
        PartitionHead::initial(PARTITION, OWNER, BTreeSet::from([OWNER.to_owned()]), 1).unwrap();
    head.generation = GENERATION;
    head.owner_node_epoch = NODE_EPOCH;
    head.owner_history.get_mut(&1).unwrap().node_epoch = NODE_EPOCH;
    head = head.next_activate_at(2, Some(LogPosition(10))).unwrap();
    let token = create_head(store, &head).await.unwrap();
    (head, token)
}

fn successor(head: &PartitionHead) -> PartitionHead {
    head.next_shrink_degraded(head.owner.clone(), head.write_nonce.wrapping_add(1))
        .unwrap()
}

async fn advance(
    store: &impl ObjectStore,
    head: PartitionHead,
    token: VersionToken,
    to_epoch: u64,
) -> (PartitionHead, VersionToken) {
    let (mut head, mut token) = (head, token);
    while head.epoch.0 < to_epoch {
        let next = successor(&head);
        let result = cas_update_head(store, &token, &next).await.unwrap();
        let HeadCasOutcome::Committed {
            head: current,
            token: next_token,
        } = result
        else {
            panic!("unexpected CAS result: {result:?}");
        };
        head = current;
        token = next_token;
    }
    (head, token)
}

fn checkpoint(epoch: u64) -> ObjectPath {
    ObjectPath::parse(format!(
        "gen-{GENERATION}/partitions/{PARTITION}/history/e-{epoch:012}.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn evicted_epochs_remain_queryable_through_the_head_checkpoint_chain() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 3).await;
    assert_eq!(head.owner_history.len(), MAX_OWNER_HISTORY);
    assert_eq!(
        head.owner_history
            .first_key_value()
            .map(|(&epoch, _)| epoch),
        Some(4)
    );
    assert_eq!(head.history_checkpoint.as_ref(), Some(&checkpoint(3)));
    assert_eq!(
        load_head(&store, PARTITION).await.unwrap(),
        (head.clone(), token)
    );

    let original = load_owner_history_entry(&store, &head, Epoch(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(original.first_position, Some(LogPosition(10)));
    assert!(original.authorizes_upload(OWNER, NODE_EPOCH));
    assert!(!original.authorizes_upload(OWNER, NODE_EPOCH + 1));
    assert!(!original.authorizes_upload("node-b", NODE_EPOCH));
    let staged = load_owner_history_entry(&store, &head, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert!(!staged.authorizes_upload(OWNER, NODE_EPOCH));
    let latest = load_owner_history_entry(&store, &head, head.epoch)
        .await
        .unwrap();
    assert_eq!(latest, head.owner_history.get(&head.epoch.0).cloned());
    assert!(
        load_owner_history_entry(&store, &head, Epoch(999))
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn matching_checkpoint_can_be_reused_after_a_crash_before_head_cas() {
    let store = CheckpointFaultStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    store.fail_next_head_update();
    assert!(matches!(
        cas_update_head(&store, &token, &successor(&head)).await,
        Err(CoordError::AmbiguousWrite(msg)) if msg.contains("injected head update timeout")
    ));
    assert_eq!(
        load_head(&store, PARTITION).await.unwrap(),
        (head.clone(), token.clone())
    );
    let stored = store.head(&checkpoint(1)).await.unwrap();

    let (head, _) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 1).await;
    assert_eq!(head.history_checkpoint.as_ref(), Some(&checkpoint(1)));
    assert_eq!(
        store.head(&checkpoint(1)).await.unwrap().token,
        stored.token
    );
    assert!(
        load_owner_history_entry(&store, &head, Epoch(1))
            .await
            .unwrap()
            .is_some()
    );
}

#[derive(Deserialize)]
struct LegacyHeadRevision {
    #[serde(alias = "head_version")]
    revision: u64,
}

#[tokio::test]
async fn first_spill_fences_legacy_rewrites_and_preserves_backward_read_compatibility() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    let path = head_path(PARTITION).unwrap();
    let legacy_bytes = store.get(&path, None).await.unwrap().bytes;
    let legacy = serde_json::from_slice::<LegacyHeadRevision>(&legacy_bytes).unwrap();
    assert_eq!(legacy.revision, head.revision);
    assert_eq!(PartitionHead::from_json_bytes(&legacy_bytes).unwrap(), head);
    let legacy_alias = std::str::from_utf8(&legacy_bytes)
        .unwrap()
        .replace("\"revision\":", "\"head_version\":");
    assert_eq!(
        PartitionHead::from_json_bytes(legacy_alias.as_bytes()).unwrap(),
        head
    );

    let stale_token = token.clone();
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 1).await;
    let checkpointed_bytes = store.get(&path, None).await.unwrap().bytes;
    assert!(serde_json::from_slice::<LegacyHeadRevision>(&checkpointed_bytes).is_err());
    assert!(matches!(
        store
            .put(&path, legacy_bytes, PutMode::Update(stale_token))
            .await,
        Err(StoreError::Precondition(_))
    ));

    let mut activation = head.next_activate(100).unwrap();
    activation.history_checkpoint = None;
    let HeadCasOutcome::Committed { head, .. } =
        cas_update_head(&store, &token, &activation).await.unwrap()
    else {
        panic!("activation must commit");
    };
    assert_eq!(head.history_checkpoint, Some(checkpoint(1)));
}

#[tokio::test]
async fn head_cas_rejects_rewrites_of_activated_history_with_or_without_spill() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (mut next, mut token) = advance(&store, head, token, 2).await;
    next = next.next_activate_at(30, Some(LogPosition(20))).unwrap();
    let HeadCasOutcome::Committed {
        head,
        token: updated,
    } = cas_update_head(&store, &token, &next).await.unwrap()
    else {
        panic!("activation must commit");
    };
    token = updated;

    let mut same_epoch = head.clone();
    same_epoch.revision += 1;
    same_epoch.owner_history.get_mut(&1).unwrap().node_epoch += 1;
    assert!(matches!(
        cas_update_head(&store, &token, &same_epoch).await,
        Err(CoordError::InvalidTransition(_))
    ));

    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    let mut next = successor(&head);
    next.owner_history.insert(
        2,
        OwnerHistoryEntry::with_node_epoch(Epoch(2), OWNER, NODE_EPOCH),
    );
    assert!(matches!(
        cas_update_head(&store, &token, &next).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), (head, token));
    assert!(matches!(
        store.head(&checkpoint(1)).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn competing_overtrim_cannot_reserve_the_next_checkpoint() {
    let store = MemoryObjectStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    let mut overtrimmed = successor(&head);
    overtrimmed.owner_history.remove(&2);
    assert!(matches!(
        cas_update_head(&store, &token, &overtrimmed).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert!(matches!(
        store.head(&checkpoint(2)).await,
        Err(StoreError::NotFound(_))
    ));

    let stale_token = token.clone();
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 1).await;
    assert!(matches!(
        cas_update_head(&store, &stale_token, &overtrimmed)
            .await
            .unwrap(),
        HeadCasOutcome::Conflict { .. }
    ));
    let (head, _) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 2).await;
    assert_eq!(head.history_checkpoint, Some(checkpoint(2)));
    assert!(
        load_owner_history_entry(&store, &head, Epoch(1))
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn unapplied_checkpoint_timeout_counts_as_takeover_outage() {
    let env = TestEnv::new(Arc::default(), "node-b", 13);
    let store = env.primary_store();
    let (head, token) = initial(store).await;
    let (head, token) = advance(store, head, token, MAX_OWNER_HISTORY as u64).await;
    store.lose_checkpoint_response(false);
    let mut guard = StormGuard::default();
    let result = attempt_takeover(
        &env,
        "node-b",
        PARTITION,
        &mut LivenessTracker::default(),
        &mut guard,
        Duration::ZERO,
        Some(ArchiveFenceRef {
            survivor_node: OWNER.into(),
            next_seq: 1,
        }),
    )
    .await;
    assert!(matches!(result, Err(CoordError::AmbiguousWrite(msg))
        if msg.contains("injected checkpoint timeout")));
    assert_eq!(guard.consecutive_failures(), 1);
    let fence_path = archive_fence_path(PARTITION, OWNER, Epoch(head.epoch.0 + 1), 1).unwrap();
    assert!(matches!(
        store.head(&fence_path).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(load_head(store, PARTITION).await.unwrap(), (head, token));
}

#[tokio::test]
async fn confirmed_indeterminate_checkpoint_create_allows_head_cas() {
    let store = CheckpointFaultStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    store.lose_checkpoint_response(true);
    let (head, _) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 1).await;
    assert_eq!(head.history_checkpoint, Some(checkpoint(1)));
}

#[tokio::test]
async fn malformed_checkpoint_read_back_remains_a_codec_error() {
    let store = CheckpointFaultStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    store
        .put(
            &checkpoint(1),
            Bytes::from_static(b"{broken"),
            PutMode::Create,
        )
        .await
        .unwrap();
    store.lose_checkpoint_response(false);
    assert!(matches!(
        cas_update_head(&store, &token, &successor(&head)).await,
        Err(CoordError::Codec(_))
    ));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), (head, token));
}

#[tokio::test]
async fn bootstrap_and_cross_owner_takeover_activate_with_local_incarnations() {
    let env = TestEnv::new(Arc::default(), OWNER, NODE_EPOCH);
    let store = env.primary_store();
    let head = PartitionHead::initial(PARTITION, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(store, &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    owner.recover_and_activate(&env).await.unwrap();
    assert_eq!(owner.head().owner_node_epoch, NODE_EPOCH);
    assert!(owner.head().owner_history[&1].authorizes_upload(OWNER, NODE_EPOCH));

    let winner = TestEnv::new(Arc::clone(&env.store), "node-b", 13);
    let replica = Arc::new(ReplicaState::open(PARTITION, &winner.log).await.unwrap());
    let FailoverOutcome::BecameOwner { owner, .. } = takeover_and_activate(
        &winner,
        "node-b",
        PARTITION,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        Duration::ZERO,
        replica,
    )
    .await
    .unwrap() else {
        panic!("takeover must win");
    };
    assert!(owner.head().owner_history[&2].authorizes_upload("node-b", 13));

    let (head, _) = advance(
        store,
        owner.head().clone(),
        owner.head_token().clone(),
        MAX_OWNER_HISTORY as u64 + 2,
    )
    .await;
    for (epoch, id, node_epoch) in [(1, OWNER, NODE_EPOCH), (2, "node-b", 13)] {
        let entry = load_owner_history_entry(store, &head, Epoch(epoch))
            .await
            .unwrap()
            .unwrap();
        assert!(entry.authorizes_upload(id, node_epoch));
        assert!(!entry.authorizes_upload(id, node_epoch + 1));
    }
}

#[tokio::test]
async fn intact_restart_activates_a_new_upload_epoch_and_keeps_prior_authorization() {
    let env = TestEnv::new(Arc::default(), OWNER, NODE_EPOCH);
    let head = PartitionHead::initial(PARTITION, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    owner.recover_and_activate(&env).await.unwrap();
    let committed = owner
        .commit_batch(&env, vec![Bytes::from_static(b"before restart")])
        .await
        .unwrap()[0];
    drop(owner);

    let incarnation = reserve_boot_incarnation(&*env.store, OWNER, WallTime(NODE_EPOCH))
        .await
        .unwrap();
    let mut restarted_env = TestEnv::new(Arc::clone(&env.store), OWNER, incarnation.get());
    restarted_env.log = env.log;
    let (head, token) = load_head(restarted_env.primary_store(), PARTITION)
        .await
        .unwrap();
    let replica = Arc::new(
        ReplicaState::open(PARTITION, &restarted_env.log)
            .await
            .unwrap(),
    );
    let mut restarted = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    restarted_env.store.fail_next_head_update();
    assert!(matches!(
        restarted.recover_and_activate(&restarted_env).await,
        Err(ReplError::Coord(CoordError::AmbiguousWrite(_)))
    ));
    assert!(matches!(
        restarted
            .commit_batch(&restarted_env, vec![Bytes::from_static(b"blocked")])
            .await,
        Err(ReplError::EpochNotActivated { epoch: Epoch(1) })
    ));
    let barrier = restarted
        .recover_and_activate(&restarted_env)
        .await
        .unwrap();
    assert!(barrier > committed);
    assert_eq!(restarted.head().epoch, Epoch(2));
    let committed_after = restarted
        .commit_batch(&restarted_env, vec![Bytes::from_static(b"after restart")])
        .await
        .unwrap()[0];
    assert!(committed_after > barrier);

    let (head, _) = load_head(restarted_env.primary_store(), PARTITION)
        .await
        .unwrap();
    let prior = &head.owner_history[&1];
    let current = &head.owner_history[&2];
    assert!(prior.authorizes_upload(OWNER, NODE_EPOCH));
    assert!(!prior.authorizes_upload(OWNER, NODE_EPOCH + 1));
    assert!(current.authorizes_upload(OWNER, NODE_EPOCH + 1));
    assert!(!current.authorizes_upload(OWNER, NODE_EPOCH));
}

#[tokio::test]
async fn simultaneous_spills_share_checkpoint_and_return_the_winning_head() {
    let store = CheckpointFaultStore::default();
    let (head, token) = initial(&store).await;
    let (head, token) = advance(&store, head, token, MAX_OWNER_HISTORY as u64).await;
    let left = successor(&head);
    let mut right = left.clone();
    right.write_nonce += 10;
    store.synchronize_next_checkpoint_creates();
    let (left, right) = tokio::join!(
        cas_update_head(&store, &token, &left),
        cas_update_head(&store, &token, &right),
    );
    let (head, token, current, conflict_token) = match (left.unwrap(), right.unwrap()) {
        (
            HeadCasOutcome::Committed { head, token },
            HeadCasOutcome::Conflict {
                current,
                token: conflict_token,
            },
        )
        | (
            HeadCasOutcome::Conflict {
                current,
                token: conflict_token,
            },
            HeadCasOutcome::Committed { head, token },
        ) => (head, token, current, conflict_token),
        pair => panic!("expected one committed writer and one conflict, got {pair:?}"),
    };
    assert_eq!(head.history_checkpoint, Some(checkpoint(1)));
    assert_eq!((head, token), (current, conflict_token));
}
