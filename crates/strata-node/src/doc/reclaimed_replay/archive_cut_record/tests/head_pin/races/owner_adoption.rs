use std::sync::Arc;

use crate::coord::pin_verified_quorum_journal_cut;
use crate::repl::{PartitionOwner, ReplError, ReplicaState};
use crate::sst::manifest::boot_fence::fence_older_boots;

use super::*;

#[tokio::test]
async fn adopted_cut_token_survives_later_legacy_watermark_advances() {
    let env = PinRaceEnv::default();
    let mut owner = ready_owner(&env).await;
    let captured = owner.capture_live_journal_cut_owner();
    owner.commit_batch(&env, payloads(1)).await.unwrap();
    let prior_revision = owner.head().revision;
    assert!(
        owner
            .pin_live_journal_cut(&env, &captured, &replay(3))
            .await
            .unwrap()
    );
    let reference = owner.head().archived_journal_cut().unwrap();
    assert_eq!(reference.head_revision().get(), prior_revision);
    assert_eq!(
        load_head(&env.store, "p0").await.unwrap(),
        (owner.head().clone(), owner.head_token().clone())
    );

    owner.commit_batch(&env, payloads(1)).await.unwrap();
    assert_eq!(owner.head().archived_journal_cut(), Some(reference));
    assert_eq!(owner.commit_index(), LogPosition(10));
    assert_eq!(
        load_head(&env.store, "p0").await.unwrap(),
        (owner.head().clone(), owner.head_token().clone())
    );
}

#[tokio::test]
async fn retry_adopts_an_identical_cut_committed_before_local_adoption() {
    let env = PinRaceEnv::default();
    let mut owner = ready_owner(&env).await;
    let captured = owner.capture_live_journal_cut_owner();
    let replay = replay(3);
    let (pinned, token) = pin_without_adoption(&env, &owner, &replay).await;
    assert_ne!(owner.head_token(), &token);

    assert!(
        owner
            .pin_live_journal_cut(&env, &captured, &replay)
            .await
            .unwrap()
    );
    assert_eq!(owner.head(), &pinned);
    assert_eq!(owner.head_token(), &token);
    assert_eq!(load_head(&env.store, "p0").await.unwrap(), (pinned, token));
}

#[tokio::test]
async fn reused_quorum_pin_loses_trim_authority_before_successor_heartbeat() {
    let env = PinRaceEnv::default();
    let store = &env.store.inner;
    let heartbeat = renewer(7).renew(&env).await.unwrap();
    let active = quorum::quorum_head();
    let token = create_head(store, &active).await.unwrap();
    let mut replay = replay(3);
    replay.expiration_entry = LogPoint {
        position: LogPosition(6),
        epoch: active.epoch,
    };
    let reference = publish_cut(store, &active, &replay).await;
    let HeadCasOutcome::Committed { head, token } =
        pin_verified_quorum_journal_cut(store, "p0", &token, reference, &replay)
            .await
            .unwrap()
    else {
        panic!("expected the verified quorum cut to commit");
    };
    let replica = Arc::new(ReplicaState::open("p0", &env.log).await.unwrap());
    let owner =
        PartitionOwner::new("node-a", head.clone(), token.clone(), Arc::clone(&replica)).unwrap();
    let installed = owner.capture_live_journal_cut_owner();
    installed.verify_installed_pin(&env, store).await.unwrap();

    // Finish the successor's fencing phase and leave its heartbeat unpublished.
    fence_older_boots(store, "node-a", 8).await.unwrap();
    assert_eq!(
        store
            .head(&liveness_path("node-a").unwrap())
            .await
            .unwrap()
            .token,
        heartbeat
    );
    let (fenced, rewritten) = load_head(store, "p0").await.unwrap();
    assert_eq!(fenced, head);
    assert_ne!(rewritten, token);
    // Model the retry's capture after it refreshes to this same logical head and pin.
    let retry = PartitionOwner::new("node-a", fenced, rewritten, replica).unwrap();
    assert!(matches!(
        retry
            .capture_live_journal_cut_owner()
            .verify_installed_pin(&env, store)
            .await,
        Err(ReplError::Coord(CoordError::SupersededBoot { boot: 7, .. }))
    ));
}

#[tokio::test]
async fn retry_reuses_the_cut_adopted_by_an_intervening_legacy_acknowledgement() {
    let env = PinRaceEnv::default();
    let mut owner = ready_owner(&env).await;
    let first = owner.capture_live_journal_cut_owner();
    assert!(
        owner
            .pin_live_journal_cut(&env, &first, &replay(3))
            .await
            .unwrap()
    );
    let captured = owner.capture_live_journal_cut_owner();
    owner.commit_batch(&env, payloads(1)).await.unwrap();
    let replay = replay(5);
    let (pinned, pin_token) = pin_without_adoption(&env, &owner, &replay).await;
    assert_ne!(owner.head_token(), &pin_token);

    owner.commit_batch(&env, payloads(1)).await.unwrap();
    assert_eq!(owner.commit_index(), LogPosition(10));
    assert_eq!(
        owner.head().archived_journal_cut(),
        pinned.archived_journal_cut()
    );
    let acknowledged = (owner.head().clone(), owner.head_token().clone());
    assert_ne!(acknowledged.1, pin_token);

    assert!(
        owner
            .pin_live_journal_cut(&env, &captured, &replay)
            .await
            .unwrap()
    );
    assert_eq!(
        (owner.head(), owner.head_token()),
        (&acknowledged.0, &acknowledged.1)
    );
    assert_eq!(load_head(&env.store, "p0").await.unwrap(), acknowledged);
}

#[tokio::test]
async fn different_replay_evidence_leaves_the_durable_cut_unadopted() {
    let env = PinRaceEnv::default();
    let mut owner = ready_owner(&env).await;
    let captured = owner.capture_live_journal_cut_owner();
    let original = (owner.head().clone(), owner.head_token().clone());
    let replay = replay(3);
    let pinned = pin_without_adoption(&env, &owner, &replay).await;
    let mut different = replay.clone();
    different.sealed_prefix_digest = Some([0xb6; 32]);

    assert!(
        !owner
            .pin_live_journal_cut(&env, &captured, &different)
            .await
            .unwrap()
    );
    assert_eq!(
        (owner.head(), owner.head_token()),
        (&original.0, &original.1)
    );
    assert_eq!(load_head(&env.store, "p0").await.unwrap(), pinned);
    assert!(
        owner
            .pin_live_journal_cut(&env, &captured, &replay)
            .await
            .unwrap()
    );
    assert_eq!((owner.head(), owner.head_token()), (&pinned.0, &pinned.1));
}

#[tokio::test]
async fn retry_requires_the_pinned_cut_to_name_the_captured_predecessor() {
    let env = PinRaceEnv::default();
    let mut owner = ready_owner(&env).await;
    let captured = owner.capture_live_journal_cut_owner();
    pin_without_adoption(&env, &owner, &replay(3)).await;
    owner.commit_batch(&env, payloads(1)).await.unwrap();
    let replay = replay(5);
    let (pinned, _) = pin_without_adoption(&env, &owner, &replay).await;
    owner.commit_batch(&env, payloads(1)).await.unwrap();
    assert_eq!(
        owner.head().archived_journal_cut(),
        pinned.archived_journal_cut()
    );
    let acknowledged = (owner.head().clone(), owner.head_token().clone());

    assert!(
        !owner
            .pin_live_journal_cut(&env, &captured, &replay)
            .await
            .unwrap()
    );
    assert_eq!(
        (owner.head(), owner.head_token()),
        (&acknowledged.0, &acknowledged.1)
    );
    assert_eq!(load_head(&env.store, "p0").await.unwrap(), acknowledged);
}

async fn pin_without_adoption(
    env: &PinRaceEnv,
    owner: &PartitionOwner,
    replay: &DocumentReplayContext,
) -> (PartitionHead, VersionToken) {
    let prepared =
        ArchivedJournalCut::new(owner.head(), replay, owner.head().archived_journal_cut()).unwrap();
    let reference = prepared.publish(&env.store, &replay.scope).await.unwrap();
    let HeadCasOutcome::Committed { head, token } =
        pin_archived_journal_cut(&env.store, "p0", owner.head_token(), reference)
            .await
            .unwrap()
    else {
        panic!("expected the cut pin to commit before owner adoption");
    };
    (head, token)
}

#[tokio::test]
async fn successor_head_cannot_be_adopted_to_pin_the_outgoing_owners_cut() {
    let env = PinRaceEnv::default();
    let mut owner = ready_owner(&env).await;
    let captured = owner.capture_live_journal_cut_owner();
    let next = owner
        .head()
        .next_takeover_with_node_epoch(
            "node-b",
            8,
            900,
            Some(ArchiveFenceRef {
                survivor_node: "node-a".into(),
                next_seq: 9,
            }),
        )
        .unwrap();
    let (persisted, token) = commit_head(&env.store.inner, owner.head_token(), &next).await;
    assert!(matches!(
        owner
            .pin_live_journal_cut(&env, &captured, &replay(3))
            .await,
        Err(ReplError::Fenced { .. })
    ));
    assert!(owner.is_stepped_down());
    assert!(owner.watch_progress().borrow().serving_epoch().is_none());
    assert!(owner.head().archived_journal_cut().is_none());
    assert_eq!(
        load_head(&env.store, "p0").await.unwrap(),
        (persisted, token)
    );
}

async fn ready_owner(env: &PinRaceEnv) -> PartitionOwner {
    env.store.intercepted.store(true, Ordering::Relaxed);
    let head =
        PartitionHead::initial("p0", "node-a", BTreeSet::from(["node-a".into()]), 1).unwrap();
    let token = create_head(&env.store, &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open("p0", &env.log).await.unwrap());
    let mut owner = PartitionOwner::new("node-a", head, token, replica).unwrap();
    owner.recover_and_activate(env).await.unwrap();
    owner.commit_batch(env, payloads(7)).await.unwrap();
    assert_eq!(owner.commit_index(), LogPosition(8));
    owner
}

fn payloads(count: usize) -> Vec<Bytes> {
    vec![Bytes::from_static(b"{}"); count]
}
