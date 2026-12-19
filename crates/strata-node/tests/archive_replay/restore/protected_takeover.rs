use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use strata_node::coord::{CoordError, LivenessRenewer, LivenessTracker, StormGuard, load_head};
use strata_node::repl::{
    FailoverOutcome, ProtectedArchiveTakeover, ProtectedTakeoverError,
    takeover_and_activate_protected,
};
use strata_substrate::{Env, ObjectPath, StoreError};

use super::activation::{log_entries, put_upload};
use super::preflight::RecoveryEnv;
use super::*;

#[tokio::test]
async fn protected_takeover_prepares_seals_and_activates_from_the_committed_prefix() {
    let env = booted_env();
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    write_initial_archive_slot(&env.store, &head, &frames).await;

    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let request = request(&env, &snapshot, Duration::ZERO).await;
    let mut tracker = LivenessTracker::default();
    let mut guard = StormGuard::default();
    let outcome =
        takeover_and_activate_protected(&env, SECOND, &mut tracker, &mut guard, request, |_, _| {
            FenceRetention::Protected(&env.store)
        })
        .await
        .unwrap();
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = outcome
    else {
        panic!("expected a protected takeover");
    };
    assert!(owner.head().activated);
    assert_eq!(barrier_pos, LogPosition(3));
    let expected: Vec<_> = frames
        .iter()
        .map(|entry| stle_to_log_entry(entry).unwrap().1)
        .collect();
    assert_eq!(env.log.read(LogPosition(1), 2).await.unwrap(), expected);
    let sealed = env.store.get(&gap(), None).await.unwrap();
    assert_eq!(SegmentFence::decode(&sealed.bytes).unwrap().sequence, 2);
}

#[tokio::test]
async fn owner_renewal_during_preference_delay_prevents_protected_preparation() {
    let env = booted_env();
    let head = initial_head();
    let token = create_head(&env.store, &head).await.unwrap();
    write_initial_archive_slot(&env.store, &head, &[barrier_frame(1, 1, 0)]).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let request = request(&env, &snapshot, Duration::from_millis(500)).await;
    let mut tracker = LivenessTracker::default();
    let mut guard = StormGuard::default();
    let mut attempt = Box::pin(takeover_and_activate_protected(
        &env,
        SECOND,
        &mut tracker,
        &mut guard,
        request,
        |_, _| panic!("a live owner prevents retention verification"),
    ));

    poll_fn(|cx| {
        assert!(matches!(attempt.as_mut().poll(cx), Poll::Pending));
        Poll::Ready(())
    })
    .await;
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head.clone(), token.clone())
    );
    assert!(matches!(
        env.store.head(&gap()).await,
        Err(StoreError::NotFound(_))
    ));

    let mut renewer = LivenessRenewer::new(NODE, "zone-a", "127.0.0.1:1234", NODE_EPOCH).unwrap();
    renewer.renew(&env).await.unwrap();
    env.clock().advance(Duration::from_secs(2));
    assert!(matches!(
        attempt.await,
        Err(ProtectedTakeoverError::Restore(
            FencedRestoreError::Replica(ReplError::Coord(CoordError::OwnerStillLive { .. }),)
        ))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert!(matches!(
        env.store.head(&gap()).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn protected_takeover_resumes_an_unactivated_sealed_claim() {
    let env = booted_env();
    let first = initial_head();
    let token = create_head(&env.store, &first).await.unwrap();
    write_initial_archive_slot(&env.store, &first, &[barrier_frame(1, 1, 0)]).await;
    let mut next = next_claim(&first, SECOND, SECOND_STAMP);
    next.sealed_recovery_required = true;
    assert!(matches!(
        cas_update_head(&env.store, &token, &next).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let outcome = takeover_and_activate_protected(
        &env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        request(&env, &snapshot, Duration::ZERO).await,
        |_, _| FenceRetention::Protected(&env.store),
    )
    .await
    .unwrap();
    let FailoverOutcome::AlreadyOwner {
        owner,
        commit_index,
    } = outcome
    else {
        panic!("expected recovery of the existing sealed claim");
    };
    assert_eq!(owner.head().epoch, Epoch(2));
    assert!(owner.head().activated);
    assert_eq!(commit_index, LogPosition(2));
}

#[tokio::test]
async fn protected_takeover_converts_ordinary_claim_after_legacy_upload_disappears() {
    let env = booted_env();
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let token = create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    write_initial_archive_slot(&env.store, &head, &frames).await;
    put_upload(&env.store, Epoch(1), log_entries(&frames[..1])).await;
    put_upload(&env.store, Epoch(1), log_entries(&frames[1..])).await;

    let fence = strata_node::repl::compute_archive_fence(&env.store, &head)
        .await
        .unwrap();
    let claim = head
        .next_takeover_with_node_epoch(SECOND, SECOND_STAMP, 3, fence)
        .unwrap();
    assert!(matches!(
        cas_update_head(&env.store, &token, &claim).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let lost_upload =
        degraded_segment_path(PARTITION, Epoch(1), LogPosition(2), LogPosition(2)).unwrap();
    env.store.delete(&lost_upload).await.unwrap();

    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let outcome = takeover_and_activate_protected(
        &env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        request(&env, &snapshot, Duration::ZERO).await,
        |_, _| FenceRetention::Protected(&env.store),
    )
    .await
    .unwrap();
    let FailoverOutcome::AlreadyOwner {
        owner,
        commit_index,
    } = outcome
    else {
        panic!("expected to activate the existing ordinary claim");
    };
    assert_eq!(owner.head().epoch, claim.epoch);
    assert_eq!(owner.head().revision, claim.revision + 2);
    assert_eq!(commit_index, LogPosition(3));
    assert_eq!(
        env.log.read(LogPosition(1), 2).await.unwrap(),
        log_entries(&frames)
    );
}

#[tokio::test]
async fn higher_local_promise_prevents_protected_preparation() {
    let env = booted_env();
    let head = initial_head();
    let token = create_head(&env.store, &head).await.unwrap();
    env.log
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(3),
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let result = takeover_and_activate_protected(
        &env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        request(&env, &snapshot, Duration::ZERO).await,
        |_, _| panic!("a higher local promise prevents retention verification"),
    )
    .await;
    assert!(matches!(
        result,
        Err(ProtectedTakeoverError::Restore(
            FencedRestoreError::Replica(ReplError::Fenced {
                promised_epoch: Epoch(3)
            })
        ))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    let first_slot = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, 1).unwrap();
    assert!(matches!(
        env.store.head(&first_slot).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn sealed_prefix_below_the_local_witness_leaves_the_original_claim_intact() {
    let env = booted_env();
    let head = initial_head();
    let token = create_head(&env.store, &head).await.unwrap();
    write_initial_archive_slot(&env.store, &head, &[barrier_frame(1, 1, 0)]).await;
    let witness = LogPoint {
        position: LogPosition(2),
        epoch: Epoch(1),
    };
    let original_meta = ReplicaMeta {
        min_witness_point: witness,
        ..ReplicaMeta::default()
    };
    env.log.save_meta(&original_meta).await.unwrap();
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let result = takeover_and_activate_protected(
        &env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        request(&env, &snapshot, Duration::ZERO).await,
        |_, _| FenceRetention::Protected(&env.store),
    )
    .await;
    assert!(matches!(
        result,
        Err(ProtectedTakeoverError::Restore(FencedRestoreError::Witness(required))) if required == witness
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert_eq!(env.log.load_meta().await.unwrap(), Some(original_meta));
}

#[path = "protected_takeover/durability.rs"]
mod durability;
#[path = "protected_takeover/interrupted_claim.rs"]
mod interrupted_claim;
#[path = "protected_takeover/staged.rs"]
mod staged;

fn booted_env() -> RecoveryEnv {
    let mut env = RecoveryEnv::new();
    env.boot = NonZeroU64::new(SECOND_STAMP);
    env
}

async fn request<'a, S: ObjectStore>(
    env: &RecoveryEnv<S>,
    snapshot: &'a TakeoverSnapshot<'a, S>,
    base_stagger: Duration,
) -> ProtectedArchiveTakeover<'a, S> {
    ProtectedArchiveTakeover {
        snapshot,
        local_replica: Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap()),
        historical_classes: BTreeMap::new(),
        base_stagger,
    }
}

fn gap() -> ObjectPath {
    segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, 2).unwrap()
}
