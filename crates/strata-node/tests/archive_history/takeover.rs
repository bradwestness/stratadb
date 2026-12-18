use std::sync::Arc;
use std::time::Duration;

use strata_node::coord::{
    ArchiveFenceRef, CoordError, LivenessTracker, MAX_OWNER_HISTORY, StormGuard, TakeoverOutcome,
    archive_fence_path, attempt_takeover, load_head,
};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_substrate::{Env, Epoch, ObjectStore, StoreError};

use super::{OWNER, PARTITION, advance, initial, support::TestEnv};

const CANDIDATE: &str = "node-b";

async fn claim(env: &TestEnv) -> Result<TakeoverOutcome, CoordError> {
    attempt_takeover(
        env,
        CANDIDATE,
        PARTITION,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        Duration::ZERO,
        Some(ArchiveFenceRef {
            survivor_node: OWNER.into(),
            next_seq: 1,
        }),
    )
    .await
}

#[tokio::test]
async fn a_learner_update_during_checkpoint_io_wins_without_losing_authority() {
    let env = TestEnv::new(Arc::default(), CANDIDATE, 13);
    let store = env.primary_store();
    let (head, token) = initial(store).await;
    let (head, token) = advance(store, head, token, MAX_OWNER_HISTORY as u64).await;
    let learner_update = head.next_add_learner("node-c", 100).unwrap();
    store.update_head_during_checkpoint(learner_update.to_json_bytes().unwrap(), token);

    assert!(matches!(claim(&env).await.unwrap(),
        TakeoverOutcome::LostRace { current, .. } if current == learner_update));
    let fence = archive_fence_path(PARTITION, OWNER, Epoch(head.epoch.0 + 1), 1).unwrap();
    assert!(matches!(
        store.head(&fence).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(load_head(store, PARTITION).await.unwrap().0, learner_update);
}

#[tokio::test]
async fn activation_resumes_when_the_successor_cas_lands_before_the_fence() {
    let env = TestEnv::new(Arc::default(), CANDIDATE, 13);
    let store = env.primary_store();
    let (head, token) = initial(store).await;
    let (head, token) = advance(store, head, token, MAX_OWNER_HISTORY as u64).await;
    let successor_epoch = Epoch(head.epoch.0 + 1);
    let fence = archive_fence_path(PARTITION, OWNER, successor_epoch, 1).unwrap();

    store.fail_next_fence_create();
    assert!(matches!(
        claim(&env).await,
        Err(CoordError::Store(StoreError::Unavailable(_)))
    ));
    let (head, token_after_claim) = load_head(store, PARTITION).await.unwrap();
    assert_ne!(token_after_claim, token);
    assert_eq!(head.epoch, successor_epoch);
    assert_eq!(head.owner, CANDIDATE);
    assert!(!head.activated);
    assert!(matches!(
        store.head(&fence).await,
        Err(StoreError::NotFound(_))
    ));

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner = PartitionOwner::new(CANDIDATE, head, token_after_claim, replica).unwrap();
    owner.recover_and_activate(&env).await.unwrap();
    assert!(store.head(&fence).await.is_ok());
    assert!(owner.head().activated);
}
