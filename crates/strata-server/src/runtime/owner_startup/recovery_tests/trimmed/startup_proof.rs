use std::pin::Pin;

use strata_node::coord::{
    CoordError, HeadCasOutcome, MAX_OWNER_HISTORY, cas_update_head, head_path,
};
use strata_node::doc::ReclaimedJournalStartup;
use strata_node::sst::manifest::ManifestScope;
use strata_substrate::{PutMode, StoreError, VersionToken};

use super::*;

#[tokio::test]
async fn reclaimed_startup_uses_a_retained_published_barrier() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let (prior_head, prior_token) = load_head(env.primary_store(), PARTITION).await.unwrap();

    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replica.commit_index().await, LogPosition(0));
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        (prior_head.clone(), prior_token.clone())
    );
    let verified = proof.install(&env, &replica).await.unwrap();
    let barrier = prior_head.owner_history[&prior_head.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier > fixture.expiration.position);
    assert_eq!(replica.commit_index().await, barrier);
    assert_eq!(verified, (prior_head, prior_token));
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        verified
    );
    publish_pending_successor(env.primary_store()).await;
    assert_eq!(replica.commit_index().await, barrier);
}

#[tokio::test]
async fn reclaimed_startup_uses_a_retained_published_barrier_after_a_successor_claim() {
    verify_startup_after_successor_claim(false).await;
}

#[tokio::test]
async fn reclaimed_startup_uses_a_retained_published_barrier_in_older_checkpoint_history() {
    verify_startup_after_successor_claim(true).await;
}

async fn verify_startup_after_successor_claim(checkpoint_barrier: bool) {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let (prior_head, _) = load_head(env.primary_store(), PARTITION).await.unwrap();
    let barrier = prior_head.owner_history[&prior_head.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier > fixture.expiration.position);
    let successor = publish_pending_successor(env.primary_store()).await;
    let mut observed = load_head(env.primary_store(), PARTITION).await.unwrap();
    assert_eq!(observed.0, successor);
    if checkpoint_barrier {
        observed = checkpoint_successor_history(env.primary_store(), observed).await;
        assert!(observed.0.history_checkpoint.is_some());
        assert!(!observed.0.owner_history.contains_key(&prior_head.epoch.0));
        assert!(!observed.0.owner_history.contains_key(&successor.epoch.0));
    }
    let prior_meta = env.log.load_meta().await.unwrap().unwrap();
    assert_eq!(prior_meta.promised_epoch, prior_head.epoch);

    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replica.commit_index().await, LogPosition(0));
    let verified = proof.install(&env, &replica).await.unwrap();
    assert_eq!(replica.commit_index().await, barrier);
    assert_eq!(replica.promised_epoch().await, prior_meta.promised_epoch);
    assert_eq!(env.log.load_meta().await.unwrap(), Some(prior_meta));
    assert_eq!(verified, observed);
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        observed
    );
}

async fn checkpoint_successor_history(
    store: &impl ObjectStore,
    (mut head, mut token): (PartitionHead, VersionToken),
) -> (PartitionHead, VersionToken) {
    for _ in 0..MAX_OWNER_HISTORY {
        let successor = head
            .next_shrink_degraded(PEER, head.write_nonce.wrapping_add(1))
            .unwrap();
        let HeadCasOutcome::Committed {
            head: stored,
            token: updated,
        } = cas_update_head(store, &token, &successor).await.unwrap()
        else {
            panic!("successor claim did not publish");
        };
        head = stored;
        token = updated;
    }
    (head, token)
}

#[tokio::test]
async fn reclaimed_startup_uses_the_serving_fold_when_the_activation_barrier_has_been_cut() {
    let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), true, false).await;
    let dir = tempfile::tempdir().unwrap();
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    assert!(
        !replica
            .has_intact_barrier_for_epoch(fixture.cut.epoch)
            .await
    );

    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    proof.install(&env, &replica).await.unwrap();
    assert_eq!(replica.commit_index().await, fixture.expiration.position);
}

#[tokio::test]
async fn reclaimed_startup_can_use_a_covering_fold_when_checkpoint_history_is_missing() {
    for covering_fold in [false, true] {
        let fixture =
            Fixture::with_epoch_restart(Duration::from_secs(301), covering_fold, false).await;
        let dir = tempfile::tempdir().unwrap();
        let env = fixture
            .reopen_without_activation(dir.path(), &fixture.context.encode())
            .await;
        let store = env.primary_store();
        publish_pending_successor(store).await;
        let observed =
            checkpoint_successor_history(store, load_head(store, PARTITION).await.unwrap()).await;
        let missing = observed.0.history_checkpoint.as_ref().unwrap();
        store.delete(missing).await.unwrap();
        let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();

        let prepared = ReclaimedJournalStartup::prepare(&env, &replica).await;
        assert_eq!(replica.commit_index().await, LogPosition(0));
        if covering_fold {
            assert_eq!(
                prepared
                    .unwrap()
                    .unwrap()
                    .install(&env, &replica)
                    .await
                    .unwrap(),
                observed
            );
            assert_eq!(replica.commit_index().await, fixture.expiration.position);
        } else {
            assert!(matches!(
                prepared,
                Err(DocError::Repl(ReplError::Coord(CoordError::Store(StoreError::NotFound(path)))))
                    if &path == missing
            ));
        }
    }
}

#[tokio::test]
async fn reclaimed_startup_cannot_infer_commit_from_the_durable_suffix() {
    let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), false, false).await;
    let dir = tempfile::tempdir().unwrap();
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    assert_eq!(replica.last_point().await, fixture.expiration);

    assert!(matches!(
        ReclaimedJournalStartup::prepare(&env, &replica).await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::StartupCommitProof(point))) if point == fixture.expiration
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_startup_requires_a_covering_fold_after_an_interrupted_epoch_claim() {
    for covering_fold in [false, true] {
        let fixture =
            Fixture::with_epoch_restart(Duration::from_secs(301), covering_fold, false).await;
        let dir = tempfile::tempdir().unwrap();
        fixture.reclaim(dir.path(), &fixture.context.encode()).await;
        let successor = publish_pending_successor(fixture.env.primary_store()).await;
        let env = fixture.open_trimmed_log(dir.path()).await;
        let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();

        let prepared = ReclaimedJournalStartup::prepare(&env, &replica).await;
        assert_eq!(replica.commit_index().await, LogPosition(0));
        if covering_fold {
            let (head, _) = prepared
                .unwrap()
                .unwrap()
                .install(&env, &replica)
                .await
                .unwrap();
            assert_eq!(head, successor);
            assert_eq!(replica.commit_index().await, fixture.expiration.position);
        } else {
            assert!(matches!(
                prepared,
                Err(DocError::ReclaimedReplay(ReclaimedReplayError::StartupCommitProof(point))) if point == fixture.expiration
            ));
        }
    }
}

#[tokio::test]
async fn reclaimed_startup_cannot_install_a_proof_after_a_same_point_reset() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    env.log.reset(fixture.cut).await.unwrap();

    assert!(matches!(
        proof.install(&env, &replica).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_owner_cannot_reuse_a_covered_barrier_proof_after_a_same_point_reset() {
    let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), true, false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    env.boot = NonZeroU64::MIN.saturating_add(1);
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    let (head, token) = proof.install_for_owner(&env, &replica).await.unwrap();
    env.log.reset(fixture.cut).await.unwrap();
    let mut owner = PartitionOwner::new(OWNER, head.clone(), token.clone(), replica).unwrap();

    assert!(owner.recover_and_activate(&env).await.is_err());
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        (head, token)
    );
}

#[tokio::test]
async fn reclaimed_startup_cannot_install_a_proof_after_the_head_changes() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    let successor = publish_pending_successor(env.primary_store()).await;

    assert!(matches!(
        proof.install(&env, &replica).await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor.epoch
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_startup_rechecks_the_head_after_a_delayed_install_read() {
    let dir = tempfile::tempdir().unwrap();
    let (env, replica, proof) = prepared_startup(dir.path()).await;
    let env = env.pause_head_readback(1);
    let mut install = std::pin::pin!(proof.install(&env, &replica));
    wait_for_readback_capture(&mut install, env.primary_store()).await;
    let successor = publish_pending_successor(env.primary_store()).await;
    env.store.resume.notify_one();

    assert!(matches!(
        install.await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor.epoch
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_startup_rejects_a_successor_during_final_head_readback() {
    let dir = tempfile::tempdir().unwrap();
    let (env, replica, proof) = prepared_startup(dir.path()).await;
    let env = env.pause_head_readback(2);
    let prior_commit = replica.replay_base().await.position;
    replica.advance_commit_index(prior_commit).await;
    let mut install = std::pin::pin!(proof.install(&env, &replica));
    wait_for_readback_capture(&mut install, env.primary_store()).await;
    let successor = publish_pending_successor(env.primary_store()).await;
    env.store.resume.notify_one();

    assert!(matches!(
        install.await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor.epoch
    ));
    assert_eq!(replica.commit_index().await, prior_commit);
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap().0,
        successor
    );
}

#[tokio::test]
async fn reclaimed_startup_rejects_a_changed_head_token_during_final_readback() {
    let dir = tempfile::tempdir().unwrap();
    let (env, replica, proof) = prepared_startup(dir.path()).await;
    let env = env.pause_head_readback(2);
    let store = env.primary_store();
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let mut install = std::pin::pin!(proof.install(&env, &replica));
    wait_for_readback_capture(&mut install, store).await;
    let path = head_path(PARTITION).unwrap();
    let object = store.get(&path, None).await.unwrap();
    let rewritten = store
        .put(&path, object.bytes, PutMode::Update(token.clone()))
        .await
        .unwrap();
    assert_ne!(rewritten.token, token);
    store.resume.notify_one();

    assert!(matches!(
        install.await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == head.epoch
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
    assert_eq!(
        load_head(store, PARTITION).await.unwrap(),
        (head, rewritten.token)
    );
}

#[tokio::test]
async fn reclaimed_startup_preserves_the_commit_if_head_readback_times_out() {
    for read_number in [2, 3] {
        let dir = tempfile::tempdir().unwrap();
        let (env, replica, proof) = prepared_startup(dir.path()).await;
        let env = env.pause_head_readback(read_number);
        let prior_commit = replica.replay_base().await.position;
        replica.advance_commit_index(prior_commit).await;
        let mut install = std::pin::pin!(proof.install(&env, &replica));
        wait_for_readback_capture(&mut install, env.primary_store()).await;
        env.clock.advance(Duration::from_secs(10));

        assert!(matches!(
            install.await,
            Err(DocError::Repl(ReplError::Store(StoreError::Unavailable(_))))
        ));
        assert_eq!(replica.commit_index().await, prior_commit);
    }
}

#[tokio::test]
async fn reclaimed_owner_startup_times_out_during_serving_manifest_readback() {
    let dir = tempfile::tempdir().unwrap();
    let (env, replica, proof) = prepared_startup(dir.path()).await;
    let scope =
        ManifestScope::new(NonZeroU64::new(proof.head().generation).unwrap(), PARTITION).unwrap();
    let env = env.pause_readback(scope.current_path().unwrap(), 1);
    let mut install = std::pin::pin!(proof.install_for_owner(&env, &replica));
    wait_for_readback_capture(&mut install, env.primary_store()).await;
    env.clock.advance(Duration::from_secs(10));

    assert!(matches!(
        install.await,
        Err(DocError::Repl(ReplError::Store(StoreError::Unavailable(_))))
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_startup_discards_the_seed_when_install_is_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let (env, replica, proof) = prepared_startup(dir.path()).await;
    let env = env.pause_head_readback(2);
    {
        let mut install = std::pin::pin!(proof.install(&env, &replica));
        wait_for_readback_capture(&mut install, env.primary_store()).await;
    }
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_startup_preserves_the_commit_if_the_anchor_changes_during_readback() {
    let dir = tempfile::tempdir().unwrap();
    let (env, replica, proof) = prepared_startup(dir.path()).await;
    let env = env.pause_head_readback(3);
    let cut = replica.replay_base().await;
    let mut install = std::pin::pin!(proof.install(&env, &replica));
    wait_for_readback_capture(&mut install, env.primary_store()).await;
    env.log.reset(cut).await.unwrap();
    env.store.resume.notify_one();

    assert!(matches!(
        install.await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

async fn prepared_startup(
    path: &Path,
) -> (
    TestEnv<PartitionJournal>,
    ReplicaState,
    ReclaimedJournalStartup,
) {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let env = fixture
        .reopen_without_activation(path, &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    (env, replica, proof)
}

async fn wait_for_readback_capture<T>(
    operation: &mut Pin<&mut impl Future<Output = Result<T, DocError>>>,
    store: &super::fixture::PausedReadbackStore<impl ObjectStore>,
) {
    tokio::select! {
        biased;
        result = operation => match result {
            Ok(_) => panic!("startup finished before the metadata response was captured"),
            Err(error) => panic!("startup failed before the metadata response was captured: {error:?}"),
        },
        () = store.captured.notified() => {}
    }
}

async fn publish_pending_successor(store: &impl ObjectStore) -> PartitionHead {
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let successor = head
        .next_takeover(PEER, head.write_nonce.wrapping_add(1), None)
        .unwrap();
    let HeadCasOutcome::Committed { head, .. } =
        cas_update_head(store, &token, &successor).await.unwrap()
    else {
        panic!("successor claim did not publish");
    };
    assert!(!head.activated);
    head
}
#[cfg(unix)]
mod manifest_layout;
mod manifest_retry;
