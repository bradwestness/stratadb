use crate::env::{ConfiguredLogDevice, boot_node};

use super::super::super::sealed_checkpoint::reclaim_sealed_journal;
use super::*;

#[path = "reclaimed_shrink/busy_witness.rs"]
mod busy_witness;

#[tokio::test]
async fn reclaimed_quorum_restart_retries_busy_barrier_recording() {
    for retained in [false, true] {
        let fixture =
            Fixture::with_epoch_restart(Duration::from_secs(301), !retained, retained).await;
        let dir = tempfile::tempdir().unwrap();
        fixture
            .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
            .await;
        let store = copy_store(&fixture, dir.path()).await;
        let before = load_head(&store, PARTITION).await.unwrap();
        let head = &before.0;
        let barrier = LogPoint {
            epoch: head.epoch,
            position: head.owner_history[&head.epoch.0].first_position.unwrap(),
        };
        assert_eq!(barrier.position > fixture.cut.position, retained);
        let (env, log) = open_owner_journal(dir.path());
        // The first two guards install the startup commit. The third records the witness.
        let env = busy_witness::GuardEnv::new(Arc::new(env), log.clone(), head.epoch, &[2], None);
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        let proof = ReclaimedJournalStartup::prepare(&env, &replica)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(replica.commit_index().await, LogPosition(0));
        assert_eq!(
            proof.install_for_owner(&env, &replica).await.unwrap(),
            before
        );
        assert_eq!(env.guard_checks(), 4);
        assert!(replica.commit_index().await >= barrier.position.max(fixture.cut.position));
        assert!(
            replica
                .confirms_reclaimed_owner_barrier(&log, head.generation, barrier)
                .await
                .unwrap()
        );
    }
}

#[tokio::test]
async fn reclaimed_quorum_restart_reports_fence_during_witness_check() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap();
    let (mut env, log) = open_owner_journal(dir.path());
    let head = &before.0;
    env.set_local_identity(
        OWNER.into(),
        NonZeroU64::new(head.owner_node_epoch + 1).unwrap(),
    );
    let pause = busy_witness::GuardPause::default();
    // Admission finishes in three guards. The next guard verifies the restart witness.
    let env = busy_witness::GuardEnv::new(
        Arc::new(env),
        log.clone(),
        head.epoch,
        &[3],
        Some(pause.clone()),
    );
    let replica = Arc::new(ReplicaState::open(PARTITION, &log).await.unwrap());
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    let (head, token) = proof.install_for_owner(&env, &replica).await.unwrap();
    assert_eq!(env.guard_checks(), 3);
    let successor = Epoch(head.epoch.0 + 1);
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let (result, promise) = tokio::join!(
        owner.recover_and_activate(&env),
        tokio::time::timeout(
            Duration::from_secs(5),
            pause.advance_promise(&log, successor, env.clock())
        )
    );
    promise.unwrap();
    assert!(
        matches!(result, Err(ReplError::Fenced { promised_epoch }) if promised_epoch == successor)
    );
    assert_eq!(owner.watch_progress().borrow().serving_epoch(), None);
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
}

fn open_owner_journal(path: &Path) -> (crate::env::ServerEnv, PartitionJournal) {
    let (_, env) = boot_node(&config(path, OWNER)).unwrap().into_parts();
    let ConfiguredLogDevice::Shared(log) = env.log_device().unwrap() else {
        panic!("expected shared journal");
    };
    let log = log.clone();
    (env, log)
}

#[tokio::test]
async fn sealed_reclaimed_quorum_owner_shrinks_after_busy_replay_guards() {
    assert_reclaimed_owner_shrink(false).await;
}

#[tokio::test]
async fn sealed_reclaimed_quorum_owner_steps_down_when_fenced_during_shrink() {
    assert_reclaimed_owner_shrink(true).await;
}

async fn assert_reclaimed_owner_shrink(fenced: bool) {
    let fixture = degraded_fixture().await;
    regrow_fixture(&fixture).await;
    let dir = tempfile::tempdir().unwrap();
    let owner_journal = journal_path(dir.path(), OWNER);
    fixture.write_bound_journal(&owner_journal).await;
    let (_, checkpoint) = reclaim_sealed_journal(&fixture, &owner_journal).await;
    let store = copy_store(&fixture, dir.path()).await;
    fixture
        .write_bound_journal(&journal_path(dir.path(), PEER))
        .await;

    let (previous, _) = load_head(&store, PARTITION).await.unwrap();
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let owner = RunningNode::start(owner_config(dir.path(), &peer))
        .await
        .unwrap();
    let (quorum, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(quorum.activated && !quorum.degraded && quorum.epoch > previous.epoch);
    let barrier = quorum.owner_history[&quorum.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier > fixture.cut.position);
    let replica = Arc::clone(owner.context().replica.as_ref().unwrap());
    let ConfiguredLogDevice::Shared(log) = owner.env().log_device().unwrap() else {
        panic!("expected shared journal");
    };
    assert_eq!(
        replica
            .verified_reclaimed_checkpoint(log, &quorum, fixture.cut)
            .await
            .unwrap(),
        Some(checkpoint)
    );
    let retained_barrier = LogPoint {
        position: barrier,
        epoch: quorum.epoch,
    };
    assert_retained_barrier(
        &replica,
        log,
        &quorum,
        retained_barrier,
        &fixture,
        previous.epoch,
    )
    .await;
    peer.shutdown().await.unwrap();

    if fenced {
        assert_shrink_fenced(&owner, log, &quorum, retained_barrier).await;
    } else {
        assert_shrink_retries_guards(&owner, log, &quorum, &store).await;
    }
    assert_eq!(replica.replay_base().await, fixture.cut);
    owner.shutdown().await.unwrap();

    if !fenced {
        let restarted = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
        let mut reader = StrataDataClient::connect(restarted.endpoint_uri())
            .await
            .unwrap();
        assert_reads_both_documents(&mut reader, &fixture).await;
        restarted.shutdown().await.unwrap();
    }
}

async fn assert_retained_barrier(
    replica: &ReplicaState,
    log: &PartitionJournal,
    quorum: &PartitionHead,
    retained_barrier: LogPoint,
    fixture: &Fixture,
    previous_epoch: Epoch,
) {
    assert!(
        replica
            .confirms_reclaimed_owner_barrier(log, quorum.generation, retained_barrier)
            .await
            .unwrap()
    );
    for invalid in [
        fixture.cut,
        fixture.expiration,
        LogPoint {
            epoch: previous_epoch,
            ..retained_barrier
        },
    ] {
        assert!(
            !replica
                .confirms_reclaimed_owner_barrier(log, quorum.generation, invalid)
                .await
                .unwrap()
        );
    }
}

async fn assert_shrink_retries_guards(
    owner: &RunningNode,
    log: &PartitionJournal,
    quorum: &PartitionHead,
    store: &FilesystemObjectStore,
) {
    let shrink_epoch = Epoch(quorum.epoch.0 + 1);
    // The first cut, the post-archive cut and the prior witness each see one busy guard.
    let env = busy_witness::GuardEnv::new(
        Arc::clone(owner.env()),
        log.clone(),
        shrink_epoch,
        &[0, 2, 4],
        None,
    );
    let documents = owner.context().owner_store().await.unwrap();
    let through = documents
        .lock()
        .await
        .owner_mut()
        .shrink_to_degraded(&env)
        .await
        .unwrap();
    assert!(env.guard_checks() >= 6);
    let (shrunk, _) = load_head(store, PARTITION).await.unwrap();
    assert!(shrunk.activated && shrunk.degraded);
    assert_eq!(shrunk.owner_node_epoch, quorum.owner_node_epoch);
    assert_eq!(shrunk.epoch, shrink_epoch);
    assert_eq!(
        shrunk.owner_history[&shrunk.epoch.0].last_position,
        Some(through)
    );
}

async fn assert_shrink_fenced(
    owner: &RunningNode,
    log: &PartitionJournal,
    quorum: &PartitionHead,
    retained_barrier: LogPoint,
) {
    let shrink_epoch = Epoch(quorum.epoch.0 + 1);
    let successor = Epoch(shrink_epoch.0 + 1);
    let pause = busy_witness::GuardPause::default();
    // The first cut succeeds. Advance the durable promise at the post-archive cut.
    let env = busy_witness::GuardEnv::new(
        Arc::clone(owner.env()),
        log.clone(),
        shrink_epoch,
        &[1],
        Some(pause.clone()),
    );
    let documents = owner.context().owner_store().await.unwrap();
    let mut documents = documents.lock().await;
    let owner = documents.owner_mut();
    let (result, promise) = tokio::join!(
        owner.shrink_to_degraded(&env),
        tokio::time::timeout(
            Duration::from_secs(5),
            pause.advance_promise(log, successor, env.clock())
        )
    );
    promise.unwrap();
    assert!(
        matches!(result, Err(ReplError::Fenced { promised_epoch }) if promised_epoch == successor)
    );
    assert_eq!(owner.watch_progress().borrow().serving_epoch(), None);
    assert!(matches!(
        owner.shrink_to_degraded(&env).await,
        Err(ReplError::SteppedDown)
    ));
    assert_eq!(owner.head().epoch, shrink_epoch);
    assert!(!owner.head().activated);
    assert_eq!(
        log.read(retained_barrier.position, 1).await.unwrap(),
        [LogEntry {
            position: retained_barrier.position,
            epoch: retained_barrier.epoch,
            payload: LogRecord::Barrier {
                epoch: retained_barrier.epoch
            }
            .encode()
            .unwrap(),
        }]
    );
}
