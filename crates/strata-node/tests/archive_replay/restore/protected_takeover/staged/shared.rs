use strata_node::coord::A5ArchiveMode;
use strata_node::repl::{PartitionOwner, ReconfigPolicy, takeover_and_activate};

use super::super::super::preflight::RecoveryPeer;
use super::admission::seed_predecessor;
use super::*;

const WRITE: LogPosition = LogPosition(BARRIER.0 + 1);
const NEXT_BARRIER: LogPosition = LogPosition(WRITE.0 + 1);

#[tokio::test]
async fn shared_only_ack_and_successor_barrier_survive_loss_of_the_owner_journal() {
    assert_shared_recovery(false).await;
}

#[tokio::test]
async fn shared_only_ack_survives_a_crash_during_quorum_regrow() {
    assert_shared_recovery(true).await;
}

#[tokio::test]
async fn ambiguous_cutover_reloads_the_committed_mode_before_serving() {
    let barrier = LogPosition(2);
    let env = paused_env(strata_node::coord::head_path(PARTITION).unwrap());
    seed_predecessor(&env.store).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);
    let mut takeover = Box::pin(staged_takeover(
        env.as_ref(),
        request(&env, &snapshot, Duration::ZERO).await,
        Arc::clone(&queue),
    ));
    wait_for_staged_position(&queue, barrier, &mut takeover).await;
    let (stop, worker, collector) = land_barrier(&env, receipts, uploader).await;
    let FailoverOutcome::BecameOwner { mut owner, .. } = takeover.await.unwrap() else {
        panic!("expected a protected staged owner");
    };

    env.store.lose_write_reply.store(true, Ordering::Release);
    assert!(matches!(
        owner.enable_shared_a5(env.as_ref()).await,
        Err(ReplError::Coord(CoordError::AmbiguousWrite(_)))
    ));
    assert!(!owner.is_ready());
    assert_eq!(
        load_head(&env.store, PARTITION)
            .await
            .unwrap()
            .0
            .a5_archive_mode(),
        A5ArchiveMode::Shared
    );
    assert_eq!(
        owner.recover_and_activate(env.as_ref()).await.unwrap(),
        barrier
    );
    assert!(owner.is_ready());
    assert_eq!(owner.head().a5_archive_mode(), A5ArchiveMode::Shared);
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

#[tokio::test]
async fn protected_retry_resumes_the_same_boot_shared_regrow_fallback() {
    let env = cutover_fixture(RecoveryPeer::new(true).await).await;
    let (queue, receipts, uploader) = resume_archive(&env).await;
    let mut owner = rehydrate_owner(&env, Arc::clone(&queue)).await;
    assert!(owner.add_learner(env.as_ref(), NODE).await.unwrap());
    assert!(matches!(
        owner.promote_learner(env.as_ref(), NODE).await,
        Err(ReplError::QuorumFailed { .. })
    ));
    let (regrow, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(regrow.epoch, Epoch(3));
    assert!(!regrow.activated);
    assert_eq!(
        env.log.read(NEXT_BARRIER, 1).await.unwrap(),
        log_entries(&[barrier_frame(NEXT_BARRIER.0, 3, 2)])
    );

    let mut unconfigured = PartitionOwner::new(
        SECOND,
        regrow.clone(),
        token.clone(),
        Arc::clone(owner.local_replica()),
    )
    .unwrap();
    assert!(matches!(
        unconfigured.shrink_to_degraded(env.as_ref()).await,
        Err(ReplError::StagedArchiveRequired { epoch: Epoch(3) })
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (regrow.clone(), token)
    );

    let policy = ReconfigPolicy::default();
    let mut retry = Box::pin(owner.resume_reconfig_if_needed(env.as_ref(), Some(&policy)));
    wait_for_pending_barrier(&queue, NEXT_BARRIER, &mut retry).await;
    let (fallback, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(fallback.epoch, Epoch(4));
    assert_eq!(fallback.owner_node_epoch, SECOND_STAMP);
    assert_eq!(fallback.archive_fence, regrow.archive_fence);
    assert!(fallback.degraded && !fallback.activated && fallback.owner_history[&3].is_abandoned());
    drop(retry);
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let request = retry_request(&snapshot, owner.local_replica());
    drop(owner);
    let mut retry = Box::pin(staged_takeover(env.as_ref(), request, Arc::clone(&queue)));
    wait_for_staged_position(&queue, NEXT_BARRIER, &mut retry).await;

    let sequence = uploader.subscribe_landed().borrow().sequence + 1;
    let (stop, worker, collector) = land_through_sequence(&env, receipts, uploader, sequence).await;
    let FailoverOutcome::AlreadyOwner {
        mut owner,
        commit_index,
    } = tokio::time::timeout(LIMIT, retry).await.unwrap().unwrap()
    else {
        panic!("expected the same boot to activate the fallback");
    };
    assert_eq!(commit_index, NEXT_BARRIER);
    assert_eq!(owner.read_index(env.as_ref()).await.unwrap(), NEXT_BARRIER);
    assert_eq!(owner.head().a5_archive_mode(), A5ArchiveMode::Shared);
    assert_eq!(
        env.log.read(WRITE, 2).await.unwrap(),
        log_entries(&[
            write_frame(WRITE.0, 2, 2),
            barrier_frame(NEXT_BARRIER.0, 4, 2)
        ])
    );
    assert_no_legacy_copy(&env.store, Epoch(4), WRITE, NEXT_BARRIER).await;
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

#[tokio::test]
async fn same_boot_regrow_fallback_requires_the_published_local_prefix() {
    let env = cutover_fixture(RecoveryPeer::default()).await;
    publish_pending_regrow(&env.store).await;
    let store = Arc::try_unwrap(env).ok().unwrap().store;
    let mut wiped = RecoveryEnv::with_store(store);
    wiped.boot = NonZeroU64::new(SECOND_STAMP);
    let wiped = Arc::new(wiped);
    let (queue, _receipts, _uploader) = queue(&wiped, SECOND_STAMP);
    let pending = load_head(&wiped.store, PARTITION).await.unwrap();
    let mut owner = open_staged_owner(&wiped, queue).await;
    assert!(matches!(
        owner.shrink_to_degraded(wiped.as_ref()).await,
        Err(ReplError::Coord(CoordError::SealedRecoveryRequired {
            epoch: Epoch(3)
        }))
    ));
    assert_eq!(load_head(&wiped.store, PARTITION).await.unwrap(), pending);
}

#[tokio::test]
async fn sealed_replay_crosses_the_shrink_epoch_superseded_by_ordinary_restart() {
    let env = cutover_fixture(RecoveryPeer::new(false).await).await;
    let (queue, receipts, uploader) = resume_archive(&env).await;
    let mut owner = rehydrate_owner(&env, queue).await;
    assert!(owner.add_learner(env.as_ref(), NODE).await.unwrap());
    assert_eq!(
        owner.promote_learner(env.as_ref(), NODE).await.unwrap(),
        NEXT_BARRIER
    );
    let mut unconfigured = open_owner(&env).await;
    assert!(matches!(
        unconfigured.shrink_to_degraded(env.as_ref()).await,
        Err(ReplError::StagedArchiveRequired { epoch: Epoch(4) })
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap().0,
        *owner.head()
    );
    let shrink = owner.head().next_shrink_degraded(SECOND, 100).unwrap();
    assert!(matches!(
        cas_update_head(&env.store, owner.head_token(), &shrink)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    assert_eq!(shrink.prev_quorum.as_ref().unwrap().epoch, Epoch(3));
    drop(owner);
    drop((receipts, uploader));

    let mut restarted = Arc::try_unwrap(env).ok().unwrap();
    restarted.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let restarted = Arc::new(restarted);
    publish_owner_heartbeat(&restarted).await;
    let barrier = LogPosition(NEXT_BARRIER.0 + 1);
    activate_restarted_shrink(&restarted, barrier).await;

    let store = Arc::try_unwrap(restarted).ok().unwrap().store;
    let mut replacement = RecoveryEnv::with_store(store);
    replacement.boot = NonZeroU64::new(SECOND_STAMP + 2);
    let replacement = Arc::new(replacement);
    publish_owner_heartbeat(&replacement).await;
    recover_without_legacy_copy(&replacement, Epoch(5), LogPosition(barrier.0 + 1)).await;
    assert_eq!(
        replacement.log.read(NEXT_BARRIER, 2).await.unwrap(),
        log_entries(&[
            barrier_frame(NEXT_BARRIER.0, 3, 2),
            barrier_frame(barrier.0, 5, 3)
        ])
    );
}

async fn activate_restarted_shrink(env: &Arc<RecoveryEnv>, barrier: LogPosition) {
    let (queue, receipts, uploader) = queue(env, SECOND_STAMP + 1);
    let mut owner = open_staged_owner(env, Arc::clone(&queue)).await;
    let mut restart = Box::pin(owner.recover_and_activate(env.as_ref()));
    wait_for_pending_barrier(&queue, barrier, &mut restart).await;
    let (stop, worker, collector) = land_barrier(env, receipts, uploader).await;
    assert_eq!(restart.await.unwrap(), barrier);
    assert_eq!(owner.head().epoch, Epoch(5));
    assert!(owner.head().prev_quorum.is_none());
    assert_eq!(owner.head().a5_archive_mode(), A5ArchiveMode::Shared);
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

async fn wait_for_pending_barrier<T: std::fmt::Debug>(
    queue: &Mutex<JournalUploadQueue>,
    barrier: LogPosition,
    attempt: impl Future<Output = Result<T, ReplError>>,
) {
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            result = attempt => panic!("activation finished before a shared receipt: {result:?}"),
            () = wait_for_queued_position(queue, barrier) => {}
        }
    })
    .await
    .unwrap();
}

async fn cutover_fixture(peer: RecoveryPeer) -> Arc<RecoveryEnv> {
    let mut env = booted_env();
    env.peer = peer;
    let env = Arc::new(env);
    let mut initial = initial_head();
    initial.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    create_head(&env.store, &initial).await.unwrap();
    write_initial_archive_slot(
        &env.store,
        &initial,
        &[barrier_frame(1, 1, 0), write_frame(2, 1, 1)],
    )
    .await;
    write_and_check_cutover(&env).await;
    env
}

async fn assert_shared_recovery(interrupt_regrow: bool) {
    let env = cutover_fixture(RecoveryPeer::default()).await;
    verify_same_boot_rehydration(&env).await;
    if interrupt_regrow {
        publish_pending_regrow(&env.store).await;
    }

    let store = Arc::try_unwrap(env).ok().unwrap().store;
    let mut replacement = RecoveryEnv::with_store(store);
    replacement.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let replacement = Arc::new(replacement);
    if interrupt_regrow {
        publish_owner_heartbeat(&replacement).await;
    }
    assert_eq!(
        replacement.log.read(LogPosition(1), 5).await.unwrap(),
        Vec::<LogEntry>::new()
    );
    recover_without_legacy_copy(
        &replacement,
        Epoch(if interrupt_regrow { 3 } else { 2 }),
        NEXT_BARRIER,
    )
    .await;
}

async fn publish_owner_heartbeat(env: &RecoveryEnv) {
    LivenessRenewer::new(SECOND, "zone-b", "127.0.0.1:1234", env.boot.unwrap().get())
        .unwrap()
        .renew(env)
        .await
        .unwrap();
}

async fn publish_pending_regrow(store: &impl ObjectStore) {
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let joined = head.next_add_learner(NODE, head.write_nonce + 1).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, &token, &joined).await.unwrap()
    else {
        panic!("learner should join the shared owner");
    };
    let regrow = head
        .next_promote_regrow(NODE, head.write_nonce + 1)
        .unwrap();
    assert!(matches!(
        cas_update_head(store, &token, &regrow).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
}

async fn write_and_check_cutover(env: &Arc<RecoveryEnv>) {
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let (queue, receipts, uploader) = queue(env, SECOND_STAMP);
    let progress = uploader.subscribe_landed();
    let mut takeover = Box::pin(staged_takeover(
        env.as_ref(),
        request(env, &snapshot, Duration::ZERO).await,
        Arc::clone(&queue),
    ));
    wait_for_staged_attempt(&queue, &mut takeover).await;
    let (stop, worker, collector) = land_barrier(env, receipts, uploader).await;
    let FailoverOutcome::BecameOwner { mut owner, .. } = takeover.await.unwrap() else {
        panic!("expected a staged activation");
    };
    assert!(owner.enable_shared_a5(env.as_ref()).await.unwrap());
    assert!(!owner.enable_shared_a5(env.as_ref()).await.unwrap());
    assert_eq!(owner.head().a5_archive_mode(), A5ArchiveMode::Shared);

    let entry = stle_to_log_entry(&write_frame(WRITE.0, 2, 2)).unwrap().1;
    let LogRecord::Data { payload } = LogRecord::decode(&entry.payload).unwrap() else {
        panic!("expected a mutation");
    };
    let mut commit = Box::pin(owner.commit_batch(env.as_ref(), vec![payload]));
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            result = &mut commit => panic!("A5 finished before a shared receipt: {result:?}"),
            () = wait_for_queued_position(&queue, WRITE) => {}
        }
    })
    .await
    .unwrap();
    let (pending, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(pending.owner_history[&2].last_position, Some(BARRIER));
    tokio::time::timeout(LIMIT, async {
        while progress.borrow().sequence < 2 {
            env.clock().advance(TICK);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(commit.await.unwrap(), vec![WRITE]);
    assert_eq!(owner.head().owner_history[&2].last_position, Some(WRITE));
    assert_no_legacy_copy(&env.store, Epoch(2), WRITE, WRITE).await;
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

async fn recover_without_legacy_copy(
    env: &Arc<RecoveryEnv>,
    previous: Epoch,
    barrier: LogPosition,
) {
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let mut request = request(env, &snapshot, Duration::ZERO).await;
    // The hand-written initial slot has no catalog. Later uploads use discovery.
    request.historical_classes.insert(Epoch(1), [CLASS].into());
    let replica = Arc::clone(&request.local_replica);
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    let mut ordinary = PartitionOwner::new(SECOND, head, token, Arc::clone(&replica)).unwrap();
    assert!(matches!(
        ordinary.recover_and_activate(env.as_ref()).await,
        Err(ReplError::Coord(CoordError::SealedRecoveryRequired { epoch })) if epoch == previous
    ));
    assert!(matches!(
        takeover_and_activate(
            env.as_ref(),
            SECOND,
            PARTITION,
            &mut LivenessTracker::default(),
            &mut StormGuard::default(),
            Duration::ZERO,
            replica,
        )
        .await,
        Err(ReplError::Coord(CoordError::SealedRecoveryRequired { epoch })) if epoch == previous
    ));
    let (queue, receipts, uploader) = queue(env, env.boot.unwrap().get());
    let mut takeover = Box::pin(staged_takeover(env.as_ref(), request, Arc::clone(&queue)));
    wait_for_staged_position(&queue, barrier, &mut takeover).await;
    let (stop, worker, collector) = land_barrier(env, receipts, uploader).await;
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = takeover.await.unwrap()
    else {
        panic!("expected protected takeover after losing the journal");
    };
    assert_eq!(barrier_pos, barrier);
    assert_eq!(owner.head().a5_archive_mode(), A5ArchiveMode::Shared);
    assert_eq!(owner.head().shared_a5_since_epoch, NonZeroU64::new(2));
    assert_eq!(
        env.log.read(WRITE, 1).await.unwrap(),
        log_entries(&[write_frame(WRITE.0, 2, 2)])
    );
    assert_no_legacy_copy(&env.store, Epoch(previous.0 + 1), LogPosition(1), barrier).await;
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

async fn verify_same_boot_rehydration(env: &Arc<RecoveryEnv>) {
    let mut unconfigured = open_owner(env).await;
    assert!(matches!(
        unconfigured.recover_and_activate(env.as_ref()).await,
        Err(ReplError::StagedArchiveRequired { epoch: Epoch(2) })
    ));
    let (queue, receipts, uploader) = resume_archive(env).await;
    let (stop, worker, collector) = land_barrier(env, receipts, uploader).await;
    drop(rehydrate_owner(env, queue).await);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

async fn open_owner(env: &RecoveryEnv) -> PartitionOwner {
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    PartitionOwner::new(SECOND, head, token, replica).unwrap()
}

async fn resume_archive(env: &Arc<RecoveryEnv>) -> UploadQueue<MemoryObjectStore> {
    let partition = ArchivePartition::parse(PARTITION).unwrap();
    let (handle, uploader) = SegmentUploader::resume(
        Arc::clone(env),
        config(SECOND_STAMP),
        Some(partition.clone()),
    )
    .await
    .unwrap();
    let (queue, receipts) = JournalUploadQueue::new(
        handle,
        partition,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    (Arc::new(Mutex::new(queue)), receipts, uploader)
}

async fn open_staged_owner(
    env: &RecoveryEnv,
    queue: Arc<Mutex<JournalUploadQueue>>,
) -> PartitionOwner {
    let owner = open_owner(env).await;
    owner.with_staged_archive(queue).await.unwrap()
}

async fn rehydrate_owner(
    env: &RecoveryEnv,
    queue: Arc<Mutex<JournalUploadQueue>>,
) -> PartitionOwner {
    let mut resumed = open_staged_owner(env, queue).await;
    assert_eq!(
        tokio::time::timeout(LIMIT, resumed.recover_and_activate(env))
            .await
            .unwrap()
            .unwrap(),
        WRITE
    );
    assert!(resumed.is_ready());
    resumed
}

async fn assert_no_legacy_copy(
    store: &impl ObjectStore,
    epoch: Epoch,
    start: LogPosition,
    end: LogPosition,
) {
    assert!(matches!(
        store
            .get(
                &degraded_segment_path(PARTITION, epoch, start, end).unwrap(),
                None
            )
            .await,
        Err(StoreError::NotFound(_))
    ));
}
