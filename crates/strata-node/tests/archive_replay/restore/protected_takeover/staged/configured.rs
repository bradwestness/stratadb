use strata_node::coord::A5ArchiveMode;
use strata_node::repl::PartitionOwner;

use super::super::super::preflight::RecoveryPeer;
use super::*;

#[tokio::test]
async fn cancelled_first_shrink_stays_unready_until_shared_cutover() {
    let env = configured_env(RecoveryPeer::new(false).await).await;
    let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);
    let mut owner = configured_owner(&env, [SECOND, NODE], Arc::clone(&queue)).await;
    assert_eq!(
        owner.recover_and_activate(env.as_ref()).await.unwrap(),
        LogPosition(1)
    );
    *env.store.staged_activation_read.lock().unwrap() = Some(ActivationReadFault::Pause);
    let barrier = LogPosition(2);
    let mut shrink = Box::pin(owner.shrink_to_degraded(env.as_ref()));
    wait_for_barrier_queue(&queue, barrier, &mut shrink).await;
    let (stop, worker, collector) = land_barrier(&env, receipts, uploader).await;
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            result = &mut shrink => panic!("shrink finished before cancellation: {result:?}"),
            () = env.store.reading.notified() => {}
        }
    })
    .await
    .unwrap();
    drop(shrink);

    let (staged, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(staged.a5_archive_mode(), A5ArchiveMode::Staged);
    assert_eq!(
        staged.owner_history[&staged.epoch.0].last_position,
        Some(barrier)
    );
    assert!(!owner.is_ready());
    assert!(matches!(
        owner.commit_batch(env.as_ref(), vec![Bytes::from_static(b"mutation")]).await,
        Err(ReplError::EpochNotActivated { epoch }) if epoch == staged.epoch
    ));

    assert_eq!(
        owner.shrink_to_degraded(env.as_ref()).await.unwrap(),
        barrier
    );
    assert_shared_activation(&env, &mut owner, barrier).await;
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

#[tokio::test]
async fn transient_cutover_read_leaves_ordinary_activation_retryable() {
    let env = configured_env(RecoveryPeer::default()).await;
    let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);
    let mut owner = configured_owner(&env, [SECOND], Arc::clone(&queue)).await;
    *env.store.staged_activation_read.lock().unwrap() = Some(ActivationReadFault::Unavailable);
    let barrier = LogPosition(1);
    let mut activation = Box::pin(owner.recover_and_activate(env.as_ref()));
    wait_for_barrier_queue(&queue, barrier, &mut activation).await;
    let (stop, worker, collector) = land_barrier(&env, receipts, uploader).await;
    let result = tokio::time::timeout(LIMIT, activation).await.unwrap();
    assert!(
        matches!(result, Err(ReplError::Store(StoreError::Unavailable(_)))),
        "{result:?}"
    );
    assert!(!owner.is_ready());
    let (staged, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(staged.a5_archive_mode(), A5ArchiveMode::Staged);
    assert_eq!(
        staged.owner_history[&staged.epoch.0].last_position,
        Some(barrier)
    );

    assert_eq!(
        owner.recover_and_activate(env.as_ref()).await.unwrap(),
        barrier
    );
    assert_shared_activation(&env, &mut owner, barrier).await;
    drop(owner);
    drop(queue);
    stop.send(()).unwrap();
    worker.await.unwrap();
    collector.await.unwrap();
}

async fn configured_env(peer: RecoveryPeer) -> Arc<RecoveryEnv<PausedReadStore>> {
    let mut env = paused_env(strata_node::coord::head_path(PARTITION).unwrap());
    Arc::get_mut(&mut env).unwrap().peer = peer;
    LivenessRenewer::new(SECOND, "zone-b", "127.0.0.1:1234", SECOND_STAMP)
        .unwrap()
        .renew(env.as_ref())
        .await
        .unwrap();
    env
}

async fn configured_owner(
    env: &RecoveryEnv<PausedReadStore>,
    replicas: impl IntoIterator<Item = &'static str>,
    queue: Arc<Mutex<JournalUploadQueue>>,
) -> PartitionOwner {
    let mut head = PartitionHead::initial(
        PARTITION,
        SECOND,
        replicas.into_iter().map(str::to_owned).collect(),
        1,
    )
    .unwrap();
    head.generation = GENERATION;
    let token = create_head(&env.store, &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    PartitionOwner::new(SECOND, head, token, replica)
        .unwrap()
        .with_shared_a5_archive(queue)
        .await
        .unwrap()
}

async fn wait_for_barrier_queue(
    queue: &Mutex<JournalUploadQueue>,
    barrier: LogPosition,
    attempt: impl Future<Output = Result<LogPosition, ReplError>>,
) {
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            result = attempt => panic!("activation finished before queuing the barrier: {result:?}"),
            () = wait_for_queued_position(queue, barrier) => {}
        }
    })
    .await
    .unwrap();
}

async fn assert_shared_activation(
    env: &RecoveryEnv<PausedReadStore>,
    owner: &mut PartitionOwner,
    barrier: LogPosition,
) {
    let (shared, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(shared.a5_archive_mode(), A5ArchiveMode::Shared);
    assert_eq!(shared.owner_node_epoch, SECOND_STAMP);
    assert_eq!(
        shared.owner_history[&shared.epoch.0].last_position,
        Some(barrier)
    );
    assert_eq!(owner.read_index(env).await.unwrap(), barrier);
}
