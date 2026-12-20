use super::*;

#[tokio::test]
async fn legacy_activation_cannot_adopt_a_staged_winner_without_an_uploader() {
    let (env, mut events) = full_env(Behavior::Normal);
    let legacy = initial_owner(&env).await;

    env.store.hold_next_head_cas.store(true, Ordering::SeqCst);
    let competing = start_activation(&env, legacy);
    bounded(env.store.head_cas_entered.notified()).await;
    // Open the winner on the durable barrier the losing attempt already appended.
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    let (staged, worker) = with_uploader(&env, open_owner(&env, head, token).await).await;
    let activate = start_activation(&env, staged);
    land_slot(&env, &mut events, 1).await;
    let (staged, result) = bounded(activate).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(1));
    let write = start_write(&env, staged);
    land_slot(&env, &mut events, 2).await;
    let (staged, result) = bounded(write).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);

    env.store.head_cas_release.add_permits(1);
    let (mut legacy, rejected) = bounded(competing).await.unwrap();
    assert!(matches!(
        rejected,
        Err(ReplError::StagedArchiveRequired { epoch: Epoch(1) })
    ));
    assert!(!legacy.is_ready());
    assert!(matches!(
        legacy.read_index(env.as_ref()).await,
        Err(ReplError::EpochNotActivated { epoch: Epoch(1) })
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap().0,
        *staged.head()
    );
    drop(staged);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_activation_preserves_transient_authority_read_errors() {
    for path in [
        format!("partitions/{PARTITION}/head"),
        format!("partitions/{PARTITION}/fences"),
        format!("partitions/{PARTITION}/fences/node-a-e{:020}-s{:020}", 1, 1),
    ] {
        let (env, mut events) = full_env(Behavior::Normal);
        let (owner, worker) = with_uploader(&env, initial_owner(&env).await).await;
        let fence = ObjectPath::parse(format!(
            "partitions/{PARTITION}/fences/node-a-e{:020}-s{:020}",
            1, 1,
        ))
        .unwrap();
        env.store
            .put(
                &fence,
                Bytes::from_static(br#"{"survivor_node":"node-a","epoch":1}"#),
                PutMode::Create,
            )
            .await
            .unwrap();
        env.store.hold_next_legacy_put.store(true, Ordering::SeqCst);
        let activation = start_activation(&env, owner);
        land_slot(&env, &mut events, 1).await;
        bounded(env.store.legacy_put_entered.notified()).await;
        *env.store.unavailable_read.lock().unwrap() = Some(ObjectPath::parse(&path).unwrap());
        env.store.legacy_put_release.add_permits(1);

        let (mut owner, result) = bounded(activation).await.unwrap();
        assert!(
            matches!(result, Err(ReplError::Store(StoreError::Unavailable(_)))),
            "{path}: {result:?}"
        );
        assert!(!load_head(&env.store, PARTITION).await.unwrap().0.activated);
        assert_eq!(
            bounded(owner.recover_and_activate(env.as_ref()))
                .await
                .unwrap(),
            LogPosition(1)
        );
        assert_eq!(watermark(owner.head()), Some(LogPosition(1)));
        assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
        drop(owner);
        bounded(worker).await.unwrap();
    }
}

async fn competing_owner(
    env: &Arc<TestEnv>,
    owner: PartitionOwner,
) -> (PartitionOwner, PartitionOwner, JoinHandle<()>) {
    let (handle, uploader) = SegmentUploader::new(Arc::clone(env), config(1)).unwrap();
    let (queue, worker) = run_queue(handle, uploader, LogPoint::default());
    let other = PartitionOwner::new(
        owner.head().owner.clone(),
        owner.head().clone(),
        owner.head_token().clone(),
        Arc::clone(owner.local_replica()),
    )
    .unwrap();
    (
        owner.with_staged_archive(Arc::clone(&queue)).await.unwrap(),
        other.with_staged_archive(queue).await.unwrap(),
        worker,
    )
}

#[tokio::test]
async fn staged_reads_reject_a_stale_watermark() {
    for with_shrink in [false, true] {
        let (env, mut events) = full_env(Behavior::Normal);
        let (owner, mut stale, worker) = competing_owner(&env, initial_owner(&env).await).await;
        let activation = start_activation(&env, owner);
        land_slot(&env, &mut events, 1).await;
        let (owner, result) = bounded(activation).await.unwrap();
        assert_eq!(result.unwrap(), LogPosition(1));
        assert_eq!(
            stale.recover_and_activate(&*env).await.unwrap(),
            LogPosition(1)
        );

        let write = start_write(&env, owner);
        land_slot(&env, &mut events, 2).await;
        let (owner, result) = bounded(write).await.unwrap();
        assert_eq!(result.unwrap(), [LogPosition(2)]);

        let result = if with_shrink {
            stale
                .read_index_with_shrink(&*env, &ReconfigPolicy::default())
                .await
        } else {
            stale.read_index(&*env).await
        };
        assert!(matches!(result, Err(ReplError::EpochNotActivated { .. })));
        assert_eq!(
            stale.recover_and_activate(&*env).await.unwrap(),
            LogPosition(2)
        );
        drop((owner, stale));
        bounded(worker).await.unwrap();
    }
}

#[tokio::test]
async fn restart_stays_unready_when_post_upload_check_observes_a_newer_watermark() {
    let (env, mut events) = full_env(Behavior::Normal);
    let (owner, restarting, worker) = competing_owner(&env, initial_owner(&env).await).await;
    let activation = start_activation(&env, owner);
    land_slot(&env, &mut events, 1).await;
    let (owner, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(1));

    env.store.hold_next_legacy_put.store(true, Ordering::SeqCst);
    let restart = start_activation(&env, restarting);
    bounded(env.store.legacy_put_entered.notified()).await;
    let write = start_write(&env, owner);
    land_slot(&env, &mut events, 2).await;
    let (owner, result) = bounded(write).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);

    env.store.legacy_put_release.add_permits(1);
    let (mut restarting, result) = bounded(restart).await.unwrap();
    assert!(matches!(
        result,
        Err(ReplError::QuorumFailed {
            position: LogPosition(1),
            ..
        })
    ));
    assert_eq!(restarting.head_token(), owner.head_token());
    assert!(matches!(
        restarting.read_index(&*env).await,
        Err(ReplError::EpochNotActivated { .. })
    ));
    assert_eq!(
        restarting.recover_and_activate(&*env).await.unwrap(),
        LogPosition(2)
    );
    drop((owner, restarting));
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn older_staged_retry_preserves_the_newer_a5_watermark() {
    let (env, mut events) = full_env(Behavior::Normal);
    let (owner, mut other, worker) = competing_owner(&env, initial_owner(&env).await).await;
    let activation = start_activation(&env, owner);
    land_slot(&env, &mut events, 1).await;
    let (owner, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(1));

    env.store.hold_next_head_cas.store(true, Ordering::SeqCst);
    let older = start_write(&env, owner);
    land_slot(&env, &mut events, 2).await;
    bounded(env.store.head_cas_entered.notified()).await;
    assert_eq!(
        bounded(other.recover_and_activate(env.as_ref()))
            .await
            .unwrap(),
        LogPosition(2)
    );
    let newer = start_write(&env, other);
    land_slot(&env, &mut events, 3).await;
    let (other, result) = bounded(newer).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(3)]);

    env.store.head_cas_release.add_permits(1);
    let (mut older, result) = bounded(older).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(watermark(&head), Some(LogPosition(3)));
    assert_eq!(&token, other.head_token());
    let mut regressed = head;
    regressed.revision += 1;
    regressed.write_nonce += 1;
    regressed.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    assert!(matches!(
        cas_update_head(&env.store, &token, &regressed).await,
        Err(strata_node::coord::CoordError::InvalidTransition(_))
    ));
    assert!(matches!(
        older.read_index(env.as_ref()).await,
        Err(ReplError::EpochNotActivated { .. })
    ));
    assert_eq!(
        bounded(older.recover_and_activate(env.as_ref()))
            .await
            .unwrap(),
        LogPosition(3)
    );
    drop((older, other));
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn losing_staged_activation_rehydrates_through_winning_watermark() {
    let (env, mut events) = full_env(Behavior::Normal);
    let (owner, mut other, worker) = competing_owner(&env, initial_owner(&env).await).await;
    env.store.hold_next_head_cas.store(true, Ordering::SeqCst);
    let losing = start_activation(&env, owner);
    land_slot(&env, &mut events, 1).await;
    bounded(env.store.head_cas_entered.notified()).await;

    assert_eq!(
        bounded(other.recover_and_activate(env.as_ref()))
            .await
            .unwrap(),
        LogPosition(1)
    );
    let winner = start_write(&env, other);
    land_slot(&env, &mut events, 2).await;
    let (winner, result) = bounded(winner).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);

    env.store.head_cas_release.add_permits(1);
    let (mut losing, result) = bounded(losing).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(2));
    assert_eq!(
        losing.read_index(env.as_ref()).await.unwrap(),
        LogPosition(2)
    );
    assert_eq!(losing.head_token(), winner.head_token());
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 2);
    drop((losing, winner));
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn losing_staged_activation_stays_unready_without_the_winning_journal() {
    let (env, mut events) = full_env(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let (queue, worker) = run_queue(handle, uploader, LogPoint::default());
    let owner = initial_owner(&env)
        .await
        .with_staged_archive(Arc::clone(&queue))
        .await
        .unwrap();
    env.store.hold_next_head_cas.store(true, Ordering::SeqCst);
    let losing = start_activation(&env, owner);
    land_slot(&env, &mut events, 1).await;
    bounded(env.store.head_cas_entered.notified()).await;

    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    let mut winner = open_owner(&env, head, token)
        .await
        .with_staged_archive(queue)
        .await
        .unwrap();
    assert_eq!(
        bounded(winner.recover_and_activate(env.as_ref()))
            .await
            .unwrap(),
        LogPosition(1)
    );
    let winner = start_write(&env, winner);
    land_slot(&env, &mut events, 2).await;
    let (winner, result) = bounded(winner).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);

    env.store.head_cas_release.add_permits(1);
    let (mut losing, result) = bounded(losing).await.unwrap();
    assert!(matches!(result, Err(ReplError::InvalidRequest(_))));
    assert_eq!(losing.head_token(), winner.head_token());
    assert!(matches!(
        losing.read_index(env.as_ref()).await,
        Err(ReplError::EpochNotActivated { .. })
    ));
    drop((losing, winner));
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_activation_cannot_publish_after_a_retention_class_change() {
    retention_change_during_activation(false).await;
}

#[tokio::test]
async fn staged_activation_refreshes_retention_after_receipt_timeout() {
    retention_change_during_activation(true).await;
}

async fn retention_change_during_activation(timeout: bool) {
    let (env, mut events) = full_env(Behavior::HoldFirstResponse);
    let (owner, worker) = with_uploader(&env, initial_owner(&env).await).await;
    let activation = start_activation(&env, owner);
    emit_flush(&env).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    let (mut pending, token) = load_head(&env.store, PARTITION).await.unwrap();
    pending.revision += 1;
    pending.write_nonce += 1;
    pending.retention_class = RetentionClass::Archive;
    assert!(matches!(
        cas_update_head(&env.store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    if timeout {
        env.clock.clock.advance(Duration::from_secs(2));
    } else {
        env.store.first_gate.add_permits(1);
    }

    let (owner, result) = bounded(activation).await.unwrap();
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(head, pending);
    if timeout {
        assert!(matches!(
            result,
            Err(ReplError::StagedArchiveTimeout {
                position: LogPosition(1)
            })
        ));
        assert_eq!(owner.head().retention_class, RetentionClass::Standard);
        env.store.first_gate.add_permits(1);
    } else {
        assert!(matches!(
            result,
            Err(ReplError::QuorumFailed {
                position: LogPosition(1),
                ..
            })
        ));
        assert_eq!(owner.head(), &head);
        assert_eq!(owner.head_token(), &token);
    }

    recover_after_retention_change(&env, &mut events, owner, worker).await;
}

async fn recover_after_retention_change(
    env: &Arc<TestEnv>,
    events: &mut mpsc::UnboundedReceiver<Event>,
    owner: PartitionOwner,
    worker: JoinHandle<()>,
) {
    let mut config = config(1);
    config.retention_class = RetentionClass::Archive;
    let archived_slot = segment_path(
        config.generation,
        config.retention_class,
        &config.node_id,
        config.node_epoch,
        1,
    )
    .unwrap();
    let (owner, retry_worker) = with_uploader_from(env, owner, config, LogPoint::default()).await;
    bounded(worker).await.unwrap();
    let activation = start_activation(env, owner);
    emit_flush(env).await;
    assert_eq!(
        next_event(events).await,
        Event::Create(archived_slot.clone())
    );
    assert_eq!(next_event(events).await, Event::Land(archived_slot));
    let (owner, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(1));
    assert_eq!(watermark(owner.head()), Some(LogPosition(1)));
    assert_eq!(owner.head().retention_class, RetentionClass::Archive);
    drop(owner);
    bounded(retry_worker).await.unwrap();
}
