use strata_node::archive::{ArchiveProgress, CatalogBuilder, SegmentBuilder, SegmentHeader};

use super::*;

#[tokio::test]
async fn replacement_reuses_unpublished_slot_from_the_acknowledged_cursor() {
    recover_cancelled_write(1).await;
}

#[tokio::test]
async fn replacement_reuses_unpublished_slot_from_the_landed_cursor() {
    recover_cancelled_write(2).await;
}

#[tokio::test]
async fn resumed_queue_blocks_submissions_until_the_owner_reconstructs_coverage() {
    let (env, mut events) = full_env(Behavior::Normal);
    let (owner, worker) = with_uploader(&env, initial_owner(&env).await).await;
    let activation = start_activation(&env, owner);
    land_slot(&env, &mut events, 1).await;
    let (owner, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(1));

    let write = start_write(&env, owner);
    land_slot(&env, &mut events, 2).await;
    let (owner, result) = bounded(write).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);
    assert_eq!(watermark(owner.head()), Some(LogPosition(2)));
    let replica = Arc::clone(owner.local_replica());
    drop(owner);
    bounded(worker).await.unwrap();

    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    let (handle, uploader) = SegmentUploader::resume(Arc::clone(&env), config(1), None)
        .await
        .unwrap();
    let start = point(1, Epoch(1));
    let (queue, worker) = run_queue(handle, uploader, start);
    let applied = prefix(&head, LogPosition(2));
    let committed = ArchiveJournal::committed(&applied);
    let log = env.log_device().unwrap();
    {
        let mut queue = queue.lock().await;
        assert!(matches!(
            queue.queue_batch(log, &replica, &committed).await,
            Err(JournalUploadError::UnverifiedStart(after)) if after == start
        ));
        let staged = ArchiveJournal::staged(&head, start.position, point(2, Epoch(1))).unwrap();
        assert!(matches!(
            queue.queue_staged(log, &replica, &staged).await,
            Err(JournalUploadError::UnverifiedStart(after)) if after == start
        ));
        assert_eq!(queue.queued(), start);
    }

    let mut owner = PartitionOwner::new(head.owner.clone(), head, token, Arc::clone(&replica))
        .unwrap()
        .with_staged_archive(Arc::clone(&queue))
        .await
        .unwrap();
    assert_eq!(
        bounded(owner.recover_and_activate(&*env)).await.unwrap(),
        LogPosition(2)
    );
    {
        let mut queue = queue.lock().await;
        assert_eq!(queue.queued(), point(2, Epoch(1)));
        assert!(!queue.queue_batch(log, &replica, &committed).await.unwrap());
    }
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 2);

    let write = start_write(&env, owner);
    land_slot(&env, &mut events, 3).await;
    let (owner, result) = bounded(write).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(3)]);
    assert_sequential_replay(&env, 3, 3).await;
    drop(owner);
    drop(queue);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn replacement_rejects_a_cursor_from_a_different_epoch_at_the_target() {
    let (env, mut events) = full_env(Behavior::Normal);
    leave_unpublished_slot(&env, &mut events).await;
    let (mut owner, worker) = resume_owner(&env, point(2, Epoch(2))).await;
    let result = bounded(owner.recover_and_activate(&*env)).await;
    assert!(matches!(
        result,
        Err(ReplError::QuorumFailed {
            position: LogPosition(2),
            ..
        })
    ));
    assert_eq!(watermark(owner.head()), Some(LogPosition(1)));
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn replacement_uploads_only_the_suffix_missing_from_the_physical_prefix() {
    let (env, mut events) = full_env(Behavior::Normal);
    leave_unpublished_slot(&env, &mut events).await;
    env.log_device()
        .unwrap()
        .append(None, &[entry(point(3, Epoch(1)), &data())])
        .await
        .unwrap();

    let (owner, worker) = resume_owner(&env, point(1, Epoch(1))).await;
    let activation = start_activation(&env, owner);
    land_slot(&env, &mut events, 3).await;
    let (owner, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(3));
    assert_eq!(watermark(owner.head()), Some(LogPosition(3)));
    assert_sequential_replay(&env, 3, 3).await;
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn replacement_rejects_a_landed_frame_with_different_journal_bytes() {
    let (env, mut events) = full_env(Behavior::Normal);
    leave_unpublished_slot(&env, &mut events).await;
    let mut changed = DocLogRecord::decode(&mutation()).unwrap();
    changed.request_fingerprint += 1;
    let record = LogRecord::Data {
        payload: changed.encode().unwrap(),
    };
    // Change the local test journal while leaving slot 2 structurally valid.
    env.log_device()
        .unwrap()
        .append(Some(LogPosition(1)), &[entry(point(2, Epoch(1)), &record)])
        .await
        .unwrap();

    let (mut owner, worker) = resume_owner(&env, point(2, Epoch(1))).await;
    let result = bounded(owner.recover_and_activate(&*env)).await;
    assert!(matches!(
        result,
        Err(ReplError::QuorumFailed {
            position: LogPosition(2),
            ..
        })
    ));
    assert_eq!(watermark(owner.head()), Some(LogPosition(1)));
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 2);
    assert!(matches!(
        owner.read_index(&*env).await,
        Err(ReplError::EpochNotActivated { .. })
    ));
    drop(owner);
    bounded(worker).await.unwrap();
}

async fn recover_cancelled_write(cursor: u64) {
    let (env, mut events) = full_env(Behavior::Normal);
    leave_unpublished_slot(&env, &mut events).await;
    let (mut owner, worker) = resume_owner(&env, point(cursor, Epoch(1))).await;
    assert_eq!(
        bounded(owner.recover_and_activate(&*env)).await.unwrap(),
        LogPosition(2)
    );
    assert_eq!(watermark(owner.head()), Some(LogPosition(2)));
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 2);

    let write = start_write(&env, owner);
    land_slot(&env, &mut events, 3).await;
    let (owner, result) = bounded(write).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(3)]);
    assert_sequential_replay(&env, 3, 3).await;
    drop(owner);
    bounded(worker).await.unwrap();
}

async fn resume_owner(env: &Arc<TestEnv>, cursor: LogPoint) -> (PartitionOwner, JoinHandle<()>) {
    resumed_owner(env, cursor, 2).await
}

async fn resumed_owner(
    env: &Arc<TestEnv>,
    cursor: LogPoint,
    last_sequence: u64,
) -> (PartitionOwner, JoinHandle<()>) {
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    let (handle, uploader) = SegmentUploader::resume(Arc::clone(env), config(1), None)
        .await
        .unwrap();
    assert_eq!(uploader.subscribe_landed().borrow().sequence, last_sequence);
    let (queue, worker) = run_queue(handle, uploader, cursor);
    let owner = open_owner(env, head, token)
        .await
        .with_staged_archive(queue)
        .await
        .unwrap();
    (owner, worker)
}

async fn leave_unpublished_slot(env: &Arc<TestEnv>, events: &mut mpsc::UnboundedReceiver<Event>) {
    let (owner, worker) = with_uploader(env, initial_owner(env).await).await;
    let activation = start_activation(env, owner);
    land_slot(env, events, 1).await;
    let (owner, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(1));

    env.store.hold_next_head_cas.store(true, Ordering::SeqCst);
    let write = start_write(env, owner);
    land_slot(env, events, 2).await;
    bounded(env.store.head_cas_entered.notified()).await;
    write.abort();
    assert!(bounded(write).await.is_err_and(|err| err.is_cancelled()));
    bounded(worker).await.unwrap();
}

async fn land_slot(env: &TestEnv, events: &mut mpsc::UnboundedReceiver<Event>, sequence: u64) {
    emit_flush(env).await;
    assert_eq!(next_event(events).await, Event::Create(slot(sequence)));
    assert_eq!(next_event(events).await, Event::Land(slot(sequence)));
}

async fn assert_sequential_replay(env: &TestEnv, last_slot: u64, last_position: u64) {
    let config = config(1);
    let mut reader = ArchiveReader::open(
        &env.store.inner,
        PARTITION,
        config.retention_class,
        &config.node_id,
        config.node_epoch,
    )
    .await
    .unwrap();
    let mut builder = CatalogBuilder::new(
        config.generation,
        &config.node_id,
        config.node_epoch,
        60_000,
    )
    .unwrap();
    for _ in 1..=last_slot {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("expected a published segment")
        };
        builder.record_verified(&segment).unwrap();
    }
    let catalog = builder
        .finish(&ArchiveProgress::new(config.generation))
        .unwrap();
    let mut replay = CatalogReplay::open(
        &env.store.inner,
        PARTITION,
        config.retention_class,
        catalog.catalog(),
        point(1, Epoch(1)),
    )
    .await
    .unwrap();
    let mut recovered = Vec::new();
    loop {
        match replay.next().await.unwrap() {
            ReplayStep::Entry(entry) => recovered.push(entry.position),
            ReplayStep::SegmentEnd { .. } => {}
            ReplayStep::CatalogEnd => break,
            step => panic!("unexpected replay step: {step:?}"),
        }
    }
    assert_eq!(
        recovered,
        (2..=last_position).map(LogPosition).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn slow_resumed_slot_keeps_its_in_flight_read_across_owner_timeouts() {
    let (env, mut events) = full_env(Behavior::Normal);
    leave_unpublished_slot(&env, &mut events).await;
    let (owner, worker) = resume_owner(&env, point(1, Epoch(1))).await;
    env.store.hold_resume_reads.store(true, Ordering::SeqCst);

    let attempt = start_activation(&env, owner);
    bounded(env.store.resume_read_entered.notified()).await;
    env.clock.clock.advance(Duration::from_secs(2));
    let (mut owner, result) = bounded(attempt).await.unwrap();
    assert!(matches!(
        result,
        Err(ReplError::StagedArchiveTimeout {
            position: LogPosition(2)
        })
    ));
    assert_eq!(watermark(owner.head()), Some(LogPosition(1)));

    env.store.resume_read_release.add_permits(1);
    assert_eq!(
        bounded(owner.recover_and_activate(&*env)).await.unwrap(),
        LogPosition(2)
    );
    assert_eq!(env.store.resume_read_count.load(Ordering::SeqCst), 1);
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 2);
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn landed_activation_cursor_checks_the_copied_predecessor_payload() {
    let (env, _events) = full_env(Behavior::Normal);
    seed_interrupted_shrink(&env, 1).await;
    let mut changed = DocLogRecord::decode(&mutation()).unwrap();
    changed.request_fingerprint += 1;
    let mut local = journal();
    local[1] = entry(
        point(2, Epoch(1)),
        &LogRecord::Data {
            payload: changed.encode().unwrap(),
        },
    );
    env.log_device()
        .unwrap()
        .append(Some(LogPosition(1)), &local[1..3])
        .await
        .unwrap();

    let (mut owner, worker) = resumed_owner(&env, point(3, Epoch(2)), 2).await;
    let result = bounded(owner.recover_and_activate(&*env)).await;
    assert!(matches!(result, Err(ReplError::QuorumFailed { reason, .. })
        if reason.contains("LogPosition(2) disagrees")));
    let (head, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert!(!head.activated);
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn resumed_shrink_reuses_applied_predecessor_frames_beyond_the_cursor() {
    let (env, _events) = full_env(Behavior::Normal);
    seed_interrupted_shrink(&env, 2).await;
    let (mut owner, worker) = resumed_owner(&env, point(1, Epoch(1)), 2).await;
    assert_eq!(
        bounded(owner.recover_and_activate(&*env)).await.unwrap(),
        LogPosition(3)
    );
    assert_eq!(watermark(owner.head()), Some(LogPosition(3)));
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 0);
    assert_sequential_replay(&env, 2, 3).await;
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn resumed_shrink_reemits_an_unpublished_predecessor_suffix() {
    let (env, mut events) = full_env(Behavior::Normal);
    leave_unpublished_slot(&env, &mut events).await;
    seed_regrow_then_shrink(&env).await;

    let (owner, worker) = resumed_owner(&env, point(2, Epoch(1)), 2).await;
    let activation = start_activation(&env, owner);
    land_slot(&env, &mut events, 3).await;
    let (owner, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(4));
    assert_eq!(
        owner.head().owner_history[&1].last_position,
        Some(LogPosition(1))
    );
    assert_eq!(watermark(owner.head()), Some(LogPosition(4)));
    assert_sequential_replay(&env, 3, 4).await;
    drop(owner);
    bounded(worker).await.unwrap();
}

async fn seed_interrupted_shrink(env: &TestEnv, applied: u64) {
    let cfg = config(1);
    let log = env.log_device().unwrap();
    let mut rf2 = initial_head(BTreeSet::from([cfg.node_id.clone(), "node-b".into()]));
    rf2.owner_node_epoch = cfg.node_epoch;
    rf2.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), &cfg.node_id, cfg.node_epoch),
    );
    let rf2 = rf2.next_activate_at(2, Some(LogPosition(1))).unwrap();
    let pending = rf2.next_shrink_degraded(&cfg.node_id, 3).unwrap();
    let journal_entries = journal();
    log.append(None, &journal_entries[..2]).await.unwrap();
    let replica = ReplicaState::open(PARTITION, log).await.unwrap();
    replica.fence_epoch(log, Epoch(1)).await.unwrap();
    replica.advance_commit_index(LogPosition(applied)).await;
    let prefix = prefix(&rf2, LogPosition(applied));
    let frames = ArchiveJournal::committed(&prefix)
        .read(log, &replica, LogPoint::default())
        .await
        .unwrap();
    seed_slot(env, 1, Epoch(1), frames).await;

    replica
        .append_as_owner(
            log,
            PARTITION,
            Epoch(2),
            point(2, Epoch(1)),
            &journal_entries[2..3],
        )
        .await
        .unwrap();
    let source = ArchiveJournal::staged(&pending, LogPosition(3), point(3, Epoch(2))).unwrap();
    let frames = source
        .read(log, &replica, point(applied, Epoch(1)))
        .await
        .unwrap();
    seed_slot(env, 2, Epoch(2), frames).await;
    create_head(&env.store, &pending).await.unwrap();
}

async fn seed_slot(env: &TestEnv, sequence: u64, epoch: Epoch, frames: Vec<ArchiveJournalFrame>) {
    let mut segment = SegmentBuilder::new(SegmentHeader {
        sequence,
        node_epoch: config(1).node_epoch,
        created_at_ms: 1,
    })
    .unwrap();
    for frame in frames {
        segment.push(epoch, &frame.bytes).unwrap();
    }
    env.store
        .inner
        .put(&slot(sequence), segment.finish(), PutMode::Create)
        .await
        .unwrap();
}

async fn seed_regrow_then_shrink(env: &TestEnv) {
    let (head, mut token) = load_head(&env.store, PARTITION).await.unwrap();
    let learner = head.next_add_learner("node-b", 100).unwrap();
    let promoted = learner.next_promote_regrow("node-b", 101).unwrap();
    let regrown = promoted
        .next_activate_at(102, Some(LogPosition(3)))
        .unwrap();
    let shrink = regrown.next_shrink_degraded(&head.owner, 103).unwrap();
    for next in [learner, promoted, regrown, shrink] {
        let HeadCasOutcome::Committed {
            token: next_token, ..
        } = cas_update_head(&env.store, &token, &next).await.unwrap()
        else {
            panic!("expected reconfiguration to win");
        };
        token = next_token;
    }
    let regrow_barrier = entry(point(3, Epoch(2)), &LogRecord::Barrier { epoch: Epoch(2) });
    env.log_device()
        .unwrap()
        .append(None, &[regrow_barrier])
        .await
        .unwrap();
}
