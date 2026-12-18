use super::*;

#[tokio::test]
async fn planned_takeover_recovers_a_quorum_entry_archived_only_by_its_successor() {
    let mut env = stamped_env();
    env.node_id = "node-c";
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let mut first = initial_head();
    first.degraded = false;
    first.replicas.insert(SECOND.into());
    first.owner_history.get_mut(&1).unwrap().last_position = None;
    let token = create_head(&env.store, &first).await.unwrap();
    let first_seal = write_and_seal(&env.store, &first, &[barrier_frame(1, 1, 0)]).await;

    // The shrink survivor recovers quorum-committed position 2 before activating.
    let shrink = first
        .next_shrink_degraded_with_node_epoch(SECOND, SECOND_STAMP, 3)
        .unwrap();
    let HeadCasOutcome::Committed {
        head: shrink,
        token,
    } = cas_update_head(&env.store, &token, &shrink).await.unwrap()
    else {
        panic!("expected shrink");
    };
    let active = activate_a5(&shrink, 4, LogPosition(3));
    let HeadCasOutcome::Committed { head: active, .. } =
        cas_update_head(&env.store, &token, &active).await.unwrap()
    else {
        panic!("expected activation after quorum recovery");
    };
    let data = write_frame(2, 1, 1);
    let barrier = barrier_frame(3, 2, 1);
    let second_seal = write_and_seal(&env.store, &active, &[data.clone(), barrier.clone()]).await;

    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&first_seal, &second_seal])
        .await
        .unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let FailoverOutcome::BecameOwner {
        owner,
        barrier_pos: LogPosition(4),
        ..
    } = take_over_plan(&env, plan.for_takeover(Arc::clone(&replica)))
        .await
        .unwrap()
    else {
        panic!("expected takeover through the recovered position");
    };
    assert!(owner.head().activated);
    assert_eq!(replica.commit_index().await, LogPosition(4));
    assert_eq!(
        env.log.read(LogPosition(1), 4).await.unwrap(),
        log_entries(&[
            barrier_frame(1, 1, 0),
            data,
            barrier,
            barrier_frame(4, 3, 2),
        ])
    );
}

#[tokio::test]
async fn planned_restore_requires_a_gapless_prefix_with_only_recorded_barriers() {
    for abandoned_barrier in [false, true] {
        let store = MemoryObjectStore::default();
        let first = initial_head();
        let token = create_head(&store, &first).await.unwrap();
        let first_seal = write_and_seal(&store, &first, &[barrier_frame(1, 1, 0)]).await;
        let (abandoned, token) = claim(&store, &first, &token, SECOND, SECOND_STAMP).await;
        let (third, token) = claim(&store, &abandoned, &token, "node-c", SECOND_STAMP + 1).await;
        let active = activate_a5(&third, third.revision + 1, LogPosition(3));
        let HeadCasOutcome::Committed {
            head: active,
            token,
        } = cas_update_head(&store, &token, &active).await.unwrap()
        else {
            panic!("expected recorded activation");
        };
        let mut frames = Vec::new();
        if abandoned_barrier {
            frames.push(barrier_frame(2, 2, 1));
        }
        frames.push(barrier_frame(3, 3, 1));
        let third_seal = write_and_seal(&store, &active, &frames).await;
        claim(&store, &active, &token, "node-d", SECOND_STAMP + 2).await;

        let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
        let plan =
            plan_sealed_recovery(&snapshot, LogPoint::default(), &[&first_seal, &third_seal])
                .await
                .unwrap();
        let log = MemoryLogDevice::default();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        let result = restore_fenced_journal(
            &snapshot,
            plan.sources(),
            &replica,
            &log,
            LogPoint::default(),
        )
        .await;
        if abandoned_barrier {
            assert!(matches!(
                result,
                Err(FencedRestoreError::Replay(FencedReplayError::Replay(
                    strata_node::archive::ReplayError::JournalChain(LogPosition(2))
                )))
            ));
        } else {
            assert!(matches!(
                result,
                Err(FencedRestoreError::IncompleteRange {
                    required: LogPosition(2),
                    actual: LogPosition(1),
                })
            ));
        }
        assert_empty_journal(&log).await;
    }
}

#[tokio::test]
async fn sealed_recovery_checks_retired_uploads_committed_by_ordinary_activation() {
    let mut env = stamped_env();
    let head = initial_head();
    assert_eq!(head.owner_history[&1].last_position, Some(LogPosition(1)));
    create_head(&env.store, &head).await.unwrap();
    let initial_barrier = barrier_frame(1, 1, 0);
    put_upload(
        &env.store,
        Epoch(1),
        log_entries(&[initial_barrier.clone(), write_frame(2, 1, 1)]),
    )
    .await;
    let first = write_and_seal(&env.store, &head, &[initial_barrier, conflicting_write()]).await;
    let FailoverOutcome::BecameOwner {
        owner,
        barrier_pos: LogPosition(3),
        ..
    } = ordinary_takeover(&env).await.unwrap()
    else {
        panic!("expected ordinary epoch 2 activation");
    };
    let barrier_upload =
        degraded_segment_path(PARTITION, Epoch(2), LogPosition(3), LogPosition(3)).unwrap();
    assert!(env.store.get(&barrier_upload, None).await.is_ok());
    let second = write_and_seal(&env.store, owner.head(), &[barrier_frame(3, 2, 1)]).await;
    let before = load_head(&env.store, PARTITION).await.unwrap();

    env.node_id = "node-c";
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    env.log = MemoryLogDevice::default();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        take_over(&env, replica, &successor_sources(&first, &second)).await,
        Err(FencedRestoreError::DegradedCoverage(LogPoint {
            position: LogPosition(2),
            epoch: Epoch(1)
        }))
    ));
    assert_eq!(env.log.read(LogPosition(1), 1).await.unwrap(), []);
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), before);
}

pub(in super::super) fn conflicting_write() -> Bytes {
    let payload = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 42,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: Bytes::from_static(b"other-key"),
        }],
    }
    .encode()
    .unwrap();
    frame(2, 1, 1, StleKind::Write, 42, &LogRecord::Data { payload })
}

#[tokio::test]
async fn sealed_recovery_rejects_conflicts_at_and_before_a_stream_boundary() {
    for planned in [false, true] {
        check_stream_overlap(2, planned, false).await;
        check_stream_overlap(3, planned, false).await;
    }
    check_stream_overlap(3, true, true).await;
}

async fn check_stream_overlap(boundary: u64, planned: bool, copy_after_barrier: bool) {
    let mut env = stamped_env();
    let mut head = acknowledged_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(boundary));
    create_head(&env.store, &head).await.unwrap();
    let mut frames = vec![barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    if boundary == 3 {
        frames.push(write_frame(3, 1, 1));
    }
    let first = write_and_seal(&env.store, &head, &frames).await;
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let FailoverOutcome::BecameOwner { owner, .. } =
        take_over(&env, replica, &first_source(&first))
            .await
            .unwrap()
    else {
        panic!("expected epoch 2 activation");
    };
    let conflicting = conflicting_write();
    assert_eq!(
        stle_to_log_entry(&frames[1]).unwrap().0,
        stle_to_log_entry(&conflicting).unwrap().0
    );
    let mut successor_frames = frames[1..].to_vec();
    successor_frames[0] = conflicting;
    successor_frames.push(barrier_frame(boundary + 1, 2, 1));
    if copy_after_barrier {
        successor_frames.rotate_right(1);
    }
    let second = write_and_seal(&env.store, owner.head(), &successor_frames).await;
    let upload = degraded_segment_path(
        PARTITION,
        Epoch(2),
        LogPosition(1),
        LogPosition(boundary + 1),
    )
    .unwrap();
    env.store.delete(&upload).await.unwrap();

    env.node_id = "node-c";
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    env.log = MemoryLogDevice::default();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let before = load_head(&env.store, PARTITION).await.unwrap();
    let outcome = if planned {
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&first, &second])
            .await
            .unwrap();
        take_over_plan(&env, plan.for_takeover(replica)).await
    } else {
        take_over(&env, replica, &successor_sources(&first, &second)).await
    };
    assert!(matches!(
        outcome,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            strata_node::archive::ReplayError::JournalChain(LogPosition(2))
        )))
    ));
    assert_eq!(env.log.read(LogPosition(1), 1).await.unwrap(), []);
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), before);
}

#[tokio::test]
async fn a_late_retired_upload_does_not_raise_the_ordinary_or_sealed_fence() {
    check_retired_upload(false).await;
    check_retired_upload(true).await;
}

async fn check_retired_upload(expire_activation_upload: bool) {
    let mut env = stamped_env();
    let head = acknowledged_head();
    create_head(&env.store, &head).await.unwrap();
    let first = write_and_seal(
        &env.store,
        &head,
        &[barrier_frame(1, 1, 0), write_frame(2, 1, 1)],
    )
    .await;
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let FailoverOutcome::BecameOwner { owner, .. } =
        take_over(&env, replica, &first_source(&first))
            .await
            .unwrap()
    else {
        panic!("expected epoch 2 activation");
    };
    let second_frame = barrier_frame(3, 2, 1);
    let second = write_and_seal(&env.store, owner.head(), &[second_frame]).await;
    put_upload(
        &env.store,
        Epoch(1),
        log_entries(&[
            barrier_frame(1, 1, 0),
            write_frame(2, 1, 1),
            write_frame(3, 1, 1),
            write_frame(4, 1, 1),
        ]),
    )
    .await;

    env.node_id = "node-c";
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    env.log = MemoryLogDevice::default();
    if !expire_activation_upload {
        assert!(matches!(
            ordinary_takeover(&env).await.unwrap(),
            FailoverOutcome::BecameOwner { barrier_pos: LogPosition(4), archive_fence: Some(fence), .. }
                if fence.next_seq == 4
        ));
        return;
    }

    let upload =
        degraded_segment_path(PARTITION, Epoch(2), LogPosition(1), LogPosition(3)).unwrap();
    env.store.delete(&upload).await.unwrap();
    let sources = successor_sources(&first, &second);
    assert!(matches!(
        ordinary_takeover(&env).await,
        Err(ReplError::Coord(CoordError::InvalidTransition(reason)))
            if reason.contains("pending A5 archive watermark")
    ));
    let (ordinary, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert!(!ordinary.activated);
    assert!(!ordinary.sealed_recovery_required);
    assert_eq!(ordinary.archive_fence.as_ref().unwrap().next_seq, 4);

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let FailoverOutcome::AlreadyOwner {
        owner,
        commit_index,
    } = take_over(&env, replica, &sources).await.unwrap()
    else {
        panic!("expected activation of the converted claim");
    };
    assert_eq!(owner.head().epoch, ordinary.epoch);
    assert_eq!(owner.head().revision, ordinary.revision + 2);
    assert_eq!(commit_index, LogPosition(4));
    assert_eq!(
        env.log.read(LogPosition(4), 1).await.unwrap(),
        log_entries(&[barrier_frame(4, 3, 2)])
    );
}

fn successor_sources<'a>(
    first: &'a ArchiveFenceCursor<'a, MemoryObjectStore>,
    second: &'a ArchiveFenceCursor<'a, MemoryObjectStore>,
) -> [FencedRecoverySource<'a, MemoryObjectStore>; 2] {
    let [first_source] = first_source(first);
    [
        first_source,
        FencedRecoverySource::new(
            second,
            CLASS,
            ArchiveIncarnation {
                node_id: SECOND.into(),
                node_epoch: SECOND_STAMP,
            },
            None,
        ),
    ]
}
