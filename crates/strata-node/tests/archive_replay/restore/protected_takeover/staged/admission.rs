use strata_node::coord::liveness_path;

use super::*;

#[tokio::test]
async fn mismatched_staged_stream_cannot_fence_the_previous_owner() {
    let env = Arc::new(booted_env());
    let head = initial_head();
    let token = create_head(&env.store, &head).await.unwrap();
    write_initial_archive_slot(&env.store, &head, &[barrier_frame(1, 1, 0)]).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let (queue, _receipts, _uploader) = queue(&env, SECOND_STAMP + 1);
    let request = request(&env, &snapshot, Duration::ZERO).await;
    assert!(matches!(
        staged_takeover(&*env, request, queue).await,
        Err(ProtectedTakeoverError::StagedArchive(
            JournalUploadError::StreamMismatch
        ))
    ));
    assert_unfenced(&env, head, token).await;
}

#[tokio::test]
async fn matching_stream_in_another_store_cannot_fence_the_previous_owner() {
    let env = Arc::new(booted_env());
    let (head, token) = seed_predecessor(&env.store).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let foreign = Arc::new(booted_env());
    let (queue, _receipts, _uploader) = queue(&foreign, SECOND_STAMP);
    let request = request(&env, &snapshot, Duration::ZERO).await;
    assert!(matches!(
        staged_takeover(&*env, request, queue).await,
        Err(ProtectedTakeoverError::StagedArchive(
            JournalUploadError::StoreMismatch
        ))
    ));
    assert_unfenced(&env, head, token).await;
}

#[tokio::test]
async fn retired_or_superseded_staged_boot_cannot_fence_the_previous_owner() {
    for retired in [true, false] {
        let env = Arc::new(booted_env());
        let (head, token) = seed_predecessor(&env.store).await;
        if retired {
            let retirement =
                serde_json::json!({"node_id": SECOND, "retired_through": SECOND_STAMP});
            env.store
                .put(
                    &liveness_path(SECOND).unwrap(),
                    Bytes::from(retirement.to_string()),
                    PutMode::Create,
                )
                .await
                .unwrap();
        } else {
            LivenessRenewer::new(SECOND, "zone-b", "127.0.0.1:1234", SECOND_STAMP + 1)
                .unwrap()
                .renew(&*env)
                .await
                .unwrap();
        }
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let (queue, _receipts, _uploader) = queue(&env, SECOND_STAMP);
        let request = request(&env, &snapshot, Duration::ZERO).await;
        assert!(matches!(
            staged_takeover(&*env, request, queue).await,
            Err(ProtectedTakeoverError::SupersededBoot { node_id, boot: SECOND_STAMP })
                if node_id == SECOND
        ));
        assert_unfenced(&env, head, token).await;
    }
}

#[tokio::test]
async fn closing_staged_admission_during_stagger_leaves_the_previous_owner_unfenced() {
    for close_uploader in [true, false] {
        let env = Arc::new(booted_env());
        let (head, token) = seed_predecessor(&env.store).await;
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);
        let request = request(&env, &snapshot, Duration::from_millis(500)).await;
        let mut attempt = Box::pin(staged_takeover(&*env, request, queue));
        poll_fn(|cx| {
            assert!(attempt.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        let _remaining = close_component(close_uploader, receipts, uploader);
        env.clock().advance(Duration::from_secs(2));
        assert_admission_closed(attempt).await;
        assert_unfenced(&env, head, token).await;
    }
}

pub(super) async fn assert_admission_closed(
    attempt: impl Future<Output = Result<FailoverOutcome, ProtectedTakeoverError>>,
) {
    assert!(matches!(
        tokio::time::timeout(LIMIT, attempt).await.unwrap(),
        Err(ProtectedTakeoverError::StagedArchive(
            JournalUploadError::Upload(UploadError::Stopped)
        ))
    ));
}

pub(super) async fn seed_predecessor(store: &impl ObjectStore) -> (PartitionHead, VersionToken) {
    let head = initial_head();
    let token = create_head(store, &head).await.unwrap();
    write_initial_archive_slot(store, &head, &[barrier_frame(1, 1, 0)]).await;
    (head, token)
}

async fn assert_unfenced(
    env: &RecoveryEnv<impl ObjectStore>,
    head: PartitionHead,
    token: VersionToken,
) {
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert!(matches!(
        env.store.get(&gap(), None).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(env.log.load_meta().await.unwrap().is_none());
}

fn close_component<S: ObjectStore + 'static>(
    close_uploader: bool,
    mut receipts: JournalReceiptCollector,
    uploader: SegmentUploader<RecoveryEnv<S>>,
) -> (
    JournalReceiptCollector,
    Option<SegmentUploader<RecoveryEnv<S>>>,
) {
    if close_uploader {
        drop(uploader);
        (receipts, None)
    } else {
        receipts.close();
        (receipts, Some(uploader))
    }
}

#[tokio::test]
async fn closing_admission_while_reading_the_fence_slot_leaves_the_previous_owner_unfenced() {
    for close_uploader in [true, false] {
        let env = paused_env(gap());
        let (head, token) = seed_predecessor(&env.store).await;
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let candidate = request(&env, &snapshot, Duration::ZERO).await;
        let replica = Arc::clone(&candidate.local_replica);
        let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);
        env.store.hold_reads.store(true, Ordering::Release);
        let mut attempt = Box::pin(staged_takeover(&*env, candidate, queue));
        wait_for_paused_read(&env.store, &mut attempt).await;
        let _remaining = close_component(close_uploader, receipts, uploader);
        env.store.hold_reads.store(false, Ordering::Release);
        env.store.release.add_permits(1);

        assert_admission_closed(attempt).await;
        assert_unfenced(&env, head, token).await;
        assert_eq!(replica.promised_epoch().await, Epoch(0));
        assert!(matches!(
            env.store.get(&liveness_path(NODE).unwrap(), None).await,
            Err(StoreError::NotFound(_))
        ));
    }
}

#[tokio::test]
async fn closing_admission_after_sealing_prevents_the_local_fence_and_claim() {
    let position = LogPosition(1);
    let legacy = degraded_segment_path(PARTITION, Epoch(1), position, position).unwrap();
    let env = paused_env(legacy);
    let (head, token) = seed_predecessor(&env.store).await;
    put_upload(
        &env.store.inner,
        Epoch(1),
        log_entries(&[barrier_frame(1, 1, 0)]),
    )
    .await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&candidate.local_replica);
    let (queue, mut receipts, _uploader) = queue(&env, SECOND_STAMP);
    env.store.hold_reads.store(true, Ordering::Release);
    let mut attempt = Box::pin(staged_takeover(&*env, candidate, queue));
    wait_for_paused_read(&env.store, &mut attempt).await;
    assert!(env.store.get(&gap(), None).await.is_ok());
    receipts.close();
    env.store.hold_reads.store(false, Ordering::Release);
    env.store.release.add_permits(1);

    assert_admission_closed(attempt).await;
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert_eq!(replica.promised_epoch().await, Epoch(0));
    assert!(env.log.load_meta().await.unwrap().is_none());
}

pub(super) async fn wait_for_paused_read(
    store: &PausedReadStore,
    attempt: impl Future<Output = Result<FailoverOutcome, ProtectedTakeoverError>>,
) {
    tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            _ = attempt => panic!("takeover finished before the paused read"),
            () = store.reading.notified() => {}
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fresh_cursor_at_successor_epoch_cannot_fence_the_previous_owner() {
    let env = Arc::new(booted_env());
    let (head, token) = seed_predecessor(&env.store).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&candidate.local_replica);
    let start = LogPoint {
        epoch: Epoch(2),
        position: LogPosition(2),
    };
    let (queue, _receipts, _uploader) = queue_from(&env, SECOND_STAMP, start);
    assert!(matches!(
        staged_takeover(&*env, candidate, queue).await,
        Err(ProtectedTakeoverError::StagedArchive(JournalUploadError::UnverifiedStart(point)))
            if point == start
    ));
    assert_unfenced(&env, head, token).await;
    assert_eq!(replica.promised_epoch().await, Epoch(0));
}

#[tokio::test]
async fn superseded_restart_cannot_replace_an_activated_head_with_an_intact_barrier() {
    let mut env = booted_env();
    env.boot = NonZeroU64::new(SECOND_STAMP - 1);
    seed_predecessor(&env.store).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&candidate.local_replica);
    let outcome = takeover_and_activate_protected(
        &env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        candidate,
        |_, _| FenceRetention::Protected(&env.store),
    )
    .await
    .unwrap();
    assert!(matches!(outcome, FailoverOutcome::BecameOwner { .. }));
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let env = Arc::new(env);
    LivenessRenewer::new(SECOND, "zone-b", "127.0.0.1:1234", SECOND_STAMP + 1)
        .unwrap()
        .renew(&*env)
        .await
        .unwrap();
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert!(head.activated);
    assert_eq!(head.owner_node_epoch, SECOND_STAMP - 1);
    let meta = env.log.load_meta().await.unwrap();
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let (queue, _receipts, _uploader) = queue(&env, SECOND_STAMP);

    assert!(matches!(
        tokio::time::timeout(LIMIT, staged_takeover(&*env, retry_request(&snapshot, &replica), queue))
            .await.unwrap(),
        Err(ProtectedTakeoverError::SupersededBoot { node_id, boot: SECOND_STAMP })
            if node_id == SECOND
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert_eq!(replica.promised_epoch().await, Epoch(2));
    assert_eq!(env.log.load_meta().await.unwrap(), meta);
}
