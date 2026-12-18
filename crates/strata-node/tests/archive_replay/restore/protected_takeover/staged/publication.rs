use strata_node::archive::{Segment, SegmentRun, TakeoverPreparationError};
use strata_node::coord::{head_path, liveness_path};

use super::admission::{assert_admission_closed, seed_predecessor, wait_for_paused_read};
use super::*;

#[tokio::test]
async fn superseded_boot_at_the_archive_gap_cannot_retire_the_predecessor() {
    assert_gap_admission_is_current(true).await;
}

#[tokio::test]
async fn swapped_queue_at_the_archive_gap_cannot_retire_the_predecessor() {
    assert_gap_admission_is_current(false).await;
}

async fn assert_gap_admission_is_current(supersede: bool) {
    let env = paused_env(gap());
    let predecessor = seed_predecessor(&env.store).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let (current, _receipts, _uploader) = queue(&env, SECOND_STAMP);
    let foreign = paused_env(gap());
    let (foreign_queue, _foreign_receipts, _foreign_uploader) = queue(&foreign, SECOND_STAMP);
    let mut attempt = Box::pin(staged_takeover(&*env, candidate, Arc::clone(&current)));
    env.store.hold_reads.store(true, Ordering::Release);
    wait_for_paused_read(&env.store, &mut attempt).await;
    if supersede {
        publish_newer_heartbeat(&*env).await;
        resume_reads(&env.store);
        assert_superseded(attempt).await;
    } else {
        std::mem::swap(&mut *current.lock().await, &mut *foreign_queue.lock().await);
        resume_reads(&env.store);
        assert!(matches!(
            tokio::time::timeout(LIMIT, attempt).await.unwrap(),
            Err(ProtectedTakeoverError::StagedArchive(
                JournalUploadError::StoreMismatch
            ))
        ));
    }
    assert_no_seal_or_claim(&env, predecessor).await;
    assert!(matches!(
        env.store.get(&liveness_path(NODE).unwrap(), None).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn superseded_boot_after_retirement_cannot_reserve_a_new_seal() {
    let env = paused_env(head_path(PARTITION).unwrap());
    let predecessor = seed_predecessor(&env.store).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let (queue, _receipts, _uploader) = queue(&env, SECOND_STAMP);
    let mut attempt = Box::pin(staged_takeover(&*env, candidate, queue));
    let liveness = liveness_path(NODE).unwrap();
    env.store.hold_reads.store(true, Ordering::Release);
    tokio::time::timeout(LIMIT, async {
        loop {
            wait_for_paused_read(&env.store, &mut attempt).await;
            if env.store.inner.get(&liveness, None).await.is_ok() {
                break;
            }
            env.store.release.add_permits(1);
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        env.store.inner.get(&gap(), None).await,
        Err(StoreError::NotFound(_))
    ));
    publish_newer_heartbeat(&*env).await;
    resume_reads(&env.store);

    assert_superseded(attempt).await;
    assert_no_seal_or_claim(&env, predecessor).await;
}

async fn assert_no_seal_or_claim(
    env: &RecoveryEnv<PausedReadStore>,
    predecessor: (PartitionHead, VersionToken),
) {
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), predecessor);
    assert!(matches!(
        env.store.get(&gap(), None).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(env.log.load_meta().await.unwrap().is_none());
}

#[tokio::test]
async fn superseded_activated_retry_cannot_publish_a5() {
    assert_superseded_activated_retry(true).await;
}

#[tokio::test]
async fn superseded_activated_retry_cannot_become_ready_without_an_a5_cas() {
    assert_superseded_activated_retry(false).await;
}

async fn assert_superseded_activated_retry(append_tail: bool) {
    let env = paused_env(head_path(PARTITION).unwrap());
    let replica = activate_old_boot(&env).await;
    let serving = load_head(&env.store, PARTITION).await.unwrap();
    let barrier = replica.last_point().await;
    assert!(serving.0.activated);
    assert_eq!(
        serving.0.owner_history[&barrier.epoch.0].last_position,
        Some(barrier.position)
    );
    if append_tail {
        let entries = log_entries(&[write_frame(
            barrier.position.0 + 1,
            barrier.epoch.0,
            barrier.epoch.0,
        )]);
        replica
            .append_as_owner(&env.log, PARTITION, barrier.epoch, barrier, &entries)
            .await
            .unwrap();
    }
    let tip = replica.last_point().await.position;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);
    let mut attempt = Box::pin(staged_takeover(
        &*env,
        retry_request(&snapshot, &replica),
        Arc::clone(&queue),
    ));
    wait_for_staged_position(&queue, tip, &mut attempt).await;
    env.store.hold_reads.store(append_tail, Ordering::Release);
    let (stop, worker, collector) = land_barrier(&env, receipts, uploader).await;
    if append_tail {
        // Recovery checks the head after uploading, then reads it again to prepare the A5 CAS.
        wait_for_paused_read(&env.store, &mut attempt).await;
        env.store.release.add_permits(1);
        wait_for_paused_read(&env.store, &mut attempt).await;
    }
    publish_newer_heartbeat(&*env).await;
    resume_reads(&env.store);
    assert_superseded(attempt).await;
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), serving);
    assert_eq!(replica.commit_index().await, barrier.position);
    drop(queue);
    stop.send(()).unwrap();
    tokio::time::timeout(LIMIT, worker).await.unwrap().unwrap();
    tokio::time::timeout(LIMIT, collector)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn superseded_boot_during_preflight_cannot_fence_or_publish() {
    let position = LogPosition(1);
    let legacy = degraded_segment_path(PARTITION, Epoch(1), position, position).unwrap();
    let env = paused_env(legacy);
    let predecessor = seed_predecessor(&env.store).await;
    put_upload(
        &env.store.inner,
        Epoch(1),
        log_entries(&[barrier_frame(1, 1, 0)]),
    )
    .await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let (queue, _receipts, _uploader) = queue(&env, SECOND_STAMP);
    let mut attempt = Box::pin(staged_takeover(&*env, candidate, queue));
    env.store.hold_reads.store(true, Ordering::Release);
    wait_for_paused_read(&env.store, &mut attempt).await;
    assert!(env.store.inner.get(&gap(), None).await.is_ok());
    publish_newer_heartbeat(&*env).await;
    resume_reads(&env.store);
    assert_superseded(attempt).await;
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), predecessor);
    assert!(env.log.load_meta().await.unwrap().is_none());
}

#[tokio::test]
async fn boot_and_admission_are_rechecked_after_the_claim_resolves_the_seal() {
    for supersede in [false, true] {
        let env = paused_env(gap());
        let predecessor = seed_predecessor(&env.store).await;
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let candidate = request(&env, &snapshot, Duration::ZERO).await;
        let (queue, mut receipts, _uploader) = queue(&env, SECOND_STAMP);
        let mut attempt = Box::pin(staged_takeover(&*env, candidate, queue));
        env.store.hold_reads.store(true, Ordering::Release);
        tokio::time::timeout(LIMIT, async {
            loop {
                wait_for_paused_read(&env.store, &mut attempt).await;
                if env.log.load_meta().await.unwrap().is_some() {
                    break;
                }
                env.store.release.add_permits(1);
            }
        })
        .await
        .unwrap();
        // The first seal read after the local promise is the prepared CAS's seal resolution.
        assert_eq!(
            env.log.load_meta().await.unwrap().unwrap().promised_epoch,
            Epoch(2)
        );
        assert!(env.store.inner.get(&gap(), None).await.is_ok());
        assert_eq!(
            load_head(&env.store.inner, PARTITION).await.unwrap(),
            predecessor
        );
        if supersede {
            publish_newer_heartbeat(&*env).await;
            resume_reads(&env.store);
            assert_superseded(attempt).await;
        } else {
            receipts.close();
            resume_reads(&env.store);
            assert_admission_closed(attempt).await;
        }
        assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), predecessor);
    }
}

#[tokio::test]
async fn superseded_boot_waiting_for_its_receipt_cannot_activate() {
    let env = Arc::new(booted_env());
    let snapshot = seed_two_entries(&env.store).await;
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let (queue, receipts, uploader) = queue(&env, SECOND_STAMP);
    let mut attempt = Box::pin(staged_takeover(&*env, candidate, Arc::clone(&queue)));
    wait_for_staged_attempt(&queue, &mut attempt).await;
    let pending = load_head(&env.store, PARTITION).await.unwrap();
    assert!(pending.0.sealed_recovery_required && !pending.0.activated);
    publish_newer_heartbeat(&*env).await;

    let (stop, worker, collector) = land_barrier(&env, receipts, uploader).await;
    assert_superseded(attempt).await;
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), pending);
    let slot = segment_path(GENERATION, CLASS, SECOND, SECOND_STAMP, 1).unwrap();
    let object = env.store.get(&slot, None).await.unwrap();
    let segment = Segment::decode(&object.bytes).unwrap();
    assert!(
        segment
            .runs()
            .iter()
            .flat_map(SegmentRun::frames)
            .any(|frame| {
                let (header, entry) = stle_to_log_entry(&frame).unwrap();
                header.flags == STLE_FLAG_STAGED_A5 && entry.position == BARRIER
            })
    );
    drop(queue);
    stop.send(()).unwrap();
    tokio::time::timeout(LIMIT, worker).await.unwrap().unwrap();
    tokio::time::timeout(LIMIT, collector)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn swapping_to_a_foreign_queue_after_the_claim_cannot_stage_the_barrier() {
    let env = paused_env(head_path(PARTITION).unwrap());
    let snapshot = seed_two_entries(&env.store).await;
    let candidate = request(&env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&candidate.local_replica);
    let (authoritative, _receipts, _uploader) = queue(&env, SECOND_STAMP);
    let foreign = paused_env(head_path(PARTITION).unwrap());
    let (foreign_queue, receipts, uploader) = queue(&foreign, SECOND_STAMP);
    let mut attempt = Box::pin(staged_takeover(
        &*env,
        candidate,
        Arc::clone(&authoritative),
    ));
    env.store.hold_reads.store(true, Ordering::Release);
    tokio::time::timeout(LIMIT, async {
        loop {
            wait_for_paused_read(&env.store, &mut attempt).await;
            if replica.last_point().await.position == BARRIER {
                break;
            }
            env.store.release.add_permits(1);
        }
    })
    .await
    .unwrap();
    // The local barrier is already restored and the initial admission checks have all run.
    let pending = load_head(&env.store.inner, PARTITION).await.unwrap();
    assert!(pending.0.sealed_recovery_required && !pending.0.activated);
    std::mem::swap(
        &mut *authoritative.lock().await,
        &mut *foreign_queue.lock().await,
    );
    resume_reads(&env.store);

    // Drive the foreign uploader as well, so a missing check would allow activation.
    let upload = land_barrier(&foreign, receipts, uploader);
    assert!(matches!(
        tokio::time::timeout(LIMIT, async {
            tokio::select! {
                biased;
                result = attempt => result,
                _ = upload => panic!("the foreign queue received the staged barrier"),
            }
        })
        .await
        .unwrap(),
        Err(ProtectedTakeoverError::Restore(FencedRestoreError::Replica(
            ReplError::QuorumFailed { reason, .. }
        ))) if reason.contains("different primary store")
    ));
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), pending);
    assert_eq!(authoritative.lock().await.queued(), LogPoint::default());
}

#[tokio::test]
async fn closing_admission_during_restart_leaves_the_serving_head_in_place() {
    for pause_read in [2, 4] {
        let mut env = paused_env(head_path(PARTITION).unwrap());
        Arc::get_mut(&mut env).unwrap().boot = NonZeroU64::new(SECOND_STAMP - 1);
        let replica = activate_old_boot(&env).await;
        Arc::get_mut(&mut env).unwrap().boot = NonZeroU64::new(SECOND_STAMP);
        let serving = load_head(&env.store, PARTITION).await.unwrap();
        assert!(serving.0.activated);
        let meta = env.log.load_meta().await.unwrap();
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let (queue, mut receipts, _uploader) = queue(&env, SECOND_STAMP);
        let mut attempt = Box::pin(staged_takeover(
            &*env,
            retry_request(&snapshot, &replica),
            queue,
        ));
        env.store.hold_reads.store(true, Ordering::Release);
        // Read 2 reconciles recovery's head. Read 4 pins the restart CAS after authority checks.
        for read in 1..=pause_read {
            wait_for_paused_read(&env.store, &mut attempt).await;
            if read < pause_read {
                env.store.release.add_permits(1);
            }
        }
        receipts.close();
        resume_reads(&env.store);
        assert_admission_closed(attempt).await;
        assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), serving);
        assert_eq!(env.log.load_meta().await.unwrap(), meta);
    }
}

#[tokio::test]
async fn historical_candidate_boot_is_rejected_before_retiring_any_stream() {
    let env = Arc::new(booted_env());
    let first = candidate_owned_head();
    let token = create_head(&env.store, &first).await.unwrap();
    write_initial_archive_slot(&env.store, &first, &[barrier_frame(1, 1, 0)]).await;
    let (second, token) = claim(&env.store, &first, &token, NODE, NODE_EPOCH).await;
    let activated = activate_a5(&second, 10, LogPosition(2));
    let HeadCasOutcome::Committed { head, token } = cas_update_head(&env.store, &token, &activated)
        .await
        .unwrap()
    else {
        panic!("expected the intervening activation");
    };
    write_initial_archive_slot(&env.store, &head, &[barrier_frame(2, 2, 1)]).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let mut candidate = request(&env, &snapshot, Duration::ZERO).await;
    candidate
        .historical_classes
        .insert(Epoch(1), BTreeSet::from([CLASS]));
    let (queue, _receipts, _uploader) = queue(&env, SECOND_STAMP);

    assert!(matches!(
        staged_takeover(&*env, candidate, queue).await,
        Err(ProtectedTakeoverError::Preparation(
            TakeoverPreparationError::StagedSuccessorStream(incarnation)
        )) if incarnation.node_id == SECOND && incarnation.node_epoch == SECOND_STAMP
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert!(env.log.load_meta().await.unwrap().is_none());
    for (node, boot) in [(NODE, NODE_EPOCH), (SECOND, SECOND_STAMP)] {
        let seal = segment_path(GENERATION, CLASS, node, boot, 2).unwrap();
        assert!(matches!(
            env.store.get(&seal, None).await,
            Err(StoreError::NotFound(_))
        ));
        assert!(matches!(
            env.store.get(&liveness_path(node).unwrap(), None).await,
            Err(StoreError::NotFound(_))
        ));
    }
}

fn candidate_owned_head() -> PartitionHead {
    let mut first =
        PartitionHead::initial(PARTITION, SECOND, BTreeSet::from([SECOND.into()]), 1).unwrap();
    first.generation = GENERATION;
    first.owner_node_epoch = SECOND_STAMP;
    first.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), SECOND, SECOND_STAMP),
    );
    activate_a5(&first, 2, LogPosition(1))
}

async fn activate_old_boot(env: &RecoveryEnv<PausedReadStore>) -> Arc<ReplicaState> {
    seed_predecessor(&env.store).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let candidate = request(env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&candidate.local_replica);
    takeover_and_activate_protected(
        env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        candidate,
        |_, _| FenceRetention::Protected(&env.store),
    )
    .await
    .unwrap();
    replica
}

async fn seed_two_entries<S: ObjectStore>(store: &S) -> TakeoverSnapshot<'_, S> {
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    create_head(store, &head).await.unwrap();
    write_initial_archive_slot(
        store,
        &head,
        &[barrier_frame(1, 1, 0), write_frame(2, 1, 1)],
    )
    .await;
    TakeoverSnapshot::load(store, PARTITION).await.unwrap()
}

fn resume_reads(store: &PausedReadStore) {
    store.hold_reads.store(false, Ordering::Release);
    store.release.add_permits(1);
}

async fn publish_newer_heartbeat(env: &impl Env) {
    LivenessRenewer::new(SECOND, "zone-b", "127.0.0.1:1234", SECOND_STAMP + 1)
        .unwrap()
        .renew(env)
        .await
        .unwrap();
}

async fn assert_superseded(
    attempt: impl Future<Output = Result<FailoverOutcome, ProtectedTakeoverError>>,
) {
    assert!(matches!(
        tokio::time::timeout(LIMIT, attempt).await.unwrap(),
        Err(ProtectedTakeoverError::SupersededBoot { node_id, boot: SECOND_STAMP })
            if node_id == SECOND
    ));
}
