use std::future::pending;
use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::archive::{SealedPlanError, TakeoverPreparationError};
use strata_node::coord::head_path;
use strata_node::repl::{
    AppendRequest, AppendResponse, FencedTakeoverPlan, PartitionOwner,
    takeover_and_activate_from_archive,
};
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, Stored};
use tokio::sync::Notify;

use super::*;

const LONG_ANCHOR: u64 = 65_537;

#[tokio::test]
async fn interrupted_claim_recovers_long_committed_anchor_after_reopening() {
    for replacement_boot in [false, true] {
        let mut env = Box::pin(interrupt_after_claim()).await;
        let (claim, _) = load_head(&env.store, PARTITION).await.unwrap();
        assert!(!claim.activated);
        assert!(claim.sealed_recovery_required);
        assert_eq!(
            claim.sealed_recovery_anchor.as_ref().unwrap().point,
            point(LONG_ANCHOR)
        );
        if replacement_boot {
            env.boot = NonZeroU64::new(SECOND_STAMP + 1);
        }
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let request = request(&env, &snapshot, Duration::ZERO).await;
        assert_eq!(request.local_replica.commit_index().await, LogPosition(0));
        let result = run(&env, request).await.unwrap();
        let owner = match result {
            FailoverOutcome::BecameOwner {
                owner,
                barrier_pos: LogPosition(65_539),
                ..
            } if replacement_boot => owner,
            FailoverOutcome::AlreadyOwner {
                owner,
                commit_index: LogPosition(65_539),
            } if !replacement_boot => owner,
            _ => panic!("expected activation from the verified journal prefix"),
        };
        assert!(owner.head().activated);
        assert!(owner.head().sealed_recovery_anchor.is_none());
        assert_eq!(
            owner.head().epoch,
            Epoch(if replacement_boot { 3 } else { 2 })
        );
        assert_eq!(
            env.log.read(LogPosition(LONG_ANCHOR + 1), 1).await.unwrap(),
            log_entries(&[write_frame(LONG_ANCHOR + 1, 1, 1)])
        );
    }
}

#[tokio::test]
async fn interrupted_before_claim_cas_recovers_long_anchor_after_reopening() {
    for advance_head in [false, true] {
        let (env, head, token) = long_prefix().await;
        write_suffix(&env, &head).await;
        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let req = committed_request(&env, &snapshot).await;
        env.store.pause_before_claim.store(true, Ordering::Release);
        tokio::select! {
            biased;
            () = env.store.claim_pending.notified() => {}
            _ = run(&env, req) => panic!("expected to interrupt before committing the claim"),
        }
        assert_eq!(
            load_head(&env.store, PARTITION).await.unwrap(),
            (head.clone(), token.clone())
        );
        assert!(env.store.head(&gap()).await.is_ok());
        assert_eq!(
            env.log.load_meta().await.unwrap().unwrap().promised_epoch,
            Epoch(2)
        );

        if advance_head {
            let mut next = next_claim(&head, "node-c", SECOND_STAMP + 1);
            next.archive_fence.as_mut().unwrap().next_seq = LONG_ANCHOR + 2;
            next.sealed_recovery_required = true;
            assert!(matches!(
                cas_update_head(&env.store, &token, &next).await.unwrap(),
                HeadCasOutcome::Committed { .. }
            ));
            assert!(matches!(
                run(&env, request(&env, &snapshot, Duration::ZERO).await).await,
                Err(ProtectedTakeoverError::Restore(FencedRestoreError::Replay(
                    FencedReplayError::HeadChanged
                )))
            ));
        }

        let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
        let reopened = request(&env, &snapshot, Duration::ZERO).await;
        assert_eq!(reopened.local_replica.commit_index().await, LogPosition(0));
        let FailoverOutcome::BecameOwner {
            owner, barrier_pos, ..
        } = run(&env, reopened).await.unwrap()
        else {
            panic!("expected to recover the locally checkpointed prefix");
        };
        assert_eq!(barrier_pos, LogPosition(LONG_ANCHOR + 2));
        assert_eq!(owner.head().epoch, Epoch(if advance_head { 3 } else { 2 }));
    }
}

#[tokio::test]
async fn caller_selected_claim_publishes_anchor_for_protected_restart() {
    let (env, head, _) = long_prefix().await;
    let sealed = write_and_seal(&env.store, &head, &[write_frame(LONG_ANCHOR + 1, 1, 1)]).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let sources = [FencedRecoverySource::new(
        &sealed,
        CLASS,
        ArchiveIncarnation {
            node_id: NODE.into(),
            node_epoch: NODE_EPOCH,
        },
        None,
    )];
    let req = committed_request(&env, &snapshot).await;
    let plan = FencedTakeoverPlan::new(&snapshot, req.local_replica, &sources, point(LONG_ANCHOR));
    env.store.pause_claim.store(true, Ordering::Release);
    let (mut tracker, mut guard) = (LivenessTracker::default(), StormGuard::default());
    tokio::select! {
        biased;
        () = env.store.claim_written.notified() => {}
        _ = takeover_and_activate_from_archive(&env, SECOND, PARTITION, &mut tracker, &mut guard, Duration::ZERO, plan) => {
            panic!("expected interruption after the caller-selected claim CAS");
        }
    }
    let before = load_head(&env.store, PARTITION).await.unwrap();
    let claim = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let mut divergent = env
        .log
        .read(LogPosition(2), usize::try_from(LONG_ANCHOR).unwrap())
        .await
        .unwrap();
    let conflicting = super::super::activation::retired::conflicting_write();
    let original = std::mem::replace(&mut divergent[0], log_entries(&[conflicting]).remove(0));
    env.log
        .append(Some(LogPosition(1)), &divergent)
        .await
        .unwrap();

    let req = request(&env, &claim, Duration::ZERO).await;
    let anchor = point(LONG_ANCHOR);
    let result =
        restore_fenced_journal(&claim, &sources, &req.local_replica, &env.log, anchor).await;
    assert!(
        matches!(result, Err(FencedRestoreError::Anchor(point)) if point == anchor),
        "standalone restore returned {result:?}"
    );

    let plan = FencedTakeoverPlan::new(&claim, req.local_replica, &sources, anchor);
    let result = takeover_and_activate_from_archive(
        &env,
        SECOND,
        PARTITION,
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        plan,
    )
    .await;
    assert!(matches!(result, Err(FencedRestoreError::Anchor(point)) if point == anchor));
    assert_eq!(load_head(&env.store, PARTITION).await.unwrap(), before);
    assert_eq!(
        env.log.read(LogPosition(LONG_ANCHOR + 1), 1).await.unwrap(),
        []
    );

    divergent[0] = original;
    env.log
        .append(Some(LogPosition(1)), &divergent)
        .await
        .unwrap();
    assert_claim_anchor_and_resume(&env).await;
}

#[tokio::test]
async fn protected_resume_recovers_after_an_interrupted_ordinary_restart() {
    let mut env = RecoveryEnv::with_store(PausedStore::default());
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let token = create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    write_initial_archive_slot(&env.store, &head, &frames).await;
    put_upload(&env.store.inner, Epoch(1), log_entries(&frames)).await;
    let (claim, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let local = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner = PartitionOwner::new(SECOND, claim, token, local).unwrap();
    env.store
        .pause_ordinary_restart
        .store(true, Ordering::Release);
    tokio::select! {
        biased;
        () = env.store.claim_written.notified() => {}
        _ = owner.recover_and_activate(&env) => panic!("expected interruption after the restart CAS"),
    }
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    assert_eq!(snapshot.head().epoch, Epoch(3));
    assert!(!snapshot.head().activated);
    let obsolete =
        degraded_segment_path(PARTITION, Epoch(1), LogPosition(1), LogPosition(2)).unwrap();
    env.store.delete(&obsolete).await.unwrap();

    let FailoverOutcome::AlreadyOwner {
        owner,
        commit_index,
    } = run(&env, request(&env, &snapshot, Duration::ZERO).await)
        .await
        .unwrap()
    else {
        panic!("expected recovery of the ordinary restart claim");
    };
    assert_eq!(commit_index, LogPosition(3));
    assert!(owner.head().owner_history[&2].is_abandoned());
    assert_eq!(
        env.log.read(LogPosition(1), 2).await.unwrap(),
        log_entries(&frames)
    );
}

#[tokio::test]
async fn protected_resume_pins_missing_anchor_before_replay() {
    let (env, head, token) = long_prefix().await;
    write_suffix(&env, &head).await;
    let mut claim = next_claim(&head, SECOND, SECOND_STAMP);
    claim.archive_fence.as_mut().unwrap().next_seq = LONG_ANCHOR + 2;
    claim.sealed_recovery_required = true;
    assert!(matches!(
        cas_update_head(&env.store, &token, &claim).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let req = committed_request(&env, &snapshot).await;
    env.store.pause_claim.store(true, Ordering::Release);
    tokio::select! {
        biased;
        () = env.store.claim_written.notified() => {}
        _ = run(&env, req) => panic!("expected interruption after the checkpoint CAS"),
    }
    let (pinned, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(pinned.revision, snapshot.head().revision + 1);
    assert_eq!(pinned.archive_fence, claim.archive_fence);
    assert_eq!(
        env.log.read(LogPosition(LONG_ANCHOR + 1), 1).await.unwrap(),
        []
    );
    assert_claim_anchor_and_resume(&env).await;
}

async fn assert_claim_anchor_and_resume(env: &RecoveryEnv<PausedStore>) {
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let claim = snapshot.head();
    assert!(!claim.activated);
    assert_eq!(
        claim.sealed_recovery_anchor.as_ref().unwrap().point,
        point(LONG_ANCHOR)
    );
    let reopened = request(env, &snapshot, Duration::ZERO).await;
    assert_eq!(reopened.local_replica.commit_index().await, LogPosition(0));
    assert!(matches!(
        run(env, reopened).await.unwrap(),
        FailoverOutcome::AlreadyOwner {
            commit_index: LogPosition(65_539),
            ..
        }
    ));
}

#[tokio::test]
async fn matching_anchor_position_with_a_different_prefix_cannot_resume_claim() {
    let env = Box::pin(interrupt_after_claim()).await;
    let (claim, token) = load_head(&env.store, PARTITION).await.unwrap();
    let mut entries = env
        .log
        .read(LogPosition(2), usize::try_from(LONG_ANCHOR).unwrap())
        .await
        .unwrap();
    entries[0].payload = Bytes::from_static(b"different durable payload");
    env.log
        .append(Some(LogPosition(1)), &entries)
        .await
        .unwrap();
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    assert!(matches!(
        run(&env, request(&env, &snapshot, Duration::ZERO).await).await,
        Err(ProtectedTakeoverError::Preparation(
            TakeoverPreparationError::Discovery(strata_node::archive::ReplayDiscoveryError::Plan(
                SealedPlanError::ReplayLimit { .. }
            ))
        ))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (claim, token)
    );
}

async fn interrupt_after_claim() -> RecoveryEnv<PausedStore> {
    let (env, head, _) = long_prefix().await;
    write_suffix(&env, &head).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let request = committed_request(&env, &snapshot).await;
    env.store.pause_claim.store(true, Ordering::Release);
    tokio::select! {
        biased;
        () = env.store.claim_written.notified() => {}
        _ = run(&env, request) => panic!("expected cancellation after the durable claim CAS"),
    }
    env
}

async fn long_prefix() -> (RecoveryEnv<PausedStore>, PartitionHead, VersionToken) {
    let mut env = RecoveryEnv::with_store(PausedStore::default());
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(LONG_ANCHOR + 1));
    let token = create_head(&env.store, &head).await.unwrap();
    let mut entries = log_entries(&[barrier_frame(1, 1, 0), write_frame(2, 1, 1)]);
    let write = entries[1].clone();
    entries.extend((3..=LONG_ANCHOR).map(|position| LogEntry {
        position: LogPosition(position),
        ..write.clone()
    }));
    env.log.append(None, &entries).await.unwrap();
    (env, head, token)
}

async fn write_suffix(env: &RecoveryEnv<PausedStore>, head: &PartitionHead) {
    write_initial_archive_slot(&env.store, head, &[write_frame(LONG_ANCHOR + 1, 1, 1)]).await;
}

async fn committed_request<'a>(
    env: &RecoveryEnv<PausedStore>,
    snapshot: &'a TakeoverSnapshot<'a, PausedStore>,
) -> ProtectedArchiveTakeover<'a, PausedStore> {
    let request = request(env, snapshot, Duration::ZERO).await;
    request
        .local_replica
        .advance_commit_index(LogPosition(LONG_ANCHOR))
        .await;
    request
}

#[tokio::test]
async fn delayed_old_epoch_append_is_checked_before_publishing_the_sealed_claim() {
    let mut env = RecoveryEnv::with_store(PausedStore::default());
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let token = create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    write_initial_archive_slot(&env.store, &head, &frames).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let mut request = request(&env, &snapshot, Duration::ZERO).await;
    let replica = Arc::clone(&request.local_replica);
    env.store.pause_upload_check.store(true, Ordering::Release);
    let mut recovery = Box::pin(run(&env, request));
    tokio::select! {
        biased;
        () = env.store.checking_uploads.notified() => {}
        _ = &mut recovery => panic!("expected to pause after the preflight anchor and witness check"),
    }
    let append = AppendRequest {
        partition_id: PARTITION.to_owned(),
        epoch: Epoch(1),
        prev: LogPoint::default(),
        entries: log_entries(&frames),
        leader_commit: LogPosition(2),
        catchup_target: None,
    };
    assert!(matches!(
        replica.handle_append(&env.log, &append).await.unwrap(),
        AppendResponse::Accepted { .. }
    ));
    env.store.continue_check.notify_one();
    assert!(matches!(
        recovery.await,
        Err(ProtectedTakeoverError::Restore(FencedRestoreError::Anchor(anchor))) if anchor == LogPoint::default()
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert!(matches!(
        replica.handle_append(&env.log, &append).await.unwrap(),
        AppendResponse::Fenced {
            promised_epoch: Epoch(2)
        }
    ));

    request = super::request(&env, &snapshot, Duration::ZERO).await;
    request.local_replica = replica;
    assert!(matches!(
        run(&env, request).await.unwrap(),
        FailoverOutcome::BecameOwner {
            barrier_pos: LogPosition(3),
            ..
        }
    ));
}

async fn run(
    env: &RecoveryEnv<PausedStore>,
    request: ProtectedArchiveTakeover<'_, PausedStore>,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    takeover_and_activate_protected(
        env,
        SECOND,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        request,
        |_, _| FenceRetention::Protected(&env.store),
    )
    .await
}

#[derive(Default)]
struct PausedStore {
    inner: MemoryObjectStore,
    pause_claim: AtomicBool,
    pause_ordinary_restart: AtomicBool,
    claim_written: Notify,
    pause_before_claim: AtomicBool,
    claim_pending: Notify,
    pause_upload_check: AtomicBool,
    checking_uploads: Notify,
    continue_check: Notify,
}

impl ObjectStore for PausedStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let head_update = (path == &head_path(PARTITION).unwrap()
            && matches!(mode, PutMode::Update(_)))
        .then(|| PartitionHead::from_json_bytes(&body).unwrap());
        let sealed_claim = head_update
            .as_ref()
            .is_some_and(|head| head.sealed_recovery_anchor.is_some());
        if sealed_claim && self.pause_before_claim.swap(false, Ordering::AcqRel) {
            self.claim_pending.notify_one();
            pending::<()>().await;
        }
        let stored = self.inner.put(path, body, mode).await?;
        let ordinary_restart = head_update.is_some_and(|head| {
            head.epoch == Epoch(3) && !head.activated && !head.sealed_recovery_required
        });
        if (sealed_claim && self.pause_claim.swap(false, Ordering::AcqRel))
            || (ordinary_restart && self.pause_ordinary_restart.swap(false, Ordering::AcqRel))
        {
            self.claim_written.notify_one();
            pending::<()>().await;
        }
        Ok(stored)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if prefix.is_some_and(|path| path.as_str().ends_with("/degraded"))
            && self.pause_upload_check.swap(false, Ordering::AcqRel)
        {
            self.checking_uploads.notify_one();
            self.continue_check.notified().await;
        }
        self.inner.list(prefix, after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
