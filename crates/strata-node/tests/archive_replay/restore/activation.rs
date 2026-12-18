use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use strata_node::coord::{CoordError, LivenessRenewer, LivenessTracker, StormGuard, load_head};
use strata_node::repl::{
    FailoverOutcome, FencedTakeoverPlan, decode_rpc, takeover_and_activate,
    takeover_and_activate_from_archive,
};

use super::preflight::RecoveryEnv;
use super::*;

#[path = "activation/conversion.rs"]
mod conversion;
#[path = "activation/restart.rs"]
mod restart;
#[path = "activation/retired.rs"]
mod retired;

#[tokio::test]
async fn unacknowledged_predecessor_put_does_not_strand_a_sealed_claim() {
    for claim_first in [false, true] {
        let env = stamped_env();
        let head = acknowledged_head();
        let token = create_head(&env.store, &head).await.unwrap();
        let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
        let sealed = write_and_seal(&env.store, &head, &prefix).await;
        if claim_first {
            // Complete the claim CAS before making the pending old-owner PUT visible.
            let mut next = next_claim(&head, SECOND, SECOND_STAMP);
            next.sealed_recovery_required = true;
            assert!(matches!(
                cas_update_head(&env.store, &token, &next).await.unwrap(),
                HeadCasOutcome::Committed { .. }
            ));
        }
        put_upload(
            &env.store,
            Epoch(1),
            log_entries(&[prefix[1].clone(), write_frame(3, 1, 1)]),
        )
        .await;
        let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
        take_over(&env, replica, &first_source(&sealed))
            .await
            .unwrap();
        let (active, _) = load_head(&env.store, PARTITION).await.unwrap();
        assert!(active.activated);
        assert_eq!(active.archive_fence.unwrap().next_seq, 3);
        assert_eq!(
            env.log.read(LogPosition(1), 3).await.unwrap(),
            log_entries(&[prefix[0].clone(), prefix[1].clone(), barrier_frame(3, 2, 1)])
        );
    }
}

fn stamped_env() -> RecoveryEnv {
    let mut env = RecoveryEnv::new();
    env.boot = NonZeroU64::new(SECOND_STAMP);
    env
}

async fn take_over(
    env: &RecoveryEnv,
    local_replica: Arc<ReplicaState>,
    sources: &[FencedRecoverySource<'_, MemoryObjectStore>],
) -> Result<FailoverOutcome, FencedRestoreError> {
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let plan = FencedTakeoverPlan::new(&snapshot, local_replica, sources, LogPoint::default());
    take_over_plan(env, plan).await
}

async fn take_over_plan(
    env: &RecoveryEnv,
    plan: FencedTakeoverPlan<'_, MemoryObjectStore>,
) -> Result<FailoverOutcome, FencedRestoreError> {
    takeover_and_activate_from_archive(
        env,
        env.node_id,
        PARTITION,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        Duration::ZERO,
        plan,
    )
    .await
}

async fn ordinary_takeover(env: &RecoveryEnv) -> Result<FailoverOutcome, ReplError> {
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    takeover_and_activate(
        env,
        env.node_id,
        PARTITION,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        Duration::ZERO,
        replica,
    )
    .await
}

fn acknowledged_head() -> PartitionHead {
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    head
}

async fn seal_acknowledged_prefix<'a>(
    env: &'a RecoveryEnv,
    head: &PartitionHead,
) -> ArchiveFenceCursor<'a, MemoryObjectStore> {
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    write_and_seal(&env.store, head, &frames).await
}

#[tokio::test]
async fn sealed_archive_takeover_activates_an_empty_replica() {
    let env = stamped_env();
    let head = acknowledged_head();
    create_head(&env.store, &head).await.unwrap();
    let sealed = seal_acknowledged_prefix(&env, &head).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&sealed])
        .await
        .unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let FailoverOutcome::BecameOwner {
        mut owner,
        barrier_pos,
        archive_fence,
    } = take_over_plan(&env, plan.for_takeover(Arc::clone(&replica)))
        .await
        .unwrap()
    else {
        panic!("expected takeover to win");
    };
    assert_eq!(barrier_pos, LogPosition(3));
    assert_eq!(archive_fence.unwrap().next_seq, 3);
    assert_eq!(replica.commit_index().await, barrier_pos);
    assert_eq!(owner.head().owner_node_epoch, SECOND_STAMP);
    assert!(owner.head().activated);

    let path = degraded_segment_path(PARTITION, Epoch(2), LogPosition(1), barrier_pos).unwrap();
    let bytes = env.store.get(&path, None).await.unwrap().bytes;
    let receipt: DegradedSegment = decode_rpc(&bytes).unwrap();
    assert_eq!(
        receipt.entries,
        env.log.read(LogPosition(1), 3).await.unwrap()
    );
    assert_eq!(
        receipt.entries[1],
        stle_to_log_entry(&write_frame(2, 1, 1)).unwrap().1
    );
    let written = owner
        .commit_batch(&env, vec![Bytes::from_static(b"verified successor")])
        .await
        .unwrap();
    assert_eq!(written, [LogPosition(4)]);
}

#[tokio::test]
async fn a5_acknowledgement_invalidates_the_plan_before_takeover() {
    let env = stamped_env();
    let mut head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let sealed = seal_acknowledged_prefix(&env, &head).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&sealed])
        .await
        .unwrap();

    put_upload(&env.store, head.epoch, log_entries(&[write_frame(3, 1, 1)])).await;
    head.revision += 1;
    head.write_nonce += 1;
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(3));
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&env.store, &token, &head).await.unwrap()
    else {
        panic!("expected A5 acknowledgement");
    };
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        take_over_plan(&env, plan.for_takeover(replica)).await,
        Err(FencedRestoreError::Replay(FencedReplayError::HeadChanged))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert_empty_journal(&env.log).await;
}

#[tokio::test]
async fn sealed_archive_takeover_retries_verified_partial_uploads() {
    check_partial_upload(false).await;
    check_partial_upload(true).await;
}

async fn check_partial_upload(conflict: bool) {
    let env = stamped_env();
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let sealed = write_and_seal(&env.store, &head, &prefix).await;
    let (claimed, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let mut entries: Vec<_> = prefix
        .iter()
        .map(|frame| stle_to_log_entry(frame).unwrap().1)
        .collect();
    if conflict {
        entries[1].payload = LogRecord::Data {
            payload: Bytes::from_static(b"conflicting data"),
        }
        .encode()
        .unwrap();
    }
    put_upload(&env.store, claimed.epoch, entries).await;
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let outcome = take_over(&env, Arc::clone(&replica), &first_source(&sealed)).await;
    if conflict {
        assert!(matches!(
            outcome,
            Err(FencedRestoreError::ActivationUploadMismatch(LogPosition(2)))
        ));
        assert_eq!(
            load_head(&env.store, PARTITION).await.unwrap(),
            (claimed, token)
        );
        assert_empty_journal(&env.log).await;
    } else {
        assert!(matches!(
            outcome,
            Ok(FailoverOutcome::AlreadyOwner { owner, commit_index: LogPosition(3) })
                if owner.head().activated
        ));
        assert_eq!(replica.commit_index().await, LogPosition(3));
    }
}

async fn put_upload(store: &MemoryObjectStore, epoch: Epoch, entries: Vec<LogEntry>) {
    let start = entries.first().unwrap().position;
    let end = entries.last().unwrap().position;
    let path = degraded_segment_path(PARTITION, epoch, start, end).unwrap();
    let segment = DegradedSegment {
        partition_id: PARTITION.into(),
        epoch,
        entries,
    };
    store
        .put(&path, encode_rpc(&segment).unwrap(), PutMode::Create)
        .await
        .unwrap();
}

#[tokio::test]
async fn ordinary_recovery_cannot_activate_a_newer_incarnations_claim() {
    let mut env = stamped_env();
    env.boot = NonZeroU64::new(SECOND_STAMP - 1);
    let head = initial_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let (claimed, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let outcome = takeover_and_activate(
        &env,
        SECOND,
        PARTITION,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        Duration::ZERO,
        replica,
    )
    .await;
    assert!(matches!(
        outcome,
        Err(ReplError::ActivationIncarnation { epoch: Epoch(2) })
    ));
    assert_eq!(env.log.read(LogPosition(1), 1).await.unwrap(), []);
    let prefix =
        strata_substrate::ObjectPath::parse(format!("partitions/{PARTITION}/degraded")).unwrap();
    assert_eq!(env.store.list(Some(&prefix), None).await.unwrap(), []);
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (claimed, token)
    );
}

#[tokio::test]
async fn sealed_takeover_rejects_a_conflicting_a5_record_with_a_matching_tip() {
    for split_upload in [false, true] {
        let env = stamped_env();
        let mut head = acknowledged_head();
        head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(3));
        create_head(&env.store, &head).await.unwrap();
        let frames = [
            barrier_frame(1, 1, 0),
            write_frame(2, 1, 1),
            write_frame(3, 1, 1),
        ];
        let sealed = write_and_seal(&env.store, &head, &frames).await;
        let mut entries = log_entries(&frames);
        entries[1].payload = LogRecord::Data {
            payload: Bytes::from_static(b"conflicting acknowledged mutation"),
        }
        .encode()
        .unwrap();
        if split_upload {
            let tip = entries.pop().unwrap();
            put_upload(&env.store, head.epoch, vec![tip]).await;
        }
        put_upload(&env.store, head.epoch, entries).await;
        let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
        assert!(matches!(
            take_over(&env, replica, &first_source(&sealed)).await,
            Err(FencedRestoreError::DegradedCoverage(point)) if point.position == LogPosition(2)
        ));
        assert_eq!(env.log.read(LogPosition(1), 1).await.unwrap(), []);
        assert!(!load_head(&env.store, PARTITION).await.unwrap().0.activated);
    }
}

#[tokio::test]
async fn sealed_takeover_supersedes_an_expired_claim_with_or_without_partial_uploads() {
    for partial in [false, true] {
        let mut env = stamped_env();
        let head = acknowledged_head();
        create_head(&env.store, &head).await.unwrap();
        let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
        let sealed = write_and_seal(&env.store, &head, &frames).await;
        let (claimed, token) = interrupt_sealed_claim(&env, &sealed).await;
        if partial {
            put_upload(&env.store, claimed.epoch, log_entries(&frames[..1])).await;
        }
        env.node_id = if partial { "node-c" } else { SECOND };
        env.boot = NonZeroU64::new(SECOND_STAMP + 1);
        env.log = MemoryLogDevice::default();
        assert!(matches!(
            ordinary_takeover(&env).await,
            Err(ReplError::Coord(CoordError::SealedRecoveryRequired {
                epoch: Epoch(2)
            }))
        ));
        let ordinary = next_claim(&claimed, env.node_id, SECOND_STAMP + 1);
        assert!(matches!(
            cas_update_head(&env.store, &token, &ordinary).await,
            Err(CoordError::SealedRecoveryRequired { epoch: Epoch(2) })
        ));
        assert_eq!(
            load_head(&env.store, PARTITION).await.unwrap(),
            (claimed, token)
        );
        assert_empty_journal(&env.log).await;

        let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
        let FailoverOutcome::BecameOwner {
            owner,
            barrier_pos,
            archive_fence,
        } = take_over(&env, replica, &first_source(&sealed))
            .await
            .unwrap()
        else {
            panic!("expected a higher-epoch claim");
        };
        assert_eq!(owner.head().epoch, Epoch(3));
        assert_eq!(owner.head().owner_node_epoch, SECOND_STAMP + 1);
        assert_eq!(owner.head().owner, env.node_id);
        assert!(owner.head().activated);
        assert!(!owner.head().sealed_recovery_required);
        assert!(owner.head().owner_history[&2].is_abandoned());
        assert_eq!(archive_fence.unwrap().next_seq, 3);
        assert_eq!(barrier_pos, LogPosition(3));
        assert_eq!(
            env.log.read(LogPosition(1), 2).await.unwrap(),
            log_entries(&frames)
        );
    }
}

async fn interrupt_sealed_claim(
    env: &RecoveryEnv,
    sealed: &ArchiveFenceCursor<'_, MemoryObjectStore>,
) -> (PartitionHead, VersionToken) {
    let witness = LogPoint {
        position: LogPosition(3),
        epoch: Epoch(1),
    };
    env.log
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(1),
            min_witness_point: witness,
        })
        .await
        .unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        take_over(env, replica, &first_source(sealed)).await,
        Err(FencedRestoreError::Witness(point)) if point == witness
    ));
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(head.epoch, Epoch(2));
    assert!(head.sealed_recovery_required);
    (head, token)
}

#[tokio::test]
async fn sealed_takeover_preserves_a_live_claim_from_another_boot() {
    let mut env = stamped_env();
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let sealed = seal_acknowledged_prefix(&env, &head).await;
    let (claimed, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let mut publisher =
        LivenessRenewer::new(SECOND, "zone-b", "127.0.0.1:1234", SECOND_STAMP).unwrap();
    publisher.renew(&env).await.unwrap();

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        take_over(&env, replica, &first_source(&sealed)).await,
        Err(FencedRestoreError::Replica(ReplError::Coord(
            CoordError::OwnerStillLive { .. }
        )))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (claimed, token)
    );
    assert_empty_journal(&env.log).await;
}

#[tokio::test]
async fn ordinary_recovery_ignores_a_late_activation_upload_from_an_abandoned_claim() {
    let mut env = stamped_env();
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let sealed = write_and_seal(&env.store, &head, &frames).await;
    let (abandoned, _) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        take_over(&env, replica, &first_source(&sealed))
            .await
            .unwrap(),
        FailoverOutcome::BecameOwner {
            barrier_pos: LogPosition(3),
            ..
        }
    ));

    // A pending PUT from the abandoned boot arrives after the winner activated.
    let stale_prefix = [
        frames[0].clone(),
        frames[1].clone(),
        write_frame(3, 1, 1),
        barrier_frame(4, 2, 1),
    ];
    put_upload(&env.store, abandoned.epoch, log_entries(&stale_prefix)).await;
    env.node_id = "node-d";
    env.boot = NonZeroU64::new(SECOND_STAMP + 2);
    env.log = MemoryLogDevice::default();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        takeover_and_activate(
            &env,
            env.node_id,
            PARTITION,
            &mut LivenessTracker::default(),
            &mut StormGuard::default(),
            Duration::ZERO,
            replica,
        )
        .await
        .unwrap(),
        FailoverOutcome::BecameOwner {
            barrier_pos: LogPosition(4),
            ..
        }
    ));
    let expected = [
        frames[0].clone(),
        frames[1].clone(),
        barrier_frame(3, 3, 1),
        barrier_frame(4, 4, 3),
    ];
    assert_eq!(
        env.log.read(LogPosition(1), 4).await.unwrap(),
        log_entries(&expected)
    );
}

fn log_entries(frames: &[Bytes]) -> Vec<LogEntry> {
    frames
        .iter()
        .map(|frame| stle_to_log_entry(frame).unwrap().1)
        .collect()
}
