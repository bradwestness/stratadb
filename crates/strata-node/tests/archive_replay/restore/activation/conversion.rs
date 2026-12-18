use strata_node::archive::SealedPlanError;

use super::*;

#[tokio::test]
async fn planning_rejects_a_pending_archive_floor_over_the_replay_limit() {
    let store = MemoryObjectStore::default();
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(65_536));
    let token = create_head(&store, &head).await.unwrap();
    let claim = head
        .next_takeover_with_node_epoch(
            SECOND,
            SECOND_STAMP,
            head.revision + 1,
            Some(ArchiveFenceRef {
                survivor_node: head.owner.clone(),
                next_seq: 65_538,
            }),
        )
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &claim).await.unwrap()
    else {
        panic!("expected interrupted ordinary claim");
    };
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    assert!(matches!(
        plan_sealed_recovery(&snapshot, LogPoint::default(), &[]).await,
        Err(SealedPlanError::ReplayLimit {
            required: 65_537,
            limit: 65_536,
        })
    ));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), (head, token));
}

#[tokio::test]
async fn short_seal_preserves_the_ordinary_claim_and_its_archive_floor() {
    let env = stamped_env();
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let sealed = write_and_seal(&env.store, &head, &prefix).await;
    let claimed = head
        .next_takeover_with_node_epoch(
            SECOND,
            SECOND_STAMP,
            3,
            Some(ArchiveFenceRef {
                survivor_node: NODE.into(),
                next_seq: 4,
            }),
        )
        .unwrap();
    let HeadCasOutcome::Committed {
        head: claimed,
        token,
    } = cas_update_head(&env.store, &token, &claimed).await.unwrap()
    else {
        panic!("expected an ordinary claim");
    };
    let mut uploaded = log_entries(&prefix);
    uploaded.extend(log_entries(&[write_frame(3, 1, 1)]));
    put_upload(&env.store, head.epoch, uploaded.clone()).await;

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        take_over(&env, replica, &first_source(&sealed)).await,
        Err(FencedRestoreError::ArchiveFenceCoverage(LogPosition(3)))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (claimed, token)
    );
    assert_empty_journal(&env.log).await;
    assert!(matches!(
        ordinary_takeover(&env).await.unwrap(),
        FailoverOutcome::AlreadyOwner {
            commit_index: LogPosition(4),
            ..
        }
    ));
    assert_eq!(env.log.read(LogPosition(1), 3).await.unwrap(), uploaded);
}

#[tokio::test]
async fn incompatible_staged_barrier_preserves_ordinary_activation_retry() {
    let env = stamped_env();
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let sealed = write_and_seal(&env.store, &head, &prefix).await;
    let (claimed, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let mut staged = log_entries(&prefix);
    staged.extend(log_entries(&[write_frame(3, 1, 1), barrier_frame(4, 2, 1)]));
    env.log.append(None, &staged).await.unwrap();
    put_upload(&env.store, claimed.epoch, staged.clone()).await;

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    assert!(matches!(
        take_over(&env, replica, &first_source(&sealed)).await,
        Err(FencedRestoreError::StagedActivationMismatch(LogPosition(4)))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (claimed, token)
    );
    assert_eq!(env.log.read(LogPosition(1), 5).await.unwrap(), staged);
    assert!(matches!(
        ordinary_takeover(&env).await.unwrap(),
        FailoverOutcome::AlreadyOwner {
            commit_index: LogPosition(4),
            ..
        }
    ));
}

#[tokio::test]
async fn matching_staged_barrier_and_uploads_can_finish_sealed_activation() {
    let env = stamped_env();
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let sealed = write_and_seal(&env.store, &head, &frames).await;
    let (claimed, _) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let mut staged = log_entries(&frames);
    staged.extend(log_entries(&[barrier_frame(3, 2, 1)]));
    env.log.append(None, &staged).await.unwrap();
    put_upload(&env.store, claimed.epoch, staged[..2].to_vec()).await;
    put_upload(&env.store, claimed.epoch, staged[2..].to_vec()).await;

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let FailoverOutcome::AlreadyOwner {
        owner,
        commit_index,
    } = take_over(&env, replica, &first_source(&sealed))
        .await
        .unwrap()
    else {
        panic!("expected activation of the staged barrier");
    };
    assert_eq!(commit_index, LogPosition(3));
    assert_eq!(owner.head().revision, claimed.revision + 2);
    assert_eq!(env.log.read(LogPosition(1), 4).await.unwrap(), staged);
}

#[tokio::test]
async fn corrected_sealed_plan_can_retry_against_a_partial_activation_upload() {
    let env = stamped_env();
    let first = acknowledged_head();
    let token = create_head(&env.store, &first).await.unwrap();
    let wrong = [barrier_frame(1, 1, 0), retired::conflicting_write()];
    let first_seal = write_and_seal(&env.store, &first, &wrong).await;

    let (second, token) = activate_successor(&env.store, &first, &token, "node-c", 20, 3).await;
    let correct = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let second_seal = write_and_seal(&env.store, &second, &correct).await;

    let (third, token) = activate_successor(&env.store, &second, &token, "node-d", 21, 4).await;
    let tail = [barrier_frame(3, 2, 1), barrier_frame(4, 3, 2)];
    let third_seal = write_and_seal(&env.store, &third, &tail).await;
    let (claimed, token) = claim(&env.store, &third, &token, SECOND, SECOND_STAMP).await;
    put_upload(&env.store, claimed.epoch, log_entries(&correct)).await;

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let plan = |cursor, owner| {
        [
            selected_source(cursor, owner, Some(LogPosition(2))),
            selected_source(&third_seal, &third, None),
        ]
    };
    assert!(matches!(
        take_over(&env, Arc::clone(&replica), &plan(&first_seal, &first)).await,
        Err(FencedRestoreError::ActivationUploadMismatch(LogPosition(2)))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (claimed, token)
    );
    assert_empty_journal(&env.log).await;
    assert!(matches!(
        take_over(&env, replica, &plan(&second_seal, &second))
            .await
            .unwrap(),
        FailoverOutcome::AlreadyOwner {
            commit_index: LogPosition(5),
            ..
        }
    ));
    assert_eq!(
        env.log.read(LogPosition(1), 2).await.unwrap(),
        log_entries(&correct)
    );
}

async fn activate_successor(
    store: &MemoryObjectStore,
    owner: &PartitionHead,
    token: &VersionToken,
    node: &str,
    stamp: u64,
    position: u64,
) -> (PartitionHead, VersionToken) {
    let (claimed, token) = claim(store, owner, token, node, stamp).await;
    let active = activate_a5(&claimed, claimed.revision + 1, LogPosition(position));
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, &token, &active).await.unwrap()
    else {
        panic!("expected activation");
    };
    (head, token)
}

fn selected_source<'a>(
    cursor: &'a ArchiveFenceCursor<'a, MemoryObjectStore>,
    owner: &PartitionHead,
    through: Option<LogPosition>,
) -> FencedRecoverySource<'a, MemoryObjectStore> {
    FencedRecoverySource::new(
        cursor,
        CLASS,
        ArchiveIncarnation {
            node_id: owner.owner.clone(),
            node_epoch: owner.owner_node_epoch,
        },
        through,
    )
}

#[tokio::test]
async fn replacement_boot_routes_by_local_barrier_and_prior_incarnation_liveness() {
    check_replacement_boot(false, true).await;
    check_replacement_boot(false, false).await;
    check_replacement_boot(true, false).await;
}

async fn check_replacement_boot(intact: bool, old_boot_live: bool) {
    let mut env = stamped_env();
    env.node_id = NODE;
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let sealed = write_and_seal(&env.store, &head, &frames).await;
    if old_boot_live {
        let mut publisher =
            LivenessRenewer::new(NODE, "zone-a", "127.0.0.1:1234", NODE_EPOCH).unwrap();
        publisher.renew(&env).await.unwrap();
    }
    if intact {
        env.log.append(None, &log_entries(&frames)).await.unwrap();
    }
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let outcome = take_over(&env, replica, &first_source(&sealed)).await;
    if old_boot_live {
        assert!(matches!(
            outcome,
            Err(FencedRestoreError::Replica(ReplError::Coord(
                CoordError::OwnerStillLive { .. }
            )))
        ));
        assert_eq!(
            load_head(&env.store, PARTITION).await.unwrap(),
            (head, token)
        );
        assert_empty_journal(&env.log).await;
        return;
    }
    let owner = match outcome.unwrap() {
        FailoverOutcome::AlreadyOwner {
            owner,
            commit_index: LogPosition(3),
        } if intact => owner,
        FailoverOutcome::BecameOwner {
            owner,
            barrier_pos: LogPosition(3),
            ..
        } if !intact => owner,
        _ => panic!("expected activation through the appropriate recovery path"),
    };
    assert_eq!(owner.head().epoch, Epoch(2));
    assert_eq!(owner.head().owner_node_epoch, SECOND_STAMP);
    assert!(owner.head().activated);
    assert_eq!(
        env.log.read(LogPosition(1), 2).await.unwrap(),
        log_entries(&frames)
    );
}
