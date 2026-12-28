use strata_node::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, FenceError, FenceRetention, FenceStep, TakeoverSnapshot,
};
use strata_node::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessTracker, StormGuard};
use strata_substrate::StoreError;

use super::*;

#[tokio::test]
async fn checked_retirement_fences_pending_compaction() {
    for point in [
        Pause::BeforeReservationDispatch,
        Pause::BeforeVisibilityDispatch,
    ] {
        let (env, documents, scope, folded) = overlapping_base().await;
        let store = ManifestStore::new(&env, scope).unwrap();
        let head = documents.owner().head();
        LivenessRenewer::new(OWNER, "a", "http://127.0.0.1:7400", 1)
            .unwrap()
            .renew(&env)
            .await
            .unwrap();
        let mut compaction = match point {
            Pause::BeforeVisibilityDispatch => store.reserve_compaction(head).await.unwrap(),
            _ => None,
        };
        let before = store.load_current().await.unwrap().unwrap();
        env.store.pause(point);
        let mut attempt = pin!(async {
            match &mut compaction {
                Some(compaction) => compaction.publish().await.map(|_| ()),
                None => store.reserve_compaction(head).await.map(|_| ()),
            }
        });
        tokio::select! {
            biased;
            () = env.store.reached.notified() => {}
            result = &mut attempt => panic!("compaction completed before dispatch pause: {result:?}"),
        }

        seal_expired_owner_gap(&env, head).await;
        assert_eq!(
            env.log_device()
                .unwrap()
                .load_meta()
                .await
                .unwrap()
                .unwrap()
                .promised_epoch,
            head.epoch
        );
        env.store.release.notify_one();
        assert!(matches!(
            attempt.await,
            Err(CompactionError::Manifest(ManifestError::Conflict))
        ));
        let after = store.load().await.unwrap().unwrap();
        assert_eq!(after.manifest, folded.manifest);
        assert_eq!(after.current.reserved_through, before.reserved_through);
        assert_eq!(after.current.manifest_crc32c, before.manifest_crc32c);
    }
}

async fn seal_expired_owner_gap(env: &PausedEnv, head: &PartitionHead) {
    let (snapshot, mut tracker, mut cursor) = expired_stream(env, head).await;
    assert!(matches!(
        cursor
            .next_if_expired(
                &snapshot,
                head.epoch,
                &mut tracker,
                &mut StormGuard::default(),
                env.clock()
            )
            .await
            .unwrap(),
        FenceStep::Sealed { .. }
    ));
}

async fn expired_stream<'a>(
    env: &'a PausedEnv,
    head: &PartitionHead,
) -> (
    TakeoverSnapshot<'a, paused_store::PausedStore>,
    LivenessTracker,
    ArchiveFenceCursor<'a, paused_store::PausedStore>,
) {
    let store = env.primary_store();
    let snapshot = TakeoverSnapshot::load(store, &head.partition_id)
        .await
        .unwrap();
    let mut tracker = LivenessTracker::default();
    assert!(tracker.poll_node(store, OWNER, env.clock()).await.unwrap());
    env.clock().world().advance(DEFAULT_LIVENESS_EXPIRY);
    let cursor = ArchiveFenceCursor::new(
        &head.partition_id,
        head.generation,
        head.retention_class,
        ArchiveIncarnation {
            node_id: OWNER.into(),
            node_epoch: head.owner_node_epoch,
        },
        Epoch(2),
        123,
        &FenceRetention::Protected(store),
    )
    .unwrap();
    (snapshot, tracker, cursor)
}

#[tokio::test]
async fn checked_retirement_refuses_to_seal_with_a_missing_registry_root() {
    let (env, documents, scope, folded) = overlapping_base().await;
    let manifests = ManifestStore::new(&env, scope).unwrap();
    let head = documents.owner().head();
    LivenessRenewer::new(OWNER, "a", "http://127.0.0.1:7400", 1)
        .unwrap()
        .renew(&env)
        .await
        .unwrap();
    let mut compaction = manifests.reserve_compaction(head).await.unwrap().unwrap();

    env.store.pause(Pause::VisibilityDispatched);
    let mut publish = pin!(compaction.publish());
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut publish => panic!("compaction completed before its visibility CAS: {result:?}"),
    }
    let root = ObjectPath::parse(format!("cluster/manifest-boots/{OWNER}/registry")).unwrap();
    env.store.delete(&root).await.unwrap();
    let (snapshot, mut tracker, mut cursor) = expired_stream(&env, head).await;

    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, head.epoch, &mut tracker, &mut StormGuard::default(), env.clock())
            .await,
        Err(FenceError::Coordination(CoordError::Codec(message)))
            if message.contains("missing manifest boot registry")
    ));
    assert!(matches!(
        env.store.head(&root).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        manifests.load().await.unwrap().unwrap().manifest,
        folded.manifest
    );
    env.store.release.notify_one();
    assert!(publish.await.is_ok());
}

#[tokio::test]
async fn a_retirement_scan_leaves_a_reservation_admitted_after_renewal_intact() {
    Box::pin(renewed_reservation_survives_retirement(
        Pause::BeforeFencePointerRead,
    ))
    .await;
}

#[tokio::test]
async fn a_retirement_scan_rechecks_renewal_after_a_pointer_conflict() {
    Box::pin(renewed_reservation_survives_retirement(
        Pause::BeforeReservationDispatch,
    ))
    .await;
}

async fn renewed_reservation_survives_retirement(pause: Pause) {
    let (env, documents, scope, _) = overlapping_base().await;
    let manifests = ManifestStore::new(&env, scope).unwrap();
    let head = documents.owner().head();
    let mut renewer = LivenessRenewer::new(OWNER, "a", "http://127.0.0.1:7400", 1).unwrap();
    renewer.renew(&env).await.unwrap();
    // Leave a pending reservation so the retirement CAS uses a pointer body
    // that the simulator can pause at the reservation-style dispatch boundary.
    assert!(manifests.reserve_compaction(head).await.unwrap().is_some());

    let (snapshot, mut tracker, mut cursor) = expired_stream(&env, head).await;
    let mut guard = StormGuard::default();
    env.store.pause(pause);
    let mut retire =
        pin!(cursor.next_if_expired(&snapshot, head.epoch, &mut tracker, &mut guard, env.clock()));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut retire => panic!("retirement completed before the fencing pause: {result:?}"),
    }
    renewer.renew(&env).await.unwrap();
    let mut compaction = manifests.reserve_compaction(head).await.unwrap().unwrap();
    let reserved = manifests.load_current().await.unwrap().unwrap();

    env.store.release.notify_one();
    let result = retire.await.unwrap();
    assert!(!matches!(result, FenceStep::Sealed { .. }));
    assert_eq!(manifests.load_current().await.unwrap().unwrap(), reserved);
    assert!(compaction.publish().await.is_ok());
}

#[tokio::test]
async fn renewal_reopens_admission_after_cancelled_retirement() {
    let (env, documents, scope, _) = overlapping_base().await;
    let manifests = ManifestStore::new(&env, scope).unwrap();
    let head = documents.owner().head();
    let mut renewer = LivenessRenewer::new(OWNER, "a", "http://127.0.0.1:7400", 1).unwrap();
    renewer.renew(&env).await.unwrap();

    let (snapshot, mut tracker, mut cursor) = expired_stream(&env, head).await;
    let mut guard = StormGuard::default();
    env.store.pause(Pause::BeforeRetirement);
    {
        let mut retire = pin!(cursor.next_if_expired(
            &snapshot,
            head.epoch,
            &mut tracker,
            &mut guard,
            env.clock()
        ));
        tokio::select! {
            biased;
            () = env.store.reached.notified() => {}
            result = &mut retire => panic!("retirement completed before heartbeat CAS: {result:?}"),
        }
        assert!(matches!(
            manifests.reserve_compaction(head).await,
            Err(CompactionError::Manifest(ManifestError::Coordination(
                CoordError::Store(StoreError::Unavailable(_))
            )))
        ));
    }
    renewer.renew(&env).await.unwrap();
    assert!(matches!(
        cursor
            .next_if_expired(&snapshot, head.epoch, &mut tracker, &mut guard, env.clock())
            .await,
        Err(FenceError::UploaderStillLive { incarnation: 1, .. })
    ));
    assert!(manifests.reserve_compaction(head).await.unwrap().is_some());
}

#[tokio::test]
async fn compaction_cannot_reserve_using_another_partitions_journal() {
    let primary = Arc::new(SimObjectStore::new(53, Redundancy::MultiZone));
    let (other, other_documents, _) = open_partition(&primary, PARTITION, 91).await;
    let (target, mut documents, scope) = open_partition(&primary, "target", 92).await;
    write_document(&target, &mut documents, "target-doc").await;
    let folded = documents
        .capture_fold()
        .unwrap()
        .publish(&target)
        .await
        .unwrap()
        .unwrap();
    let head = documents.owner().head();
    assert_eq!(other_documents.owner().head().epoch, head.epoch);
    fence_local_promised_epoch(&target, Epoch(2)).await.unwrap();

    let target_store = ManifestStore::new(&target, scope.clone()).unwrap();
    assert!(matches!(
        target_store.reserve_compaction(head).await,
        Err(CompactionError::Manifest(ManifestError::ReplicaPromise(
            Epoch(2)
        )))
    ));
    let wrong_store = ManifestStore::new(&other, scope).unwrap();
    assert!(matches!(
        wrong_store.reserve_compaction(head).await,
        Err(CompactionError::MissingJournal)
    ));
    assert_eq!(
        target_store.load_current().await.unwrap().unwrap(),
        folded.current
    );
}

#[tokio::test]
async fn a_definite_reservation_conflict_skips_pointer_readback() {
    let (env, mut documents, scope, _) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    let head = documents.owner().head().clone();
    env.store.pause(Pause::BeforeReservationDispatch);
    let mut reserve = pin!(store.reserve_compaction(&head));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        _ = &mut reserve => panic!("reservation completed before dispatch pause"),
    }
    write_document(&env, &mut documents, "winning-fold").await;
    let folded = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    env.store.fail_next_current_read();
    env.store.release.notify_one();

    assert!(matches!(
        reserve.await,
        Err(CompactionError::Manifest(ManifestError::Conflict))
    ));
    assert!(matches!(
        env.store.get(&scope.current_path().unwrap(), None).await,
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(store.load_current().await.unwrap().unwrap(), folded.current);
}
