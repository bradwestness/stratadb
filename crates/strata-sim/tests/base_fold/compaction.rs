use std::pin::pin;
use std::task::{Context, Waker};
use std::time::Duration;

use strata_node::coord::{CoordError, LivenessRenewer};
use strata_node::sst::manifest::CompactionError;

use super::*;

#[path = "compaction/fencing.rs"]
mod fencing;
#[path = "compaction/verification.rs"]
mod verification;

pub(super) async fn overlapping_base() -> (
    PausedEnv,
    PartitionDocumentStore,
    ManifestScope,
    ManifestSnapshot,
) {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "overlap").await;
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    let mut promote = store
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    promote.publish().await.unwrap();
    documents
        .delete(
            &env,
            DeleteRequest {
                key: key("overlap"),
                if_version: None,
                idempotency_key: Some("delete-once".to_owned()),
            },
        )
        .await
        .unwrap();
    let folded = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    (env, documents, scope, folded)
}

#[tokio::test]
async fn an_idle_base_allocates_no_compaction_version() {
    let (env, documents, scope) = open().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    assert!(
        store
            .reserve_compaction(documents.owner().head())
            .await
            .unwrap()
            .is_none()
    );
    assert!(store.load().await.unwrap().is_none());
}

#[tokio::test]
async fn an_ambiguous_compaction_retries_its_exact_tables_and_prefix() {
    let (env, documents, scope, folded) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    let mut compaction = store
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    let reserved = compaction.version();
    env.store.pause(Pause::LoseVisibilityReply);
    assert!(matches!(
        compaction.publish().await,
        Err(CompactionError::Manifest(ManifestError::Ambiguous(_)))
    ));
    assert_eq!(
        store
            .load()
            .await
            .unwrap()
            .unwrap()
            .current
            .manifest_version,
        folded.current.manifest_version
    );
    let paths = sst_paths(&env).await;
    assert_eq!(paths.len(), 3);

    let compacted = compaction.publish().await.unwrap();
    assert_eq!(compacted.current.manifest_version, reserved.get());
    let before = folded.manifest.unwrap();
    let after = compacted.manifest.unwrap();
    assert_eq!(after.applied_hlc_us, before.applied_hlc_us);
    assert_eq!(after.applied_position, before.applied_position);
    assert_eq!(after.folded_replay, before.folded_replay);
    assert_eq!(sst_paths(&env).await, paths);
    let base = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(
        base.get(&key("overlap")).await.unwrap().unwrap().value,
        None
    );
}

#[tokio::test]
async fn a_fold_which_advances_the_source_during_preparation_blocks_reservation() {
    let (env, mut documents, scope, _) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    let head = documents.owner().head().clone();
    env.store.pause(Pause::BeforeTableRead);
    let mut reserve = pin!(store.reserve_compaction(&head));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        _ = &mut reserve => panic!("compaction finished preparing before the read pause"),
    }

    write_document(&env, &mut documents, "new-fold").await;
    let later = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    env.store.release.notify_one();
    assert!(matches!(
        reserve.await,
        Err(CompactionError::Manifest(ManifestError::Conflict))
    ));
    assert_eq!(store.load().await.unwrap().unwrap().current, later.current);
}

#[tokio::test]
async fn a_fold_winning_visibility_makes_the_rejected_compaction_conflict() {
    let (env, mut documents, scope, _) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    let mut compaction = store
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    env.store.pause(Pause::BeforeVisibilityDispatch);
    {
        let mut publish = pin!(compaction.publish());
        tokio::select! {
            biased;
            () = env.store.reached.notified() => {}
            result = &mut publish => panic!("publication completed before the dispatch pause: {result:?}"),
        }
        write_document(&env, &mut documents, "winning-fold").await;
        let folded = documents
            .capture_fold()
            .unwrap()
            .publish(&env)
            .await
            .unwrap()
            .unwrap();
        env.store.release.notify_one();
        assert!(matches!(
            publish.await,
            Err(CompactionError::Manifest(ManifestError::Conflict))
        ));
        assert_eq!(store.load_current().await.unwrap().unwrap(), folded.current);
    }
    assert!(matches!(
        compaction.publish().await,
        Err(CompactionError::Manifest(ManifestError::Conflict))
    ));
}

#[tokio::test]
async fn a_changed_source_checksum_blocks_reservation_at_the_same_version() {
    let (env, documents, scope, mut folded) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    env.store.pause(Pause::BeforeTableRead);
    let mut reserve = pin!(store.reserve_compaction(documents.owner().head()));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        _ = &mut reserve => panic!("compaction finished preparing before the read pause"),
    }

    folded.manifest.as_mut().unwrap().levels[0].clear();
    let old = folded.current.clone();
    replace_manifest(&env, &scope, folded).await;
    env.store.release.notify_one();
    assert!(matches!(
        reserve.await,
        Err(CompactionError::Manifest(ManifestError::Conflict))
    ));
    let current = store.load().await.unwrap().unwrap().current;
    assert_eq!(current.manifest_version, old.manifest_version);
    assert_eq!(current.reserved_through, old.reserved_through);
    assert_ne!(current.manifest_crc32c, old.manifest_crc32c);
}

#[tokio::test]
async fn a_durable_promise_change_during_compaction_upload_blocks_publication() {
    let (env, documents, scope, folded) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    let mut compaction = store
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    env.store.pause(Pause::TableCreated);
    let mut publish = pin!(compaction.publish());
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut publish => panic!("compaction finished before the upload pause: {result:?}"),
    }
    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    env.store.release.notify_one();
    assert!(matches!(
        publish.await,
        Err(CompactionError::Manifest(ManifestError::ReplicaPromise(
            Epoch(2)
        )))
    ));
    assert_eq!(
        store.load().await.unwrap().unwrap().manifest,
        folded.manifest
    );
}

#[tokio::test]
async fn an_in_progress_promise_blocks_compaction_reservation() {
    let (env, documents, scope, folded) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    let head = documents.owner().head();
    stall_promise(&env);
    let mut promise = pin!(fence_local_promised_epoch(&env, Epoch(2)));
    assert!(
        promise
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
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
    assert!(matches!(
        store.reserve_compaction(head).await,
        Err(CompactionError::Manifest(ManifestError::PromiseBusy))
    ));
    assert_eq!(store.load_current().await.unwrap().unwrap(), folded.current);

    env.clock().world().advance(Duration::from_millis(100));
    promise.await.unwrap();
    assert!(matches!(
        store.reserve_compaction(head).await,
        Err(CompactionError::Manifest(ManifestError::ReplicaPromise(
            Epoch(2)
        )))
    ));
    assert_eq!(store.load_current().await.unwrap().unwrap(), folded.current);
}

#[tokio::test]
async fn compaction_retries_prepared_objects_after_a_busy_promise_at_visibility() {
    let (env, documents, scope, folded) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    let mut compaction = store
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    let reserved = store.load_current().await.unwrap().unwrap();
    env.store.pause(Pause::TableCreated);
    {
        let mut publish = pin!(compaction.publish());
        tokio::select! {
            biased;
            () = env.store.reached.notified() => {}
            result = &mut publish => panic!("compaction finished before the upload pause: {result:?}"),
        }
        stall_promise(&env);
        let mut promise = pin!(fence_local_promised_epoch(&env, Epoch(2)));
        assert!(
            promise
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        env.store.release.notify_one();
        assert!(matches!(
            publish.await,
            Err(CompactionError::Manifest(ManifestError::PromiseBusy))
        ));
        assert_eq!(store.load_current().await.unwrap().unwrap(), reserved);
        // Dropping the pending simulated write here leaves the existing promise intact.
    }

    let paths = sst_paths(&env).await;
    let version = compaction.version();
    let published = compaction.publish().await.unwrap();
    assert_eq!(published.current.manifest_version, version.get());
    assert_eq!(
        published.manifest.unwrap().folded_replay,
        folded.manifest.unwrap().folded_replay
    );
    assert_eq!(sst_paths(&env).await, paths);
}

fn stall_promise(env: &PausedEnv) {
    let log = env.log_device().unwrap();
    log.set_faults(strata_sim::LogFaults {
        sync_delay_ms: 100,
        ..log.faults()
    });
}

#[tokio::test]
async fn a_new_promise_blocks_compaction_reservation_waiting_for_dispatch() {
    let (env, documents, scope, _) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    let path = scope.current_path().unwrap();
    let before = env.store.get(&path, None).await.unwrap();
    env.store.pause(Pause::BeforeReservationDispatch);
    let mut reserve = pin!(store.reserve_compaction(documents.owner().head()));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        _ = &mut reserve => panic!("reservation completed before the dispatch pause"),
    }

    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    env.store.release.notify_one();
    assert!(matches!(
        reserve.await,
        Err(CompactionError::Manifest(ManifestError::ReplicaPromise(
            Epoch(2)
        )))
    ));
    let after = env.store.get(&path, None).await.unwrap();
    assert_eq!(after.token, before.token);
    assert_eq!(after.bytes, before.bytes);
}

#[tokio::test]
async fn a_new_promise_blocks_compaction_visibility_waiting_for_dispatch() {
    let (env, documents, scope, folded) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    let mut compaction = store
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    let path = scope.current_path().unwrap();
    let before = env.store.get(&path, None).await.unwrap();
    env.store.pause(Pause::BeforeVisibilityDispatch);
    let mut publish = pin!(compaction.publish());
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut publish => panic!("publication completed before the dispatch pause: {result:?}"),
    }

    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    env.store.release.notify_one();
    assert!(matches!(
        publish.await,
        Err(CompactionError::Manifest(ManifestError::ReplicaPromise(
            Epoch(2)
        )))
    ));
    let after = env.store.get(&path, None).await.unwrap();
    assert_eq!(after.token, before.token);
    assert_eq!(after.bytes, before.bytes);
    assert_eq!(
        store.load().await.unwrap().unwrap().manifest,
        folded.manifest
    );
}

#[tokio::test]
async fn a_new_boot_fences_pending_compaction_reservation_and_visibility() {
    for point in [
        Pause::BeforeReservationDispatch,
        Pause::BeforeVisibilityDispatch,
    ] {
        let (env, documents, scope, folded) = overlapping_base().await;
        let store = ManifestStore::new(&env, scope.clone()).unwrap();
        let head = documents.owner().head();
        let mut compaction = match point {
            Pause::BeforeVisibilityDispatch => store.reserve_compaction(head).await.unwrap(),
            _ => None,
        };
        let prior = store.load_current().await.unwrap().unwrap();
        let path = scope.current_path().unwrap();
        let token = env.store.head(&path).await.unwrap().token;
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

        env.store.pause(Pause::LoseFenceReply);
        LivenessRenewer::new(OWNER, "a", "http://127.0.0.1:7400", 2)
            .unwrap()
            .renew(&env)
            .await
            .unwrap();
        assert_ne!(env.store.head(&path).await.unwrap().token, token);
        let local = env
            .log_device()
            .unwrap()
            .load_meta()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(local.promised_epoch, head.epoch);
        env.store.release.notify_one();
        assert!(matches!(
            attempt.await,
            Err(CompactionError::Manifest(ManifestError::Conflict))
        ));
        assert!(matches!(
            store.reserve_compaction(head).await,
            Err(CompactionError::Manifest(ManifestError::Coordination(
                CoordError::SupersededBoot { boot: 1, .. }
            )))
        ));
        let after = store.load().await.unwrap().unwrap();
        assert_eq!(after.manifest, folded.manifest);
        assert_eq!(after.current.reserved_through, prior.reserved_through);
        assert_eq!(after.current.manifest_crc32c, prior.manifest_crc32c);
    }
}

#[tokio::test]
async fn cancelling_compaction_before_visibility_dispatch_leaves_no_ambiguous_attempt() {
    let (env, documents, scope, _) = overlapping_base().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    let mut compaction = store
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    let reserved = store.load_current().await.unwrap().unwrap();
    env.store.pause(Pause::BeforeVisibilityDispatch);
    {
        let mut publish = pin!(compaction.publish());
        tokio::select! {
            biased;
            () = env.store.reached.notified() => {}
            result = &mut publish => panic!("publication completed before the dispatch pause: {result:?}"),
        }
    }
    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    assert!(matches!(
        compaction.publish().await,
        Err(CompactionError::Manifest(ManifestError::ReplicaPromise(
            Epoch(2)
        )))
    ));
    assert_eq!(store.load_current().await.unwrap().unwrap(), reserved);
}
