use std::pin::Pin;

use super::*;

mod creation;

async fn wait_for_pause(
    env: &TestEnv,
    publication: Pin<&mut impl Future<Output = Result<ManifestSnapshot, ManifestError>>>,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            biased;
            result = publication => panic!("publication completed before the store paused it: {result:?}"),
            () = env.objects.current_paused.notified() => {}
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn conditional_retry_recovers_publication_after_later_reservation() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let first = writer.reserve().await.unwrap();
    env.objects
        .retry_current_write
        .store(true, Ordering::Release);
    env.objects
        .hold_current_reply
        .store(true, Ordering::Release);
    let mut publication = Box::pin(first.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;
    let second = writer.reserve().await.unwrap();
    env.objects.continue_current.notify_one();

    let confirmed = publication.await.unwrap();
    assert_eq!(confirmed.current.manifest_version, first.version().get());
    assert_eq!(confirmed.current.reserved_through, second.version().get());
    assert_eq!(confirmed.current.applied_position, LogPosition(10));
    second.publish(LogPosition(11), 901, vec![]).await.unwrap();
    let replay = first.publish(LogPosition(10), 900, vec![]).await.unwrap();
    assert_eq!(replay.current, confirmed.current);
    assert_eq!(replay.manifest, confirmed.manifest);
}

#[tokio::test]
async fn lost_publication_reply_recovers_after_successor_fence() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    env.objects
        .lose_current_reply
        .store(true, Ordering::Release);
    env.objects
        .hold_current_reply
        .store(true, Ordering::Release);
    let mut publication = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;
    let new_head = successor(&env).await;
    base.fence(&new_head).await.unwrap();
    env.objects.continue_current.notify_one();

    let confirmed = publication.await.unwrap();
    let replay = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    assert_eq!(confirmed.current, replay.current);
    assert_eq!(confirmed.current.writer_epoch, new_head.epoch);
    assert_eq!(
        confirmed.manifest.as_ref().unwrap().writer_epoch,
        head.epoch
    );
    assert_eq!(confirmed.manifest, replay.manifest);
}

#[tokio::test]
async fn superseded_publication_keeps_ambiguous_outcome_on_retry() {
    for conditional_retry in [false, true] {
        let (env, scope, head) = fixture().await;
        let current_path = scope.current_path().unwrap();
        let base = TestManifestStore::new(&env, scope).unwrap();
        let writer = base.fence(&head).await.unwrap();
        let first = writer.reserve().await.unwrap();
        env.objects
            .retry_current_write
            .store(conditional_retry, Ordering::Release);
        env.objects
            .lose_current_reply
            .store(!conditional_retry, Ordering::Release);
        env.objects
            .hold_current_reply
            .store(true, Ordering::Release);
        let mut publication = Box::pin(first.publish(LogPosition(10), 900, vec![]));
        wait_for_pause(&env, publication.as_mut()).await;
        let second = writer.reserve().await.unwrap();
        second.publish(LogPosition(11), 901, vec![]).await.unwrap();
        env.objects.continue_current.notify_one();

        assert!(
            matches!(publication.await, Err(ManifestError::Ambiguous(path)) if path == current_path)
        );
        assert!(matches!(
            first.publish(LogPosition(10), 900, vec![]).await,
            Err(ManifestError::Ambiguous(path)) if path == current_path
        ));
        assert_eq!(
            base.load().await.unwrap().unwrap().current.manifest_version,
            second.version().get()
        );
    }
}

#[tokio::test]
async fn confirmed_readback_survives_supersession_and_delayed_reply() {
    for conditional_retry in [false, true] {
        for fail_recovery_read in [false, true] {
            replay_after_successor_publication(conditional_retry, fail_recovery_read).await;
        }
    }
}

async fn replay_after_successor_publication(conditional_retry: bool, fail_recovery_read: bool) {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let first = writer.reserve().await.unwrap();
    env.objects
        .retry_current_write
        .store(conditional_retry, Ordering::Release);
    env.objects
        .lose_current_reply
        .store(!conditional_retry, Ordering::Release);
    env.objects
        .hold_current_reply
        .store(true, Ordering::Release);
    let mut publication = Box::pin(first.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;
    let confirmed = first.publish(LogPosition(10), 900, vec![]).await.unwrap();

    let successor = base.fence(&successor(&env).await).await.unwrap();
    let second = successor.reserve().await.unwrap();
    second.publish(LogPosition(11), 901, vec![]).await.unwrap();
    env.objects
        .fail_current_read
        .store(fail_recovery_read, Ordering::Release);
    env.objects.continue_current.notify_one();

    let recovered = publication.await.unwrap();
    assert_eq!(recovered.current, confirmed.current);
    assert_eq!(recovered.manifest, confirmed.manifest);
    env.objects
        .fail_current_read
        .store(fail_recovery_read, Ordering::Release);
    let replay = first.publish(LogPosition(10), 900, vec![]).await.unwrap();
    assert_eq!(replay.current, confirmed.current);
    assert_eq!(replay.manifest, confirmed.manifest);
    env.objects
        .fail_current_read
        .store(fail_recovery_read, Ordering::Release);
    let manifest_path = scope.manifest_path(first.version()).unwrap();
    assert!(matches!(
        first.publish(LogPosition(10), 901, vec![]).await,
        Err(ManifestError::ImmutableConflict(path)) if path == manifest_path
    ));
    assert_eq!(
        base.load().await.unwrap().unwrap().current.manifest_version,
        second.version().get()
    );
}

#[tokio::test]
async fn confirmed_visible_publication_survives_manifest_read_failure() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    let confirmed = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();

    base.fence(&successor(&env).await).await.unwrap();
    env.objects
        .fail_manifest_read
        .store(true, Ordering::Release);
    let replay = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    assert_eq!(replay.current, confirmed.current);
    assert_eq!(replay.manifest, confirmed.manifest);
    env.objects
        .fail_manifest_read
        .store(true, Ordering::Release);
    let path = scope.manifest_path(reserved.version()).unwrap();
    assert!(matches!(
        reserved.publish(LogPosition(10), 901, vec![]).await,
        Err(ManifestError::ImmutableConflict(found)) if found == path
    ));
}

#[tokio::test]
async fn lost_reply_readback_reports_corrupt_manifest_bytes() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    env.objects
        .lose_current_reply
        .store(true, Ordering::Release);
    env.objects
        .hold_current_reply
        .store(true, Ordering::Release);
    let mut publication = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;
    let confirmed = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();

    let path = scope.manifest_path(reserved.version()).unwrap();
    let object = env.objects.get(&path, None).await.unwrap();
    let mut changed = confirmed.manifest.unwrap();
    changed.applied_hlc_us += 1;
    env.objects
        .put(
            &path,
            Bytes::from(serde_json::to_vec(&changed).unwrap()),
            PutMode::Update(object.token),
        )
        .await
        .unwrap();
    env.objects.continue_current.notify_one();

    assert!(matches!(base.load().await, Err(ManifestError::Checksum(found)) if found == path));
    assert!(matches!(publication.await, Err(ManifestError::Checksum(found)) if found == path));
    assert!(matches!(
        reserved.publish(LogPosition(10), 901, vec![]).await,
        Err(ManifestError::Checksum(found)) if found == path
    ));
}

#[tokio::test]
async fn confirmed_receipt_does_not_hide_corrupt_current_on_recovery() {
    let (env, scope, head) = fixture().await;
    let current_path = scope.current_path().unwrap();
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    env.objects
        .lose_current_reply
        .store(true, Ordering::Release);
    env.objects
        .hold_current_reply
        .store(true, Ordering::Release);
    let mut publication = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;
    reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();

    let object = env.objects.get(&current_path, None).await.unwrap();
    env.objects
        .put(
            &current_path,
            Bytes::from_static(b"{"),
            PutMode::Update(object.token),
        )
        .await
        .unwrap();
    env.objects.continue_current.notify_one();

    assert!(matches!(publication.await, Err(ManifestError::Json(_))));
}

#[tokio::test]
async fn successful_cas_receipt_survives_supersession() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let first = writer.reserve().await.unwrap();
    let confirmed = first.publish(LogPosition(10), 900, vec![]).await.unwrap();
    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(11), 901, vec![])
        .await
        .unwrap();

    let replay = first.publish(LogPosition(10), 900, vec![]).await.unwrap();
    assert_eq!(replay.current, confirmed.current);
    assert_eq!(replay.manifest, confirmed.manifest);
}

#[tokio::test]
async fn successor_activation_leaves_a_pending_publication_ambiguous_until_fenced() {
    for fence_before_commit in [false, true] {
        let (env, scope, head) = fixture().await;
        let current_path = scope.current_path().unwrap();
        let base = TestManifestStore::new(&env, scope).unwrap();
        let writer = base.fence(&head).await.unwrap();
        let reserved = writer.reserve().await.unwrap();
        env.objects
            .hold_current_write
            .store(true, Ordering::Release);
        let mut publication = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
        wait_for_pause(&env, publication.as_mut()).await;

        let new_head = successor(&env).await;
        assert!(matches!(
            reserved.publish(LogPosition(10), 900, vec![]).await,
            Err(ManifestError::Ambiguous(path)) if path == current_path
        ));
        if fence_before_commit {
            let successor = base.fence(&new_head).await.unwrap();
            assert!(matches!(
                reserved.publish(LogPosition(10), 900, vec![]).await,
                Err(ManifestError::Fenced(Epoch(1)))
            ));
            successor
                .reserve()
                .await
                .unwrap()
                .publish(LogPosition(11), 901, vec![])
                .await
                .unwrap();
            env.objects.continue_current.notify_one();
            assert!(matches!(publication.await, Err(ManifestError::Conflict)));
            assert!(matches!(
                reserved.publish(LogPosition(10), 900, vec![]).await,
                Err(ManifestError::Fenced(Epoch(1)))
            ));
        } else {
            env.objects.continue_current.notify_one();
            let published = publication.await.unwrap();
            base.fence(&new_head).await.unwrap();
            let retry = reserved
                .publish(LogPosition(10), 900, vec![])
                .await
                .unwrap();
            assert_eq!(retry.manifest, published.manifest);
        }
    }
}

#[tokio::test]
async fn a_definite_rejection_does_not_clear_another_publications_pending_write() {
    let (env, scope, head) = fixture().await;
    let current_path = scope.current_path().unwrap();
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    env.objects
        .hold_current_write
        .store(true, Ordering::Release);
    let mut publication = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;

    env.objects
        .reject_current_write
        .store(true, Ordering::Release);
    assert!(matches!(
        reserved.publish(LogPosition(10), 900, vec![]).await,
        Err(ManifestError::Ambiguous(path)) if path == current_path
    ));
    successor(&env).await;
    assert!(matches!(
        reserved.publish(LogPosition(10), 900, vec![]).await,
        Err(ManifestError::Ambiguous(path)) if path == current_path
    ));
    env.objects.continue_current.notify_one();
    publication.await.unwrap();
}

#[tokio::test]
async fn failed_retry_readback_preserves_publication_ambiguity() {
    let (env, scope, head) = fixture().await;
    let current_path = scope.current_path().unwrap();
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    env.objects
        .lose_current_reply
        .store(true, Ordering::Release);
    env.objects
        .hold_current_reply
        .store(true, Ordering::Release);
    let mut publication = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;

    env.objects.fail_current_read.store(true, Ordering::Release);
    env.objects.continue_current.notify_one();
    assert!(matches!(
        publication.await,
        Err(ManifestError::Ambiguous(path)) if path == current_path
    ));
    for failure in [
        &env.objects.fail_current_read,
        &env.objects.fail_manifest_read,
    ] {
        failure.store(true, Ordering::Release);
        assert!(matches!(
            reserved.publish(LogPosition(10), 900, vec![]).await,
            Err(ManifestError::Ambiguous(path)) if path == current_path
        ));
    }
    assert!(matches!(
        reserved.publish(LogPosition(10), 901, vec![]).await,
        Err(ManifestError::ImmutableConflict(_))
    ));
    let mut snapshot = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    let object = env.objects.get(&current_path, None).await.unwrap();
    snapshot.current.manifest_crc32c = snapshot.current.manifest_crc32c.map(|crc| crc ^ 1);
    let bytes = Bytes::from(serde_json::to_vec(&snapshot.current).unwrap());
    env.objects
        .put(&current_path, bytes, PutMode::Update(object.token))
        .await
        .unwrap();
    assert!(matches!(
        reserved.publish(LogPosition(10), 900, vec![]).await,
        Err(ManifestError::Checksum(path)) if path == scope.manifest_path(reserved.version()).unwrap()
    ));
}

#[tokio::test]
async fn a_cancelled_publication_can_remain_ambiguous_after_supersession() {
    let (env, scope, head) = fixture().await;
    let current_path = scope.current_path().unwrap();
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    env.objects
        .hold_current_reply
        .store(true, Ordering::Release);
    let mut publication = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
    wait_for_pause(&env, publication.as_mut()).await;
    drop(publication);

    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(11), 901, vec![])
        .await
        .unwrap();
    assert!(matches!(
        reserved.publish(LogPosition(10), 900, vec![]).await,
        Err(ManifestError::Ambiguous(path)) if path == current_path
    ));
}
