use super::*;

#[tokio::test]
async fn indeterminate_create_readback_respects_publication_receipts_and_corruption() {
    for (confirm_hlc, corrupt) in [
        (Some(900), false),
        (Some(901), false),
        (Some(900), true),
        (None, false),
    ] {
        let (env, scope, head) = fixture().await;
        let base = TestManifestStore::new(&env, scope.clone()).unwrap();
        let writer = base.fence(&head).await.unwrap();
        let reserved = writer.reserve().await.unwrap();
        let path = scope.manifest_path(reserved.version()).unwrap();
        env.objects
            .lose_manifest_reply
            .store(true, Ordering::Release);
        env.objects
            .hold_manifest_write
            .store(true, Ordering::Release);
        let mut delayed = Box::pin(reserved.publish(LogPosition(10), 900, vec![]));
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                biased;
                result = &mut delayed => panic!("publication completed before its create was paused: {result:?}"),
                () = env.objects.manifest_paused.notified() => {}
            }
        }).await.unwrap();

        let confirmed = if let Some(hlc) = confirm_hlc {
            Some(
                reserved
                    .publish(LogPosition(10), hlc, vec![])
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        env.objects
            .corrupt_manifest_read
            .store(corrupt, Ordering::Release);
        env.objects
            .fail_manifest_read
            .store(!corrupt, Ordering::Release);
        env.objects.continue_manifest.notify_one();
        let result = delayed.await;
        match (confirmed, corrupt) {
            (_, true) => assert!(matches!(
                result,
                Err(ManifestError::Store(StoreError::Corrupt { path: found, .. })) if found == path
            )),
            (Some(confirmed), false) if confirm_hlc == Some(900) => {
                let recovered = result.unwrap();
                assert_eq!(recovered.current, confirmed.current);
                assert_eq!(recovered.manifest, confirmed.manifest);
            }
            (Some(_), false) => assert!(matches!(
                result,
                Err(ManifestError::ImmutableConflict(found)) if found == path
            )),
            (None, false) => assert!(matches!(
                result,
                Err(ManifestError::Ambiguous(found)) if found == path
            )),
        }
    }
}
