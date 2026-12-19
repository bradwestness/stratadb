use super::*;

#[tokio::test]
async fn superseded_boot_cannot_read_compaction_inputs_through_a_live_capture() {
    let (env, documents, _, _) = overlapping_base().await;
    let capture = documents.capture_fold().unwrap();
    let epoch = documents.owner().head().epoch;
    LivenessRenewer::new(OWNER, "a", "http://127.0.0.1:7400", 2)
        .unwrap()
        .renew(&env)
        .await
        .unwrap();
    let log = env.log_device().unwrap();
    assert_eq!(
        log.load_meta().await.unwrap().unwrap().promised_epoch,
        epoch
    );

    let before = env.store.sst_reads();
    for _ in 0..2 {
        assert!(matches!(
            capture.prepare_compaction(&env).await,
            Err(FoldError::Compaction(CompactionError::Manifest(
                ManifestError::Coordination(CoordError::SupersededBoot { boot: 1, .. })
            )))
        ));
        assert_eq!(env.store.sst_reads(), before);
    }
}

#[tokio::test]
async fn compaction_verifies_only_replacements_and_reuses_verification_after_a_failed_cas() {
    let (env, mut documents, scope, _) = overlapping_base().await;
    write_document(&env, &mut documents, "unrelated").await;
    let folded = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let manifests = ManifestStore::new(&env, scope).unwrap();
    let reads_before_preparation = env.store.sst_reads();
    let mut compaction = manifests
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    let after_preparation = env.store.sst_reads();
    assert_eq!(after_preparation - reads_before_preparation, 2);

    env.store.pause(Pause::LoseVisibilityReply);
    assert!(matches!(
        compaction.publish().await,
        Err(CompactionError::Manifest(ManifestError::Ambiguous(_)))
    ));
    assert_eq!(env.store.sst_reads() - after_preparation, 1);
    let published = compaction.publish().await.unwrap();
    assert_eq!(env.store.sst_reads() - after_preparation, 1);
    let after = published.manifest.unwrap();
    let before = folded.manifest.unwrap();
    assert_eq!(after.levels[0], before.levels[0][..1]);
    assert_eq!(after.levels[1].len(), 1);
    assert_eq!(after.applied_position, before.applied_position);
}

#[tokio::test]
async fn cancelled_replacement_verification_and_visibility_reuse_the_reservation() {
    let (env, documents, scope, _) = overlapping_base().await;
    let metadata = ManifestStore::new(&env, scope).unwrap();
    let mut compaction = metadata
        .reserve_compaction(documents.owner().head())
        .await
        .unwrap()
        .unwrap();
    let reserved = metadata.load_current().await.unwrap().unwrap();
    cancel_publication_at(&env, &mut compaction, Pause::HoldTableReadback).await;
    assert_eq!(metadata.load_current().await.unwrap().unwrap(), reserved);
    let paths = sst_paths(&env).await;
    assert_eq!(paths.len(), 3);

    cancel_publication_at(&env, &mut compaction, Pause::AfterVisibility).await;
    env.store.fail_next_current_read();
    assert!(matches!(
        compaction.publish().await,
        Err(CompactionError::Manifest(ManifestError::Ambiguous(_)))
    ));
    let receipt = compaction.publish().await.unwrap();
    assert_eq!(receipt.current.manifest_version, reserved.reserved_through);
    assert_eq!(
        metadata.load_current().await.unwrap().unwrap(),
        receipt.current
    );
    assert_eq!(sst_paths(&env).await, paths);
}

#[tokio::test]
async fn only_compaction_dispatches_its_guarded_manifest_writes_in_background() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "promotion").await;
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(env.store.background_current_writes(), 0);

    let store = ManifestStore::new(&env, scope).unwrap();
    let mut reserved = store
        .prepare_compaction_promotion(documents.owner().head())
        .await
        .unwrap()
        .unwrap()
        .reserve(documents.owner().head())
        .await
        .unwrap();
    assert_eq!(env.store.background_current_writes(), 1);
    reserved.publish().await.unwrap();
    assert_eq!(env.store.background_current_writes(), 2);
}

async fn cancel_publication_at(
    env: &PausedEnv,
    compaction: &mut strata_node::sst::manifest::ReservedCompaction<'_, PausedEnv>,
    pause: Pause,
) {
    env.store.pause(pause);
    let mut publish = pin!(compaction.publish());
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut publish => panic!("publication completed before the pause: {result:?}"),
    }
}
