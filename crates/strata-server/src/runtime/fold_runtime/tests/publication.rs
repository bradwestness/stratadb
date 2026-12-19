use super::*;

#[tokio::test]
async fn a_due_fold_waits_for_a_compaction_reservation_before_publishing() {
    let ctx = owner_with_log(ConfiguredLogDevice::Memory(MemoryLogDevice::new())).await;
    let key = encode_tuple(&[KeyElement::str("compaction")]).unwrap();
    let json = Bytes::from_static(b"{}");
    put_document(&ctx, key.clone(), json.clone()).await;
    let owner = ctx.owner_store().await.unwrap();
    let capture = owner.lock().await.capture_fold().unwrap();
    let manifests = ManifestStore::new(ctx.env.as_ref(), capture.scope().unwrap()).unwrap();
    let folded = capture.publish(ctx.env.as_ref()).await.unwrap().unwrap();
    put_document(&ctx, key, json).await;

    let publication = Mutex::new(());
    let permit = publication.lock().await;
    let mut compaction = capture
        .prepare_compaction(ctx.env.as_ref())
        .await
        .unwrap()
        .unwrap()
        .reserve()
        .await
        .unwrap();
    let reserved = manifests.load_current().await.unwrap().unwrap();
    assert_eq!(reserved.manifest_version, folded.current.manifest_version);

    let mut worker = Worker::default();
    let (active, fold) = worker.observe(&ctx).await.unwrap().unwrap();
    let through = fold.through();
    worker.pending = Some(fold);
    let compacted = {
        let mut turn = std::pin::pin!(worker.publish_turn(&ctx, &publication, &active, through));
        assert!(poll!(&mut turn).is_pending());
        assert!(owner.try_lock().is_ok());
        assert_eq!(manifests.load_current().await.unwrap().unwrap(), reserved);

        let compacted = compaction.publish().await.unwrap();
        drop(permit);
        assert!(turn.await.unwrap());
        compacted
    };
    let published = manifests.load_current().await.unwrap().unwrap();
    assert_eq!(compacted.version(), reserved.reserved_through);
    assert_eq!(published.manifest_version, compacted.version() + 1);
    assert_eq!(published.applied_position, through);
    worker
        .resume_adoption(&ctx, &owner, owner.lock().await)
        .await
        .unwrap();
    assert_eq!(
        owner.lock().await.base_manifest_version(),
        published.manifest_version
    );

    // A compaction waiting for the same permit can stop without reserving.
    let _permit = publication.lock().await;
    let mut run = std::pin::pin!(crate::runtime::compaction_runtime::run(&ctx, &publication));
    assert!(poll!(&mut run).is_pending());
    assert_eq!(manifests.load_current().await.unwrap().unwrap(), published);
    ctx.trigger_shutdown();
    run.await.unwrap();
}
