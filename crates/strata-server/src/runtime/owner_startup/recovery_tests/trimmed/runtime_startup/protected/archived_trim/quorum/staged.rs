use std::num::NonZeroUsize;

use strata_node::coord::A5ArchiveMode;
use strata_node::doc::JournalUploadQueue;

use super::*;

#[tokio::test(start_paused = true)]
async fn staged_dual_write_rejects_a_fold_backed_cut_through_its_activation_barrier() {
    assert_staged_barrier_retained(A5ArchiveMode::Staged).await;
}

#[tokio::test(start_paused = true)]
async fn legacy_owner_with_attached_staged_queue_retains_its_activation_barrier() {
    assert_staged_barrier_retained(A5ArchiveMode::Legacy).await;
}

#[tokio::test]
async fn late_staged_attachment_invalidates_a_captured_barrier_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, context, _, _) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let token = owner.head_token().clone();
    let capture = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap();
    let queue = unused_staged_queue(&env, owner.head());
    let anchor = live_anchor(&env.env.log);
    documents.attach_staged_archive(queue).await.unwrap();
    assert_eq!(documents.owner().head_token(), &token);
    assert_eq!(live_anchor(&env.env.log), anchor);
    assert!(matches!(
        capture.into_context(&token, &anchor),
        Err(ReclaimedReplayError::Invalid(message)) if message.contains("staged A5 activation barrier")
    ));
}

#[tokio::test]
async fn staged_attachment_rejects_a_released_or_reclaimed_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, context, _, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let head = owner.head().clone();
    let token = owner.head_token().clone();
    let log = &env.env.log;
    let context = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(&token, &live_anchor(log))
        .unwrap();
    let queue = unused_staged_queue(&env, &head);
    assert!(matches!(
        documents.attach_staged_archive(Arc::clone(&queue)).await,
        Err(ReplError::InvalidRequest(message)) if message.contains("activation barrier")
    ));
    reclaim_first_cut(log, &context, expiration).await;
    drop(documents);
    let reopened = Arc::new(ReplicaState::open(PARTITION, log).await.unwrap());
    let owner = PartitionOwner::new(OWNER, head, token, reopened).unwrap();
    assert!(matches!(
        owner.with_staged_archive(queue).await,
        Err(ReplError::InvalidRequest(message)) if message.contains("activation barrier")
    ));
}

fn unused_staged_queue(
    env: &ScopedJournalEnv,
    head: &PartitionHead,
) -> Arc<tokio::sync::Mutex<JournalUploadQueue>> {
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: head.owner.clone(),
        node_epoch: env.env.boot.get(),
        flush_tick: Duration::from_millis(25),
        max_in_flight: 1,
    };
    let (handle, _uploader) = SegmentUploader::new_for_partition(
        Arc::new(env.env.replace_log(env.env.log.clone())),
        config,
        ArchivePartition::P0,
    )
    .unwrap();
    let (queue, _) = JournalUploadQueue::new(
        handle,
        ArchivePartition::P0,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    Arc::new(tokio::sync::Mutex::new(queue))
}

async fn assert_staged_barrier_retained(mode: A5ArchiveMode) {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(dir.path()).await;
    let head = PartitionHead::initial(PARTITION, OWNER, [OWNER.into()].into(), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: head.owner.clone(),
        node_epoch: env.env.boot.get(),
        flush_tick: Duration::from_millis(25),
        max_in_flight: 1,
    };
    let flush_tick = config.flush_tick;
    let mut upload_env = env.env.replace_log(env.env.log.clone());
    // Drive archive flushes independently of the owner's retry window and A5 deadline.
    upload_env.clock = Arc::default();
    let upload_clock = upload_env.shared_clock();
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::new(upload_env), config, ArchivePartition::P0)
            .unwrap();
    let (queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::P0,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let uploader = tokio::spawn(uploader.run_until(async move {
        let mut ticks = tokio::time::interval(flush_tick);
        loop {
            ticks.tick().await;
            upload_clock.advance(flush_tick);
        }
    }));
    let collector = tokio::spawn(async move { while receipts.next().await.unwrap().is_some() {} });
    let log = &env.env.log;
    let replica = Arc::new(ReplicaState::open(PARTITION, log).await.unwrap());
    let queue = Arc::new(tokio::sync::Mutex::new(queue));
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let (mut owner, late_queue) = if mode == A5ArchiveMode::Legacy {
        (owner, Some(queue))
    } else {
        (owner.with_staged_archive(queue).await.unwrap(), None)
    };
    let barrier = owner.recover_and_activate(&env).await.unwrap();
    let mut documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    if let Some(queue) = late_queue {
        documents.attach_staged_archive(queue).await.unwrap();
    }
    let (mut documents, context, cut, expiration) = write_cut(&env, documents).await;
    assert!(barrier < cut.position);
    assert_eq!(
        publish_fold(&documents, &env)
            .await
            .current
            .applied_position,
        expiration.position
    );
    let owner = documents.owner();
    assert_eq!(owner.head().a5_archive_mode(), mode);
    publish_staged_catalog(&env, owner.head()).await;
    let anchor = live_anchor(log);

    let result = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await;
    assert!(
        matches!(
            result,
            Err(DocError::Repl(ReplError::InvalidRequest(ref message)))
                if message.contains("staged A5 activation barrier")
        ),
        "{result:?}"
    );
    assert_eq!(live_anchor(log), anchor);
    assert_eq!(log.read(barrier, 1).await.unwrap().len(), 1);
    documents
        .put(&env, put_request("after-rejected-cut"))
        .await
        .unwrap();
    drop(documents);
    collector.await.unwrap();
    uploader.await.unwrap().unwrap();
}

async fn publish_staged_catalog(env: &ScopedJournalEnv, head: &PartitionHead) {
    let store = env.primary_store();
    let mut reader = ArchiveReader::open(
        store,
        PARTITION,
        head.retention_class,
        &head.owner,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let mut catalog =
        CatalogBuilder::new(head.generation, &head.owner, head.owner_node_epoch, 0).unwrap();
    while let ArchiveStep::Segment(segment) = reader.next().await.unwrap() {
        catalog.record_verified(&segment).unwrap();
    }
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(store, head.generation, &draft)
        .await
        .unwrap()
        .unwrap();
}
