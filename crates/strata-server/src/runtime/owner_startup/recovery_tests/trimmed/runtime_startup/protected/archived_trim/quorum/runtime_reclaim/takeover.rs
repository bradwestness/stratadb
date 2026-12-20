use super::*;

#[tokio::test]
async fn staged_standby_reclaims_after_takeover_with_its_uploader_running() {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(&journal_path(dir.path(), PEER)).await;
    let documents = open_legacy_documents(&env).await;
    let (documents, _, cut, expiration) = write_cut(&env, documents).await;
    publish_fold(&documents, &env).await;
    let before = documents.owner().head().clone();
    let entries = env.env.log.read(LogPosition(1), 3).await.unwrap();
    publish_sealed_entries(&env.env, &before, &entries).await;
    let store = copy_fixture_store(&env, dir.path()).await;
    drop((documents, env));

    let settings = || {
        let mut settings = config(dir.path(), PEER);
        settings.network.staged_a5 = true;
        settings.network.protected_archive = Some(protected_config(&before));
        settings.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
        settings
    };
    let node = RunningNode::start(settings()).await.unwrap();
    let ctx = node.context();
    assert!(ctx.bootstrap_archive.is_none());
    wait_for_owner(&node).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(head.owner, PEER);
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Staged);
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert!(barrier > expiration.position);

    let log = node.env().log_device().unwrap();
    wait_for_reclaimed_base(log, cut).await;
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    let written = ctx
        .owner_store()
        .await
        .unwrap()
        .lock()
        .await
        .put(node.env().as_ref(), put_request("after-takeover-reclaim"))
        .await
        .unwrap()
        .version;
    wait_for_archive(ctx, written.position).await;
    node.shutdown().await.unwrap();

    let restarted = RunningNode::start(settings()).await.unwrap();
    let (restarted_head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(restarted_head.owner, PEER);
    assert_eq!(restarted_head.a5_archive_mode(), A5ArchiveMode::Staged);
    assert!(restarted_head.epoch > head.epoch);
    assert!(restarted.context().is_ready());
    let replica = restarted.context().replica.as_ref().unwrap();
    assert_eq!(replica.replay_base().await, cut);
    assert!(replica.commit_index().await > written.position);
    assert!(restarted.context().owner_store().await.is_some());
    restarted.shutdown().await.unwrap();
}
