use strata_node::archive::{ArchiveReader, ArchiveStep};

use super::*;

#[tokio::test]
async fn staged_standby_reclaims_after_takeover_with_its_uploader_running() {
    assert_staged_standby_takeover(false).await;
}

#[tokio::test]
async fn staged_standby_starts_its_uploader_after_a_verified_reclaimed_base() {
    assert_staged_standby_takeover(true).await;
}

async fn assert_staged_standby_takeover(reclaim_before_takeover: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, expiration) =
        prepare_staged_standby(dir.path(), reclaim_before_takeover).await;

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
    if reclaim_before_takeover {
        assert_archive_starts_after(&store, &head, cut.position).await;
    }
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

    assert_staged_standby_restart(settings(), &store, head.epoch, cut, written.position).await;
}

async fn prepare_staged_standby(
    dir: &Path,
    reclaim_before_takeover: bool,
) -> (FilesystemObjectStore, PartitionHead, LogPoint, LogPoint) {
    let env = quorum_env(&journal_path(dir, PEER)).await;
    let documents = open_legacy_documents(&env).await;
    let (documents, context, cut, expiration) = write_cut(&env, documents).await;
    publish_fold(&documents, &env).await;
    let before = documents.owner().head().clone();
    let entries = env.env.log.read(LogPosition(1), 3).await.unwrap();
    publish_sealed_entries(&env.env, &before, &entries).await;
    if reclaim_before_takeover {
        let context = context
            .capture_archived_recovery_prefix(documents.owner(), &env, BTreeMap::new())
            .await
            .unwrap()
            .into_context(documents.owner().head_token(), &live_anchor(&env.env.log))
            .unwrap();
        reclaim_first_cut(&env.env.log, &context, expiration).await;
    }
    let store = copy_fixture_store(&env, dir).await;
    (store, before, cut, expiration)
}

async fn assert_staged_standby_restart(
    settings: ServerConfig,
    store: &FilesystemObjectStore,
    prior: Epoch,
    cut: LogPoint,
    written: LogPosition,
) {
    let restarted = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&restarted).await;
    let (restarted_head, _) = load_head(store, PARTITION).await.unwrap();
    assert_eq!(restarted_head.owner, PEER);
    assert_eq!(restarted_head.a5_archive_mode(), A5ArchiveMode::Staged);
    assert!(restarted_head.epoch > prior);
    assert!(restarted.context().is_ready());
    let replica = restarted.context().replica.as_ref().unwrap();
    assert_eq!(replica.replay_base().await, cut);
    assert!(replica.commit_index().await > written);
    assert!(restarted.context().owner_store().await.is_some());
    restarted.shutdown().await.unwrap();
}

async fn assert_archive_starts_after(
    store: &FilesystemObjectStore,
    head: &PartitionHead,
    base: LogPosition,
) {
    let mut reader = ArchiveReader::open(
        store,
        PARTITION,
        head.retention_class,
        &head.owner,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let ArchiveStep::Segment(first) = reader.next().await.unwrap() else {
        panic!("expected a protected segment before staged activation");
    };
    assert_eq!(first.runs()[0].index().first_pos, LogPosition(base.0 + 1));
}
