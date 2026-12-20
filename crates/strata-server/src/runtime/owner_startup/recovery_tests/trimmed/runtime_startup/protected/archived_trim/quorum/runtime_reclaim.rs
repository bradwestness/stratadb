use strata_node::coord::A5ArchiveMode;
use strata_node::doc::ReplicaDocumentView;
use strata_node::sst::manifest::ManifestStore;

use crate::config::JournalReclaim;
use crate::runtime::journal_reclaim::{ReclaimMode, reclaim_current_owner, reclaim_one};

use super::super::super::super::staged_a5::staged_config;
use super::*;

#[path = "runtime_reclaim/cloud.rs"]
mod cloud;
#[path = "runtime_reclaim/shared.rs"]
mod shared;
#[path = "runtime_reclaim/takeover.rs"]
mod takeover;

#[tokio::test]
async fn reclamation_rebuilds_the_exact_cut_skipped_by_an_ordinary_fold() {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(dir.path()).await;
    let mut documents = open_legacy_documents(&env).await;
    let json = Bytes::from(format!(r#"{{"value":"{}"}}"#, "a".repeat(9_000)));
    let mut first = put_request("cut");
    first.json = json.clone();
    let cut = put_point(documents.put(&env, first).await.unwrap().version);
    env.clock().advance(Duration::from_secs(301));
    let mut second = put_request("expiration");
    second.json = json.clone();
    let later_cut = put_point(documents.put(&env, second).await.unwrap().version);
    publish_fold(&documents, &env).await;
    env.clock().advance(Duration::from_secs(301));
    let mut third = put_request("later-expiration");
    third.json = json;
    let expiration = put_point(documents.put(&env, third).await.unwrap().version);
    let entries = env.env.log.read(LogPosition(1), 3).await.unwrap();
    publish_sealed_entries(&env.env, documents.owner().head(), &entries).await;

    let ordinary = publish_fold(&documents, &env).await;
    assert_eq!(ordinary.current.applied_position, expiration.position);
    let fold = documents.capture_fold().unwrap();
    let metadata = ManifestStore::new(&env, fold.scope().unwrap()).unwrap();
    assert!(metadata.load_cut_checkpoint(cut).await.unwrap().is_none());

    let log = &env.env.log;
    reclaim_fixture_cut(&env, &documents).await;
    assert_eq!(live_anchor(log).base.point, cut);
    let exact = metadata.load_cut_checkpoint(cut).await.unwrap().unwrap();
    let serving = metadata.load().await.unwrap().unwrap();
    assert_eq!(exact.point(), cut);
    assert_eq!(serving.current.applied_position, expiration.position);
    assert!(serving.current.manifest_version > exact.manifest().manifest_version.get());
    assert_eq!(
        serving.manifest.unwrap().levels,
        ordinary.manifest.unwrap().levels
    );
    let later_exact = metadata
        .load_cut_checkpoint(later_cut)
        .await
        .unwrap()
        .unwrap();
    assert!(later_exact.manifest().manifest_version < exact.manifest().manifest_version);

    let replica = Arc::clone(documents.owner().local_replica());
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, replica).unwrap();
    let current = fold.scope().unwrap().current_path().unwrap();
    refresh_without_current(&env, &view, &current).await;
    reclaim_fixture_cut(&env, &documents).await;
    assert_eq!(live_anchor(log).base.point, later_cut);
    refresh_without_current(&env, &view, &current).await;
}

async fn reclaim_fixture_cut(env: &ScopedJournalEnv, documents: &PartitionDocumentStore) {
    let owner = documents.owner().capture_live_journal_cut_owner();
    let fold = documents.capture_fold().unwrap();
    let (_shutdown, cancel) = tokio::sync::watch::channel(false);
    let result = reclaim_one(env, &env.env.log, &owner, &fold, None, cancel, |_| async {
        Ok(Some(()))
    })
    .await
    .unwrap();
    assert!(result.is_some());
}

async fn refresh_without_current(
    env: &ScopedJournalEnv,
    view: &ReplicaDocumentView,
    path: &strata_substrate::ObjectPath,
) {
    let store = env.primary_store();
    let saved = store.get(path, None).await.unwrap().bytes;
    store.delete(path).await.unwrap();
    assert!(view.refresh_base(&env.env.log, env).await.unwrap());
    store.put(path, saved, PutMode::Create).await.unwrap();
}

#[tokio::test]
async fn live_server_reclaims_the_oldest_archived_cut_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, _, cut, expiration) = legacy_cut(&journal_path(dir.path(), OWNER)).await;
    publish_fold(&documents, &env).await;
    copy_fixture_store(&env, dir.path()).await;
    drop((documents, env));

    let node = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
    let log = node.context().env.log_device().unwrap();
    wait_for_reclaimed_base(log, cut).await;
    assert_eq!(
        log.read(expiration.position, 1).await.unwrap()[0].position,
        expiration.position
    );
    let owner = node.context().owner_store().await.unwrap();
    let later = owner
        .lock()
        .await
        .put(node.env().as_ref(), put_request("after-live-reclaim"))
        .await
        .unwrap()
        .version
        .position;
    drop(owner);
    wait_for_archive(node.context(), later).await;
    node.shutdown().await.unwrap();

    let restarted = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
    let owner = restarted.context().owner_store().await.unwrap();
    assert!(owner.lock().await.applied_position() >= expiration.position);
    assert_eq!(
        restarted
            .context()
            .replica
            .as_ref()
            .unwrap()
            .replay_base()
            .await,
        cut
    );
    drop(owner);
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn staged_server_keeps_a_complete_journal_for_shared_only_cutover_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let config = staged_config(dir.path());
    let policy = crate::runtime::TakeoverPolicy::configured(&config).unwrap();
    let node = RunningNode::start(config).await.unwrap();
    let ctx = node.context();
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Staged);
    wait_for_archive(ctx, cut.position).await;
    let log = shared_log(node.env().as_ref());
    let mut shutdown = ctx.subscribe_shutdown();
    assert_eq!(
        reclaim_current_owner(
            ctx,
            log,
            &ReclaimMode::Filesystem(store.clone()),
            policy.as_ref(),
            &mut shutdown
        )
        .await
        .unwrap(),
        None
    );
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    node.shutdown().await.unwrap();

    let mut settings = staged_config(dir.path());
    settings.network.shared_only_a5 = true;
    let restarted = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&restarted).await;
    let (recovered_head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(recovered_head.a5_archive_mode(), A5ArchiveMode::Shared);
    assert!(recovered_head.epoch > head.epoch);
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn staged_server_reclaims_an_earlier_epoch_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, expiration) = prepare_staged_reclaim(dir.path()).await;

    let mut settings = staged_config(dir.path());
    settings.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
    let node = RunningNode::start(settings).await.unwrap();
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Staged);
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert!(barrier > expiration.position);
    let log = node.context().env.log_device().unwrap();
    wait_for_reclaimed_base(log, cut).await;
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    node.shutdown().await.unwrap();

    let mut settings = staged_config(dir.path());
    settings.network.shared_only_a5 = true;
    let Err(error) = RunningNode::start(settings).await else {
        panic!("shared-only startup admitted a reclaimed journal");
    };
    assert!(
        format!("{error:#}")
            .contains("protected archive startup requires a complete local journal prefix")
    );

    let restarted = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let (recovered_head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(recovered_head.a5_archive_mode(), A5ArchiveMode::Staged);
    assert!(recovered_head.epoch > head.epoch);
    let replica = restarted.context().replica.as_ref().unwrap();
    assert_eq!(replica.replay_base().await, cut);
    assert!(replica.commit_index().await > barrier);
    assert!(restarted.context().owner_store().await.is_some());
    restarted.shutdown().await.unwrap();
}

async fn prepare_staged_reclaim(dir: &Path) -> (FilesystemObjectStore, LogPoint, LogPoint) {
    let (env, documents, _, cut, expiration) = legacy_cut(&journal_path(dir, OWNER)).await;
    publish_fold(&documents, &env).await;
    (copy_fixture_store(&env, dir).await, cut, expiration)
}

async fn wait_for_reclaimed_base(log: &impl LogDevice, cut: LogPoint) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let base = log
                .with_replay_anchor(|anchor| anchor.map(|anchor| anchor.base.point))
                .unwrap()
                .flatten();
            if base == Some(cut) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the server's maintenance worker advances the confirmed journal base");
}

#[tokio::test]
async fn runtime_cut_waits_for_a_mutation_after_the_retry_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, _, _, _) = legacy_cut_after(dir.path(), Duration::from_secs(300)).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner().capture_live_journal_cut_owner();
    let log = &env.env.log;
    let fold = documents.capture_fold().unwrap();
    let (_shutdown, cancel) = tokio::sync::watch::channel(false);
    assert_eq!(
        reclaim_one::<_, (), _>(&env, log, &owner, &fold, None, cancel, async |_| {
            panic!("no eligible journal cut reached the final authority check")
        })
        .await
        .unwrap(),
        None
    );
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
}

#[tokio::test]
async fn live_cut_accepts_a_concurrent_legacy_acknowledgement() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, _, cut, _) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner().capture_live_journal_cut_owner();
    let fold = documents.capture_fold().unwrap();
    let log = &env.env.log;
    let (_shutdown, cancel) = tokio::sync::watch::channel(false);
    assert!(
        reclaim_one(&env, log, &owner, &fold, None, cancel, |_| Box::pin(
            async {
                documents
                    .put(&env, put_request("suffix-advance"))
                    .await
                    .unwrap();
                assert_ne!(documents.owner().head_token(), owner.head_token());
                assert!(owner.matches(documents.owner()));
                owner
                    .verify_archive_authority(&env, env.primary_store())
                    .await
                    .unwrap();
                Ok(Some(()))
            }
        ))
        .await
        .unwrap()
        .is_some()
    );
    assert_eq!(live_anchor(log).base.point, cut);
}

#[tokio::test]
async fn live_cut_survives_takeover_while_waiting_for_local_authority() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, _, cut, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let store = FilesystemObjectStore::open(dir.path().join("coordination")).unwrap();
    let owner = documents.owner().capture_live_journal_cut_owner();
    let head = owner.head();
    let token = create_head(&store, head).await.unwrap();
    let next = head
        .next_takeover_with_node_epoch(
            "successor",
            1,
            42,
            Some(strata_node::coord::ArchiveFenceRef {
                survivor_node: head.owner.clone(),
                next_seq: expiration.position.0 + 1,
            }),
        )
        .unwrap();
    let fold = documents.capture_fold().unwrap();
    let log = &env.env.log;
    let (_shutdown, cancel) = tokio::sync::watch::channel(false);
    let (waiting, paused) = tokio::sync::oneshot::channel();
    let (resume, ready) = tokio::sync::oneshot::channel();
    let reclaim = reclaim_one(&env, log, &owner, &fold, None, cancel, |_| async {
        waiting.send(()).unwrap();
        ready.await.unwrap();
        let reservation = store.reserve_writes().await.unwrap();
        owner
            .verify_archive_authority(&env, &reservation)
            .await
            .map_err(|error| strata_substrate::LogError::Io(error.to_string()))?;
        Ok(Some(reservation))
    });
    let takeover = async {
        paused.await.unwrap();
        assert!(matches!(
            strata_node::coord::cas_update_head(&store, &token, &next)
                .await
                .unwrap(),
            strata_node::coord::HeadCasOutcome::Committed { .. }
        ));
        resume.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(reclaim, takeover);
    assert!(result.unwrap_err().to_string().contains("fenced"));
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    assert_eq!(
        log.read(cut.position, 1).await.unwrap()[0].position,
        cut.position
    );
}

async fn copy_fixture_store(env: &ScopedJournalEnv, dir: &Path) -> FilesystemObjectStore {
    let destination = FilesystemObjectStore::open(dir.join("store")).unwrap();
    copy_fixture_objects(env, &destination).await;
    destination
}

async fn copy_fixture_objects(env: &ScopedJournalEnv, destination: &impl ObjectStore) {
    let source = env.primary_store();
    for meta in source.list(None, None).await.unwrap() {
        let object = source.get(&meta.path, None).await.unwrap();
        destination
            .put(&meta.path, object.bytes, PutMode::Create)
            .await
            .unwrap();
    }
}

async fn wait_for_archive(ctx: &crate::grpc::ServerContext, position: LogPosition) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ctx.archive_durability.permits_reclamation(position) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the uploader archives through the expected position");
}

#[tokio::test]
async fn reclamation_waits_for_the_deferred_uploader_to_install_its_cursor() {
    use crate::env::ConfiguredObjectStore;

    let dir = tempfile::tempdir().unwrap();
    let (env, documents, _, cut, _) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let primary = copy_fixture_store(&env, dir.path()).await;
    let log = &env.env.log;
    let ctx = reclaim_context(
        ConfiguredObjectStore::Filesystem(primary.clone()),
        log,
        &documents,
    )
    .await;
    let mut shutdown = ctx.subscribe_shutdown();
    let mode = ReclaimMode::Filesystem(primary);
    assert_eq!(
        reclaim_current_owner(&ctx, log, &mode, None, &mut shutdown)
            .await
            .unwrap(),
        None
    );
    assert_eq!(live_anchor(log).base.point, LogPoint::default());

    let worker = {
        let ctx = Arc::clone(&ctx);
        tokio::spawn(async move { crate::archive_runtime::run(&ctx).await })
    };
    wait_for_archive(&ctx, cut.position).await;
    assert!(
        reclaim_current_owner(&ctx, log, &mode, None, &mut shutdown)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(live_anchor(log).base.point, cut);
    let owner = ctx.owner_store().await.unwrap();
    let later = owner
        .lock()
        .await
        .put(ctx.env.as_ref(), put_request("after-deferred-resume"))
        .await
        .unwrap()
        .version
        .position;
    wait_for_archive(&ctx, later).await;
    ctx.trigger_shutdown();
    worker.await.unwrap().unwrap();
}

async fn reclaim_context(
    primary: crate::env::ConfiguredObjectStore,
    log: &PartitionJournal,
    documents: &PartitionDocumentStore,
) -> Arc<crate::grpc::ServerContext> {
    use crate::env::{ConfiguredLogDevice, ServerEnv};
    use strata_host::{TonicPeerTransport, TonicTransportConfig};

    let replica = Arc::clone(documents.owner().local_replica());
    let mut server = ServerEnv::new(
        primary,
        Some(ConfiguredLogDevice::Shared(log.clone())),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    )
    .with_log_partition(PARTITION.into());
    server.set_local_identity(
        OWNER.into(),
        NonZeroU64::new(documents.owner().head().owner_node_epoch)
            .unwrap()
            .saturating_add(1),
    );
    let (head, token) = load_head(server.primary_store(), PARTITION).await.unwrap();
    let mut owner = PartitionOwner::new(OWNER, head, token, Arc::clone(&replica)).unwrap();
    owner.recover_and_activate(&server).await.unwrap();
    let documents = PartitionDocumentStore::open_recovered_with_overlay(
        owner,
        &server,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    install_reclaim_context(server, documents).await
}

async fn install_reclaim_context(
    server: crate::env::ServerEnv,
    documents: PartitionDocumentStore,
) -> Arc<crate::grpc::ServerContext> {
    let replica = Arc::clone(documents.owner().local_replica());
    let ctx = Arc::new(crate::grpc::ServerContext::new(
        OWNER.into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        PARTITION.into(),
        "default".into(),
        "default".into(),
        Arc::new(server),
        Some(replica),
    ));
    ctx.set_owner_store(documents).await;
    ctx.set_ready(true);
    ctx
}
