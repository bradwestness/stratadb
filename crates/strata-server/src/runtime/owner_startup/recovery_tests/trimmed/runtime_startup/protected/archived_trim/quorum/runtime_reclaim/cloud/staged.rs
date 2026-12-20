use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_node::coord::reserve_boot_incarnation;
use strata_node::doc::DocumentVersion;

use crate::config::{JournalReclaim, PrimaryStoreConfig};
use crate::grpc::ServerContext;
use crate::runtime::journal_reclaim::{ProofEnv, ReclaimEnv};

use super::super::super::staged::{
    open_with_staged_archive, publish_staged_catalog, staged_barrier_slot,
};
use super::*;

#[tokio::test]
#[ignore = "requires an isolated S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn staged_runtime_reclamation_on_s3_compatible() {
    assert_protected_cloud_reclamation(A5ArchiveMode::Staged).await;
}

#[tokio::test]
#[ignore = "requires an isolated S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn shared_runtime_reclamation_on_s3_compatible() {
    assert_protected_cloud_reclamation(A5ArchiveMode::Shared).await;
}

async fn assert_protected_cloud_reclamation(mode: A5ArchiveMode) {
    let dir = tempfile::tempdir().unwrap();
    let url = std::env::var("STRATA_TEST_S3_URL").unwrap();
    let cloud = CloudStoreConfig::from_url(&url).unwrap();
    let store = CloudObjectStore::from_config(&cloud).unwrap();
    let (fixture, documents, _, cut, _) = legacy_cut(&journal_path(dir.path(), OWNER)).await;
    publish_fold(&documents, &fixture).await;
    copy_fixture_objects(&fixture, &store).await;
    drop((documents, fixture));

    let config = || {
        let mut config = staged_config(dir.path());
        config.substrate.primary = PrimaryStoreConfig::Cloud(cloud.clone());
        config.network.cloud_journal_reclaim = JournalReclaim::Enabled;
        config.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
        config.network.shared_only_a5 = mode == A5ArchiveMode::Shared;
        config
    };
    let node = RunningNode::start(config()).await.unwrap();
    wait_for_owner(&node).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(head.a5_archive_mode(), mode);
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert!(cut.position < barrier);
    let log = shared_log(node.env().as_ref());
    wait_for_reclaimed_base(log, cut).await;
    let (reference, _) = assert_pinned_cut(node.context(), log, cut).await;
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    let written = write_after_cloud_reclaim(&node).await;
    wait_for_archive(node.context(), written.position).await;
    node.shutdown().await.unwrap();

    let restarted = RunningNode::start(config()).await.unwrap();
    wait_for_owner(&restarted).await;
    let (recovered, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(recovered.epoch > head.epoch);
    assert_eq!(recovered.a5_archive_mode(), mode);
    assert_eq!(recovered.archived_journal_cut(), Some(reference));
    let replica = restarted.context().replica.as_ref().unwrap();
    assert_eq!(replica.replay_base().await, cut);
    assert!(replica.commit_index().await > written.position);
    assert_recovers_cloud_write(&restarted, written).await;
    restarted.shutdown().await.unwrap();
}

const POST_TRIM_DOCUMENT: &str = "after-protected-cloud-reclaim";

async fn write_after_cloud_reclaim(node: &RunningNode) -> DocumentVersion {
    node.context()
        .owner_store()
        .await
        .unwrap()
        .lock()
        .await
        .put(node.env().as_ref(), put_request(POST_TRIM_DOCUMENT))
        .await
        .unwrap()
        .version
}

async fn assert_recovers_cloud_write(node: &RunningNode, written: DocumentVersion) {
    let documents = node.context().owner_store().await.unwrap();
    let restored = documents
        .lock()
        .await
        .get(node.env().as_ref(), &put_request(POST_TRIM_DOCUMENT).key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.version, written);
}

#[tokio::test]
#[ignore = "requires an isolated S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn staged_current_barrier_reclamation_on_s3_compatible() {
    use strata_host::{TonicPeerTransport, TonicTransportConfig};

    use crate::env::{ConfiguredLogDevice, ConfiguredObjectStore, ServerEnv};

    let dir = tempfile::tempdir().unwrap();
    let cloud = CloudStoreConfig::from_url(&std::env::var("STRATA_TEST_S3_URL").unwrap()).unwrap();
    let store = CloudObjectStore::from_config(&cloud).unwrap();
    let log = open_quorum_journal(&journal_path(dir.path(), OWNER));
    let mut env = TestEnv::new(log.clone()).await.with_store(store.clone());
    env.boot = reserve_boot_incarnation(env.primary_store(), OWNER, env.clock().wall())
        .await
        .unwrap();
    let env = Arc::new(ScopedJournalEnv {
        env,
        partition: PARTITION,
    });
    let (documents, barrier, tasks) =
        open_with_staged_archive(env.as_ref(), A5ArchiveMode::Staged).await;
    let (documents, _, cut, expiration) = write_cut(env.as_ref(), documents).await;
    publish_fold(&documents, env.as_ref()).await;
    let before = documents.owner().head().clone();
    publish_staged_catalog(env.as_ref(), &before, usize::MAX).await;

    let mut server = ServerEnv::new(
        ConfiguredObjectStore::Cloud(store.clone()),
        Some(ConfiguredLogDevice::Shared(log.clone())),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    )
    .with_log_partition(PARTITION.into());
    server.set_local_identity(OWNER.into(), env.env.boot);
    let ctx = install_reclaim_context(server, documents).await;
    // The fixture's live collector already confirmed coverage through the expiration mutation.
    ctx.archive_durability
        .install_verified_replay_point(expiration);
    let mut settings = staged_config(dir.path());
    settings.substrate.primary = PrimaryStoreConfig::Cloud(cloud);
    settings.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
    settings.network.cloud_journal_reclaim = JournalReclaim::Enabled;
    let policy = TakeoverPolicy::configured(&settings).unwrap().unwrap();
    let barrier_slot = staged_barrier_slot(&before);
    let archived_barrier = store.get(&barrier_slot, None).await.unwrap();
    let error = reclaim_current_staged_cut(&ctx, &env, &policy, Some(&barrier_slot))
        .await
        .unwrap_err();
    assert!(error.to_string().contains(barrier_slot.as_str()), "{error}");
    assert_eq!(live_anchor(&log).base.point, LogPoint::default());
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    let (pinned, _) = load_head(&store, PARTITION).await.unwrap();
    let prior_reference = pinned.archived_journal_cut().unwrap();

    store
        .put(&barrier_slot, archived_barrier.bytes, PutMode::Create)
        .await
        .unwrap();
    assert!(
        reclaim_current_staged_cut(&ctx, &env, &policy, None)
            .await
            .unwrap()
            .is_some()
    );
    let (reference, _) = assert_pinned_cut(&ctx, &log, cut).await;
    assert_eq!(reference, prior_reference);
    assert!(log.read(barrier, 1).await.unwrap()[0].position > barrier);
    let active = ctx.owner_store().await.unwrap();
    let written = active
        .lock()
        .await
        .put(env.as_ref(), put_request(POST_TRIM_DOCUMENT))
        .await
        .unwrap()
        .version;
    assert_eq!(written.epoch, before.epoch);
    ctx.trigger_shutdown();
    drop((active, ctx, env, log));
    tasks.drain().await;

    let restarted = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&restarted).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.epoch > before.epoch);
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Staged);
    assert_eq!(head.archived_journal_cut(), Some(reference));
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
    assert_recovers_cloud_write(&restarted, written).await;
    restarted.shutdown().await.unwrap();
}

async fn reclaim_current_staged_cut(
    ctx: &ServerContext,
    env: &Arc<ScopedJournalEnv<CloudObjectStore>>,
    policy: &TakeoverPolicy,
    missing_object: Option<&ObjectPath>,
) -> anyhow::Result<Option<NonZeroU64>> {
    let active = ctx.owner_store().await.unwrap();
    let (owner, fold) = {
        let documents = active.lock().await;
        (
            documents.owner().capture_live_journal_cut_owner(),
            documents.capture_fold().unwrap(),
        )
    };
    let proof = ProofEnv::for_cloud(Arc::clone(env), owner.head()).unwrap();
    let (readback, owner_store) = (&proof, &active);
    Box::pin(reclaim_one(
        ReclaimEnv {
            env: env.as_ref(),
            proof: Some(readback),
            allow_staged_barrier: true,
        },
        &env.env.log,
        &owner,
        &fold,
        Some(policy),
        ctx.subscribe_shutdown(),
        |bound, replay| async move {
            if let Some(path) = missing_object {
                env.primary_store()
                    .delete(path)
                    .await
                    .map_err(|error| LogError::Io(error.to_string()))?;
            }
            let evidence = readback
                .take_evidence()
                .map_err(|error| LogError::Io(error.to_string()))?;
            ReclaimMode::Pinned
                .reserve(ctx, Arc::clone(owner_store), &bound, replay, Some(evidence))
                .await
        },
    ))
    .await
}
