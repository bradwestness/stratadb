use strata_node::coord::RetentionClass;
use strata_node::doc::ReclaimedReplayError;
use strata_node::repl::ReconfigPolicy;

use crate::config::HistoricalArchiveConfig;
use crate::protected_takeover::TakeoverPolicy;

use super::super::super::super::sealed_checkpoint::reclaim_sealed_journal;
use super::super::protected_config;
use super::*;

#[tokio::test]
async fn protected_legacy_quorum_worker_reclaims_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = copy_store(&fixture, dir.path()).await;
    let initial = load_head(&store, PARTITION).await.unwrap().0;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let settings = || {
        let mut settings = owner_config(dir.path(), &peer);
        settings.network.protected_archive = Some(protected_config(&initial));
        settings
    };

    let owner = RunningNode::start(settings()).await.unwrap();
    let head = load_head(&store, PARTITION).await.unwrap().0;
    assert!(head.activated && !head.degraded);
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    let log = owner.env().log_device().unwrap();
    wait_for_quorum_reclamation(log, fixture.cut).await;
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    owner.shutdown().await.unwrap();

    assert_wrong_protection_cannot_start(&store, settings()).await;
    let first_restart = RunningNode::start(settings()).await.unwrap();
    let activated = load_head(&store, PARTITION).await.unwrap().0;
    assert!(activated.activated && !activated.degraded && activated.epoch > head.epoch);
    first_restart.shutdown().await.unwrap();

    let pending = publish_interrupted_restart(&store).await;
    let restarted = RunningNode::start(settings()).await.unwrap();
    let resumed = load_head(&store, PARTITION).await.unwrap().0;
    assert!(resumed.activated && !resumed.degraded && resumed.epoch > pending);
    let mut reader = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    peer.shutdown().await.unwrap();
    assert_reclaimed_quorum_can_shrink(&restarted, &store, &resumed).await;
    assert_reads_both_documents(&mut reader, &fixture).await;
    restarted.shutdown().await.unwrap();
}

pub(super) async fn publish_interrupted_restart(store: &FilesystemObjectStore) -> Epoch {
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let mut pending = head
        .next_shrink_degraded(OWNER, head.write_nonce.wrapping_add(1))
        .unwrap();
    pending.degraded = false;
    pending.replicas = head.replicas;
    pending.standby = head.standby;
    assert!(matches!(
        cas_update_head(store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    pending.epoch
}

#[tokio::test]
async fn protected_legacy_quorum_restarts_after_interrupted_regrow() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = copy_store(&fixture, dir.path()).await;
    let initial = load_head(&store, PARTITION).await.unwrap().0;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let settings = || {
        let mut settings = owner_config(dir.path(), &peer);
        settings.network.protected_archive = Some(protected_config(&initial));
        settings
    };

    let owner = RunningNode::start(settings()).await.unwrap();
    let quorum = load_head(&store, PARTITION).await.unwrap().0;
    let log = owner.env().log_device().unwrap();
    wait_for_quorum_reclamation(log, fixture.cut).await;
    assert_reclaimed_quorum_can_shrink(&owner, &store, &quorum).await;
    catch_up_regrow_learner(&owner).await;
    owner.shutdown().await.unwrap();

    let pending = publish_interrupted_regrow(&store).await;
    assert_wrong_protection_cannot_start(&store, settings()).await;
    let restarted = RunningNode::start(settings()).await.unwrap();
    let resumed = load_head(&store, PARTITION).await.unwrap().0;
    assert!(resumed.activated && !resumed.degraded && resumed.epoch > pending);
    assert_eq!(resumed.replicas, [OWNER.to_owned(), PEER.to_owned()].into());
    let mut reader = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    restarted.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
}

#[tokio::test]
async fn protected_legacy_regrow_restarts_with_reclaimed_rf1_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let journal = journal_path(dir.path(), OWNER);
    fixture.write_bound_journal(&journal).await;
    let (degraded, cut) = reclaim_sealed_journal(&fixture, &journal).await;
    let history = &degraded.owner_history[&degraded.epoch.0];
    assert_eq!(cut.point.epoch, degraded.epoch);
    assert!(history.first_position.unwrap() < cut.point.position);
    assert_eq!(history.last_position, Some(fixture.expiration.position));
    assert!(fixture.expiration.position > cut.point.position);

    fixture
        .write_bound_journal(&journal_path(dir.path(), PEER))
        .await;
    let store = copy_store(&fixture, dir.path()).await;
    let (_, token) = load_head(&store, PARTITION).await.unwrap();
    let with_learner = degraded
        .next_add_learner(PEER, degraded.write_nonce.wrapping_add(1))
        .unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &with_learner)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let pending = publish_interrupted_regrow(&store).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let settings = || {
        let mut settings = owner_config(dir.path(), &peer);
        settings.network.protected_archive = Some(protected_config(&degraded));
        settings
    };
    assert_regrow_rejects_archive_digest_mismatch(&store, &fixture, settings()).await;
    let restarted = RunningNode::start(settings()).await.unwrap();
    let resumed = load_head(&store, PARTITION).await.unwrap().0;
    assert!(resumed.activated && !resumed.degraded && resumed.epoch > pending);
    let mut reader = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    restarted.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
}

async fn assert_regrow_rejects_archive_digest_mismatch(
    store: &FilesystemObjectStore,
    fixture: &Fixture,
    settings: ServerConfig,
) {
    let before = load_head(store, PARTITION).await.unwrap();
    // Replace all overlapping uploads with one internally consistent transcript.
    let uploads = take_legacy_uploads(store).await;
    let start = LogPosition(1);
    let end = fixture.expiration;
    let mut entries = fixture.env.log.read(start, 3).await.unwrap();
    assert_eq!(entries[1].position, fixture.cut.position);
    assert_eq!(entries[2].position, end.position);
    entries[1].payload = entries[2].payload.clone();
    let path = degraded_segment_path(PARTITION, end.epoch, start, end.position).unwrap();
    let segment = DegradedSegment {
        partition_id: PARTITION.to_owned(),
        epoch: end.epoch,
        entries,
    };
    store
        .put(&path, encode_rpc(&segment).unwrap(), PutMode::Create)
        .await
        .unwrap();
    let Err(error) = RunningNode::start(settings).await else {
        panic!("regrow started with a mismatched legacy archive digest");
    };
    assert!(
        format!("{error:#}")
            .contains("legacy A5 archive disagrees with the verified journal digest"),
        "{error:#}"
    );
    assert_not_admitted(store, OWNER).await;
    assert_eq!(load_head(store, PARTITION).await.unwrap(), before);
    store.delete(&path).await.unwrap();
    for (path, bytes) in uploads {
        store.put(&path, bytes, PutMode::Create).await.unwrap();
    }
}

pub(super) async fn catch_up_regrow_learner(owner: &RunningNode) {
    let documents = owner.context().owner_store().await.unwrap();
    let mut documents = documents.lock().await;
    let controller = documents.owner_mut();
    let env = owner.env().as_ref();
    assert!(controller.add_learner(env, PEER).await.unwrap());
    let progress = controller
        .catch_up_learner(env, PEER, &ReconfigPolicy::default())
        .await
        .unwrap();
    assert!(progress.ready_to_promote);
}

pub(super) async fn publish_interrupted_regrow(store: &FilesystemObjectStore) -> Epoch {
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    assert!(head.activated && head.degraded);
    let pending = head
        .next_promote_regrow(PEER, head.write_nonce.wrapping_add(1))
        .unwrap();
    assert!(!pending.activated && !pending.degraded && pending.prev_quorum.is_none());
    assert!(matches!(
        cas_update_head(store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    pending.epoch
}

async fn assert_wrong_protection_cannot_start(
    store: &FilesystemObjectStore,
    mut settings: ServerConfig,
) {
    let before = load_head(store, PARTITION).await.unwrap();
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let boot = store.head(&boot_path).await.unwrap().token;
    settings
        .network
        .protected_archive
        .as_mut()
        .unwrap()
        .generation = NonZeroU64::new(before.0.generation + 1).unwrap();
    let Err(error) = RunningNode::start(settings).await else {
        panic!("quorum started with protection for another generation");
    };
    assert!(
        format!("{error:#}")
            .contains("protected archive startup requires continuous protection for the head"),
        "{error:#}"
    );
    assert_eq!(store.head(&boot_path).await.unwrap().token, boot);
    assert_eq!(load_head(store, PARTITION).await.unwrap(), before);
}

#[tokio::test]
async fn protected_legacy_quorum_worker_respects_historical_retention() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap().0;
    assert_ne!(before.retention_class, RetentionClass::Hot);
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let mut settings = owner_config(dir.path(), &peer);
    let mut restricted = protected_config(&before);
    restricted.retention_classes.insert(RetentionClass::Hot);
    restricted.historical.push(HistoricalArchiveConfig {
        epoch: NonZeroU64::new(fixture.cut.epoch.0).unwrap(),
        retention_classes: [RetentionClass::Hot].into(),
    });
    settings.network.protected_archive = Some(restricted);
    let policy = TakeoverPolicy::configured(&settings).unwrap().unwrap();
    let owner = RunningNode::start(settings).await.unwrap();
    assert_reclamation_defers_for_excluded_history(&owner, &policy).await;
    let log = owner.env().log_device().unwrap();
    assert_eq!(
        log.read(fixture.cut.position, 1).await.unwrap()[0].position,
        fixture.cut.position
    );
    owner.shutdown().await.unwrap();

    let mut settings = owner_config(dir.path(), &peer);
    settings.network.protected_archive = Some(protected_config(&before));
    let owner = RunningNode::start(settings).await.unwrap();
    wait_for_quorum_reclamation(owner.env().log_device().unwrap(), fixture.cut).await;
    owner.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
}

async fn assert_reclamation_defers_for_excluded_history(
    owner: &RunningNode,
    policy: &TakeoverPolicy,
) {
    let ctx = owner.context();
    let Some(ConfiguredLogDevice::Shared(log)) = owner.env().log_device() else {
        panic!("expected a shared journal");
    };
    let mode = ReclaimMode::for_context(ctx).unwrap();
    let mut shutdown = ctx.subscribe_shutdown();
    let error = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match reclaim_current_owner(ctx, log, &mode, Some(policy), &mut shutdown).await {
                Ok(None) => {}
                Ok(Some(_)) => panic!("reclaimed a cut using an excluded archive class"),
                Err(error) if observation_busy(&error) => {}
                Err(error) => break error,
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reclamation checks the historical protection policy");
    assert!(
        matches!(
            error.downcast_ref::<DocError>(),
            Some(DocError::ReclaimedReplay(
                ReclaimedReplayError::TrimArchive(_)
            ))
        ),
        "{error:#}"
    );
}
