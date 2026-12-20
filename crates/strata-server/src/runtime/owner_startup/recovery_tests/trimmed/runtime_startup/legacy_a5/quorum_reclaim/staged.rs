use strata_node::coord::{A5ArchiveMode, RetentionClass, reserve_boot_incarnation};
use strata_node::doc::ReclaimedReplayError;
use strata_substrate::Clock;

use crate::config::{HistoricalArchiveConfig, JournalReclaim};
use crate::runtime::journal_reclaim::reclaim_boundary;

use super::super::protected_config;
use super::protected::{
    catch_up_regrow_learner, publish_interrupted_regrow, publish_interrupted_restart,
};
use super::*;

#[tokio::test]
async fn staged_quorum_worker_reclaims_an_earlier_epoch_only_after_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = copy_store(&fixture, dir.path()).await;
    let initial = load_head(&store, PARTITION).await.unwrap().0;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let settings = || staged_config(owner_config(dir.path(), &peer), &initial);

    let disabled = RunningNode::start(settings()).await.unwrap();
    assert_staged_quorum_cut_is_disabled(&disabled, fixture.cut).await;
    assert_staged_quorum_head_can_refresh(&disabled).await;
    disabled.shutdown().await.unwrap();

    let mut enabled = settings();
    enabled.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
    let owner = RunningNode::start(enabled).await.unwrap();
    let head = load_head(&store, PARTITION).await.unwrap().0;
    assert!(head.activated && !head.degraded);
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    let boundary = reclaim_boundary(owner.context(), &head).unwrap();
    assert!(boundary.permits(fixture.cut.position));
    assert!(!boundary.permits(barrier));
    let log = owner.env().log_device().unwrap();
    wait_for_quorum_reclamation(log, fixture.cut).await;
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    {
        let live = owner.context().owner_store().await.unwrap();
        live.lock()
            .await
            .owner()
            .local_replica()
            .resync(log)
            .await
            .unwrap();
    }
    assert_recovered_reads(&owner, &fixture).await;
    owner.shutdown().await.unwrap();

    let restarted = RunningNode::start(settings()).await.unwrap();
    let restarted_head = load_head(&store, PARTITION).await.unwrap().0;
    assert!(restarted_head.activated && !restarted_head.degraded);
    peer.shutdown().await.unwrap();
    assert_reclaimed_quorum_can_shrink(&restarted, &store, &restarted_head).await;
    let shrunk = load_head(&store, PARTITION).await.unwrap().0;
    assert_eq!(shrunk.a5_archive_mode(), A5ArchiveMode::Staged);
    assert_recovered_reads(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
}

async fn assert_staged_quorum_head_can_refresh(node: &RunningNode) {
    let live = node.context().owner_store().await.unwrap();
    let mut documents = live.lock().await;
    let owner = documents.owner_mut();
    assert!(owner.head().activated && !owner.head().degraded);
    assert!(
        owner
            .refresh_live_journal_cut_head(node.env().as_ref())
            .await
            .unwrap()
    );
}

async fn assert_staged_quorum_cut_is_disabled(owner: &RunningNode, cut: LogPoint) {
    let ctx = owner.context();
    let Some(ConfiguredLogDevice::Shared(log)) = owner.env().log_device() else {
        panic!("expected a shared journal");
    };
    let documents = ctx.owner_store().await.unwrap();
    let documents = documents.lock().await;
    assert!(reclaim_boundary(ctx, documents.owner().head()).is_none());
    assert!(ctx.archive_durability.permits_reclamation(cut.position));
    assert_eq!(
        log.read(cut.position, 1).await.unwrap()[0].position,
        cut.position
    );
}

#[tokio::test]
async fn staged_a5_can_start_from_an_earlier_quorum_worker_cut() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = copy_store(&fixture, dir.path()).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    reclaim_before_staged_upgrade(dir.path(), &peer, fixture.cut).await;
    let quorum = load_head(&store, PARTITION).await.unwrap().0;
    let settings = || staged_config(owner_config(dir.path(), &peer), &quorum);
    assert_historical_protection_required(&store, settings(), fixture.cut.epoch).await;

    let staged = RunningNode::start(settings()).await.unwrap();
    let active = load_head(&store, PARTITION).await.unwrap().0;
    assert!(active.activated && !active.degraded && active.epoch > quorum.epoch);
    assert_recovered_reads(&staged, &fixture).await;
    staged.shutdown().await.unwrap();

    let pending = publish_interrupted_restart(&store).await;
    assert_historical_protection_required(&store, settings(), fixture.cut.epoch).await;
    let staged = RunningNode::start(settings()).await.unwrap();
    let active = load_head(&store, PARTITION).await.unwrap().0;
    assert!(active.activated && !active.degraded && active.epoch > pending);
    peer.shutdown().await.unwrap();
    assert_reclaimed_quorum_can_shrink(&staged, &store, &active).await;
    let shrunk = load_head(&store, PARTITION).await.unwrap().0;
    assert_eq!(shrunk.a5_archive_mode(), A5ArchiveMode::Staged);
    assert_recovered_reads(&staged, &fixture).await;
    staged.shutdown().await.unwrap();

    let settings = || staged_config(config(dir.path(), OWNER), &shrunk);
    let barrier = shrunk.owner_history[&shrunk.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier > fixture.cut.position);
    assert_historical_protection_required(&store, settings(), fixture.cut.epoch).await;
    let restarted = RunningNode::start(settings()).await.unwrap();
    let head = load_head(&store, PARTITION).await.unwrap().0;
    assert!(head.activated && head.degraded && head.epoch > shrunk.epoch);
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Staged);
    assert_recovered_reads(&restarted, &fixture).await;
    let wall = restarted.env().clock().wall();
    restarted.shutdown().await.unwrap();

    // Model an RF1 restart interrupted after its head CAS and before activation.
    let boot = reserve_boot_incarnation(&store, OWNER, wall).await.unwrap();
    let (head, token) = load_head(&store, PARTITION).await.unwrap();
    let pending = head
        .next_shrink_degraded_with_node_epoch(OWNER, boot.get(), head.write_nonce.wrapping_add(1))
        .unwrap();
    assert!(!pending.activated && pending.degraded && pending.prev_quorum.is_none());
    assert_eq!(pending.a5_archive_mode(), A5ArchiveMode::Legacy);
    assert!(matches!(
        cas_update_head(&store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    assert_historical_protection_required(&store, settings(), fixture.cut.epoch).await;
    let resumed = RunningNode::start(settings()).await.unwrap();
    let active = load_head(&store, PARTITION).await.unwrap().0;
    assert!(active.activated && active.degraded && active.epoch > pending.epoch);
    assert_eq!(active.a5_archive_mode(), A5ArchiveMode::Staged);
    assert_recovered_reads(&resumed, &fixture).await;
    resumed.shutdown().await.unwrap();
}

#[tokio::test]
async fn staged_a5_can_resume_interrupted_regrow_from_a_quorum_worker_cut() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = copy_store(&fixture, dir.path()).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    reclaim_before_staged_upgrade(dir.path(), &peer, fixture.cut).await;
    let quorum = load_head(&store, PARTITION).await.unwrap().0;
    let settings = || staged_config(owner_config(dir.path(), &peer), &quorum);
    let staged = RunningNode::start(settings()).await.unwrap();
    let active = load_head(&store, PARTITION).await.unwrap().0;
    assert_reclaimed_quorum_can_shrink(&staged, &store, &active).await;
    let shrunk = load_head(&store, PARTITION).await.unwrap().0;
    assert_eq!(shrunk.a5_archive_mode(), A5ArchiveMode::Staged);
    catch_up_regrow_learner(&staged).await;
    staged.shutdown().await.unwrap();
    let pending = publish_interrupted_regrow(&store).await;

    assert_historical_protection_required(&store, settings(), fixture.cut.epoch).await;
    let restarted = RunningNode::start(settings()).await.unwrap();
    let recovered = load_head(&store, PARTITION).await.unwrap().0;
    assert!(recovered.activated && !recovered.degraded && recovered.epoch > pending);
    assert_recovered_reads(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
}

#[tokio::test]
async fn staged_a5_regrow_and_quorum_restart_accept_a_digestless_rf1_cut() {
    let fixture = Fixture::legacy_a5().await;
    assert!(fixture.context.sealed_recovery_anchor().is_none());
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    fixture
        .write_bound_journal(&journal_path(dir.path(), PEER))
        .await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let initial = load_head(&store, PARTITION).await.unwrap().0;
    let settings = || staged_config(owner_config(dir.path(), &peer), &initial);
    let owner = RunningNode::start(settings()).await.unwrap();
    let rf1 = load_head(&store, PARTITION).await.unwrap().0;
    assert_eq!(rf1.a5_archive_mode(), A5ArchiveMode::Staged);
    assert!(rf1.activated && rf1.degraded);
    assert!(rf1.owner_history[&rf1.epoch.0].first_position.unwrap() > fixture.cut.position);
    catch_up_regrow_learner(&owner).await;
    owner.shutdown().await.unwrap();

    let pending = publish_interrupted_regrow(&store).await;
    let resumed = RunningNode::start(settings()).await.unwrap();
    let quorum = load_head(&store, PARTITION).await.unwrap().0;
    assert!(quorum.activated && !quorum.degraded && quorum.epoch > pending);
    assert_recovered_reads(&resumed, &fixture).await;
    resumed.shutdown().await.unwrap();

    let restarted = RunningNode::start(settings()).await.unwrap();
    let active = load_head(&store, PARTITION).await.unwrap().0;
    assert!(active.activated && !active.degraded && active.epoch > quorum.epoch);
    assert_recovered_reads(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
}

async fn reclaim_before_staged_upgrade(dir: &Path, peer: &RunningNode, cut: LogPoint) {
    let owner = RunningNode::start(owner_config(dir, peer)).await.unwrap();
    wait_for_quorum_reclamation(owner.env().log_device().unwrap(), cut).await;
    owner.shutdown().await.unwrap();
}

pub(super) fn staged_config(mut settings: ServerConfig, head: &PartitionHead) -> ServerConfig {
    settings.network.staged_a5 = true;
    settings.network.protected_archive = Some(protected_config(head));
    settings
}

async fn assert_historical_protection_required(
    store: &FilesystemObjectStore,
    mut settings: ServerConfig,
    cut_epoch: Epoch,
) {
    let before = load_head(store, PARTITION).await.unwrap();
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let boot = store.head(&boot_path).await.unwrap().token;
    assert_ne!(before.0.retention_class, RetentionClass::Hot);
    let protection = settings.network.protected_archive.as_mut().unwrap();
    protection.retention_classes.insert(RetentionClass::Hot);
    protection.historical.push(HistoricalArchiveConfig {
        epoch: NonZeroU64::new(cut_epoch.0).unwrap(),
        retention_classes: [RetentionClass::Hot].into(),
    });
    let Err(error) = RunningNode::start(settings).await else {
        panic!("staged startup accepted an excluded historical archive class");
    };
    assert!(
        matches!(
            error.downcast_ref::<DocError>(),
            Some(DocError::ReclaimedReplay(
                ReclaimedReplayError::StartupSealedCheckpoint(_)
            ))
        ),
        "{error:#}"
    );
    assert_eq!(store.head(&boot_path).await.unwrap().token, boot);
    assert_eq!(load_head(store, PARTITION).await.unwrap(), before);
}

async fn assert_recovered_reads(node: &RunningNode, fixture: &Fixture) {
    let replica = node.context().replica.as_ref().unwrap();
    assert_eq!(replica.replay_base().await, fixture.cut);
    assert!(
        node.context()
            .archive_durability
            .permits_reclamation(fixture.cut.position)
    );
    let mut reader = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, fixture).await;
}
