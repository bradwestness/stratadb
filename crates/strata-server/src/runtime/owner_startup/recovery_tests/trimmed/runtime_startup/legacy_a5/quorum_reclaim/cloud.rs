use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_node::coord::A5ArchiveMode;
use strata_node::doc::{ArchivedJournalCut, ArchivedJournalCutRef};

use crate::config::{JournalReclaim, PrimaryStoreConfig};

use super::staged::staged_config;
use super::*;

#[tokio::test]
#[ignore = "requires an isolated S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn quorum_runtime_reclamation_on_s3_compatible() {
    let cloud = quorum_cloud_config("STRATA_TEST_S3_URL");
    assert_quorum_cloud_reclamation(cloud, A5ArchiveMode::Legacy).await;
}

#[tokio::test]
#[ignore = "requires an isolated S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn staged_healthy_cut_pins_on_s3_compatible() {
    let cloud = quorum_cloud_config("STRATA_TEST_STAGED_QUORUM_S3_URL");
    if let Ok(legacy_url) = std::env::var("STRATA_TEST_S3_URL") {
        let legacy = CloudStoreConfig::from_url(&legacy_url).unwrap();
        assert_ne!(
            emulator_destination(&cloud),
            emulator_destination(&legacy),
            "staged and legacy quorum certification need separate buckets"
        );
    }
    assert_quorum_cloud_reclamation(cloud, A5ArchiveMode::Staged).await;
}

fn quorum_cloud_config(variable: &str) -> CloudStoreConfig {
    let url = std::env::var(variable).unwrap();
    CloudStoreConfig::from_url(&url).unwrap()
}

fn emulator_destination(config: &CloudStoreConfig) -> Option<(&str, &str)> {
    match config {
        CloudStoreConfig::S3Compatible {
            endpoint, bucket, ..
        } => Some((endpoint.trim_end_matches('/'), bucket)),
        _ => None,
    }
}

async fn assert_quorum_cloud_reclamation(
    cloud: CloudStoreConfig,
    expected_shrink_mode: A5ArchiveMode,
) {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = CloudObjectStore::from_config(&cloud).unwrap();
    copy_store_objects(&fixture, &store).await;
    let initial = load_head(&store, PARTITION).await.unwrap().0;

    let mut peer_settings = config(dir.path(), PEER);
    peer_settings.substrate.primary = PrimaryStoreConfig::Cloud(cloud.clone());
    let peer = RunningNode::start(peer_settings).await.unwrap();
    let settings = || {
        let mut settings = owner_config(dir.path(), &peer);
        settings.substrate.primary = PrimaryStoreConfig::Cloud(cloud.clone());
        settings.network.cloud_journal_reclaim = JournalReclaim::Enabled;
        if expected_shrink_mode == A5ArchiveMode::Staged {
            settings = staged_config(settings, &initial);
            settings.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
        }
        settings
    };
    let owner = RunningNode::start(settings()).await.unwrap();
    let quorum = load_head(&store, PARTITION).await.unwrap().0;
    let reference = assert_durable_quorum_cut(&owner, &store, &quorum, fixture.cut).await;
    owner.shutdown().await.unwrap();

    let restarted = RunningNode::start(settings()).await.unwrap();
    let head = load_head(&store, PARTITION).await.unwrap().0;
    assert!(head.activated && !head.degraded && head.epoch > quorum.epoch);
    assert_eq!(head.archived_journal_cut(), Some(reference));
    let mut reader = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    peer.shutdown().await.unwrap();
    assert_reclaimed_quorum_can_shrink(&restarted, &store, &head).await;
    let shrunk = load_head(&store, PARTITION).await.unwrap().0;
    assert_eq!(shrunk.archived_journal_cut(), Some(reference));
    assert_eq!(shrunk.a5_archive_mode(), expected_shrink_mode);
    assert_reads_both_documents(&mut reader, &fixture).await;
    restarted.shutdown().await.unwrap();
}

async fn assert_durable_quorum_cut(
    owner: &RunningNode,
    store: &CloudObjectStore,
    quorum: &PartitionHead,
    point: LogPoint,
) -> ArchivedJournalCutRef {
    assert!(quorum.activated && !quorum.degraded);
    let barrier = quorum.owner_history[&quorum.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier > point.position);

    let log = owner.env().log_device().unwrap();
    wait_for_quorum_reclamation(log, point).await;
    let (pinned, token) = load_head(store, PARTITION).await.unwrap();
    assert_eq!(pinned.epoch, quorum.epoch);
    assert_eq!(pinned.revision, quorum.revision);
    let reference = pinned.archived_journal_cut().unwrap();
    let scope = ManifestScope::new(NonZeroU64::new(pinned.generation).unwrap(), PARTITION).unwrap();
    let cut = ArchivedJournalCut::load(store, &scope, reference)
        .await
        .unwrap();
    let context = cut.replay_context(&scope).unwrap();
    let anchor = log
        .with_replay_anchor(std::convert::identity)
        .unwrap()
        .flatten()
        .unwrap();
    assert_eq!(anchor.base.context, Some(context.encode()));
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    let live = owner.context().owner_store().await.unwrap();
    assert_eq!(live.lock().await.owner().head_token(), &token);
    reference
}
