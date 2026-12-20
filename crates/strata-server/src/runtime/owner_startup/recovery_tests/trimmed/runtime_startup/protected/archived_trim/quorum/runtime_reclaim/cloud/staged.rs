use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_node::doc::DocumentVersion;

use crate::config::{JournalReclaim, PrimaryStoreConfig};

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
