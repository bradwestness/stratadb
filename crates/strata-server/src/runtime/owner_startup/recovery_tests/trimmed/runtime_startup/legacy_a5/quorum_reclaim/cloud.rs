use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_node::doc::ArchivedJournalCut;

use crate::config::{JournalReclaim, PrimaryStoreConfig};

use super::*;

#[tokio::test]
#[ignore = "requires an isolated S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn quorum_runtime_reclamation_on_s3_compatible() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let url = std::env::var("STRATA_TEST_S3_URL").unwrap();
    let cloud = CloudStoreConfig::from_url(&url).unwrap();
    let store = CloudObjectStore::from_config(&cloud).unwrap();
    copy_store_objects(&fixture, &store).await;

    let mut peer_settings = config(dir.path(), PEER);
    peer_settings.substrate.primary = PrimaryStoreConfig::Cloud(cloud.clone());
    let peer = RunningNode::start(peer_settings).await.unwrap();
    let settings = || {
        let mut settings = owner_config(dir.path(), &peer);
        settings.substrate.primary = PrimaryStoreConfig::Cloud(cloud.clone());
        settings.network.cloud_journal_reclaim = JournalReclaim::Enabled;
        settings
    };
    let owner = RunningNode::start(settings()).await.unwrap();
    let quorum = load_head(&store, PARTITION).await.unwrap().0;
    assert!(quorum.activated && !quorum.degraded);
    let barrier = quorum.owner_history[&quorum.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier > fixture.cut.position);

    let log = owner.env().log_device().unwrap();
    wait_for_quorum_reclamation(log, fixture.cut).await;
    let (pinned, token) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(pinned.epoch, quorum.epoch);
    assert_eq!(pinned.revision, quorum.revision);
    let reference = pinned.archived_journal_cut().unwrap();
    let scope = ManifestScope::new(NonZeroU64::new(pinned.generation).unwrap(), PARTITION).unwrap();
    let cut = ArchivedJournalCut::load(&store, &scope, reference)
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
    drop(live);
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
    assert_eq!(
        load_head(&store, PARTITION)
            .await
            .unwrap()
            .0
            .archived_journal_cut(),
        Some(reference)
    );
    assert_reads_both_documents(&mut reader, &fixture).await;
    restarted.shutdown().await.unwrap();
}
