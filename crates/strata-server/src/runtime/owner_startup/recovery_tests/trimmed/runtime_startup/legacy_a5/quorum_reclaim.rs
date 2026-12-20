use strata_node::doc::{DocError, FoldError};
use strata_node::repl::FencedRestoreError;
use strata_node::sst::SstStoreError;
use strata_node::sst::manifest::ManifestError;

use crate::env::ConfiguredLogDevice;
use crate::runtime::journal_reclaim::{ReclaimMode, reclaim_current_owner};

use super::super::protected::publish_sealed_entries;
use super::*;

#[cfg(any(feature = "s3-compatible", feature = "all-clouds"))]
#[path = "quorum_reclaim/cloud.rs"]
mod cloud;
#[path = "quorum_reclaim/protected.rs"]
mod protected;
#[path = "quorum_reclaim/staged.rs"]
mod staged;

#[tokio::test]
async fn filesystem_quorum_reclaims_a_prior_epoch_then_restarts_and_shrinks() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = archived_quorum_fixture(dir.path()).await;
    let store = copy_store(&fixture, dir.path()).await;
    let legacy_uploads = take_legacy_uploads(&store).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let owner = RunningNode::start(owner_config(dir.path(), &peer))
        .await
        .unwrap();
    let (quorum, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(quorum.activated && !quorum.degraded);
    let barrier = quorum.owner_history[&quorum.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier > fixture.cut.position);

    assert_reclamation_requires_legacy_uploads(&owner).await;
    let log = owner.env().log_device().unwrap();
    assert_eq!(
        log.read(fixture.cut.position, 1).await.unwrap()[0].position,
        fixture.cut.position
    );
    for (path, bytes) in legacy_uploads {
        store.put(&path, bytes, PutMode::Create).await.unwrap();
    }
    wait_for_quorum_reclamation(log, fixture.cut).await;
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    let (reclaimed, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(reclaimed, quorum);
    owner.shutdown().await.unwrap();

    let restarted = RunningNode::start(owner_config(dir.path(), &peer))
        .await
        .unwrap();
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.activated && !head.degraded && head.epoch > quorum.epoch);
    let mut reader = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    peer.shutdown().await.unwrap();
    assert_reclaimed_quorum_can_shrink(&restarted, &store, &head).await;
    assert_reads_both_documents(&mut reader, &fixture).await;
    restarted.shutdown().await.unwrap();
}

async fn archived_quorum_fixture(dir: &Path) -> Fixture {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    shrink_fixture(&fixture).await;
    let mut archive_head = load_head(fixture.env.primary_store(), PARTITION)
        .await
        .unwrap()
        .0;
    let entries = fixture.env.log.read(LogPosition(1), 2).await.unwrap();
    archive_head.epoch = fixture.cut.epoch;
    archive_head.owner_node_epoch = archive_head.owner_history[&fixture.cut.epoch.0].node_epoch;
    publish_sealed_entries(&fixture.env, &archive_head, &entries).await;
    regrow_fixture(&fixture).await;
    for node_id in [OWNER, PEER] {
        fixture
            .write_bound_journal(&journal_path(dir, node_id))
            .await;
    }
    fixture
}

async fn take_legacy_uploads(store: &FilesystemObjectStore) -> Vec<(ObjectPath, Bytes)> {
    let prefix = ObjectPath::parse("partitions/p0/degraded").unwrap();
    let uploads = store.list(Some(&prefix), None).await.unwrap();
    assert_ne!(uploads, []);
    let mut taken = Vec::with_capacity(uploads.len());
    for upload in uploads {
        let object = store.get(&upload.path, None).await.unwrap();
        store.delete(&upload.path).await.unwrap();
        taken.push((upload.path, object.bytes));
    }
    taken
}

async fn assert_reclamation_requires_legacy_uploads(owner: &RunningNode) {
    let ctx = owner.context();
    let Some(ConfiguredLogDevice::Shared(log)) = owner.env().log_device() else {
        panic!("expected a shared journal");
    };
    let mode = ReclaimMode::for_context(ctx).unwrap();
    let mut shutdown = ctx.subscribe_shutdown();
    let error = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match reclaim_current_owner(ctx, log, &mode, None, &mut shutdown).await {
                Ok(None) => tokio::time::sleep(Duration::from_millis(10)).await,
                Ok(Some(_)) => panic!("reclaimed a quorum cut without legacy archive coverage"),
                Err(error) if observation_busy(&error) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => break error,
            }
        }
    })
    .await
    .expect("the worker checks the missing legacy archive coverage");
    assert!(
        format!("{error:#}").contains("legacy A5 archive has no published coverage"),
        "{error:#}"
    );
}

fn observation_busy(error: &anyhow::Error) -> bool {
    error.chain().any(|source| {
        let fold_replica = match source.downcast_ref::<FoldError>() {
            Some(FoldError::Replica(error)) => Some(error),
            _ => None,
        };
        let archive = source.downcast_ref::<FencedRestoreError>();
        let archive_replica = match archive {
            Some(FencedRestoreError::Replica(error)) => Some(error),
            _ => None,
        };
        let document_store = match source.downcast_ref::<DocError>() {
            Some(DocError::BaseStore(
                SstStoreError::Store(error) | SstStoreError::Metadata(ManifestError::Store(error)),
            )) => Some(error),
            _ => None,
        };
        matches!(
            source
                .downcast_ref::<ReplError>()
                .or(fold_replica)
                .or(archive_replica),
            Some(ReplError::ReplayAnchorChanged | ReplError::ReplayAnchorUnavailable)
        ) || source
            .downcast_ref::<StoreError>()
            .or(document_store)
            .is_some_and(|error| match error {
                StoreError::Unavailable(_) => true,
                StoreError::Precondition(path) => path.as_str().ends_with("/manifests/current"),
                _ => false,
            })
            || archive.is_some_and(FencedRestoreError::is_store_outage)
    })
}

async fn wait_for_quorum_reclamation(log: &impl LogDevice, cut: LogPoint) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let anchor = log
                .with_replay_anchor(std::convert::identity)
                .unwrap()
                .flatten();
            if anchor.is_some_and(|anchor| anchor.base.point == cut) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the background worker reclaims the earlier quorum cut");
}

async fn assert_reclaimed_quorum_can_shrink(
    owner: &RunningNode,
    store: &impl ObjectStore,
    quorum: &PartitionHead,
) {
    let documents = owner.context().owner_store().await.unwrap();
    documents
        .lock()
        .await
        .owner_mut()
        .shrink_to_degraded(owner.env().as_ref())
        .await
        .unwrap();
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    assert!(head.activated && head.degraded);
    assert_eq!(head.epoch, Epoch(quorum.epoch.0 + 1));
}
