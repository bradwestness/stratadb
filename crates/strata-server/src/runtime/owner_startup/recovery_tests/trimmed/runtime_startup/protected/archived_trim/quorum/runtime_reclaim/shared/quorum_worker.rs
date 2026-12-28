use super::quorum_restart::regrow_shared_owner;
use super::*;

fn worker_settings(path: &Path, peer: &RunningNode) -> ServerConfig {
    let mut config = shared_config(path);
    config.network.staged_a5 = false;
    config
        .network
        .peers
        .insert(PEER.into(), peer.endpoint_uri());
    config
}

#[tokio::test]
async fn shared_marked_quorum_worker_reclaims_earlier_epochs_with_legacy_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let seeded = seed_shared_owner(dir.path(), Some(PEER)).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let settings = worker_settings(dir.path(), &peer);
    let owner = RunningNode::start(worker_settings(dir.path(), &peer))
        .await
        .unwrap();
    wait_for_owner(&owner).await;
    regrow_shared_owner(&owner, PEER).await;
    let quorum = load_head(&seeded.store, PARTITION).await.unwrap().0;
    assert!(!crate::runtime::journal_reclaim::supports_archived_trim(
        owner.context(),
        &quorum,
    ));
    let log = shared_log(owner.env().as_ref());
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    owner.shutdown().await.unwrap();

    let mut enabled = worker_settings(dir.path(), &peer);
    enabled.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
    let owner = RunningNode::start(enabled).await.unwrap();
    let active = load_head(&seeded.store, PARTITION).await.unwrap().0;
    assert!(active.activated && !active.degraded);
    assert_eq!(
        active.shared_a5_since_epoch,
        seeded.head.shared_a5_since_epoch
    );
    let barrier = active.owner_history[&active.epoch.0]
        .first_position
        .unwrap();
    let log = shared_log(owner.env().as_ref());
    wait_for_reclaimed_base(log, seeded.cut).await;
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    peer.shutdown().await.unwrap();
    let written = shrink_and_write(&owner, &seeded.store, &active).await;
    owner.shutdown().await.unwrap();

    let recovered = RunningNode::start(settings).await.unwrap();
    assert_protected_restart(&recovered, &seeded, written).await;
    recovered.shutdown().await.unwrap();
}

#[tokio::test]
async fn same_boot_quorum_trim_waits_for_the_pending_upload_before_shrink() {
    let dir = tempfile::tempdir().unwrap();
    let seeded = seed_shared_owner(dir.path(), Some(PEER)).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    // Drive the worker directly while the committed write awaits document application.
    let settings = worker_settings(dir.path(), &peer);
    let owner = RunningNode::start(worker_settings(dir.path(), &peer))
        .await
        .unwrap();
    wait_for_owner(&owner).await;
    regrow_shared_owner(&owner, PEER).await;
    let head = load_head(&seeded.store, PARTITION).await.unwrap().0;
    let ctx = owner.context();
    // The fixture promotes through the controller. Apply that commit to publish
    // the regrown barrier to the background journal uploader.
    let documents = ctx.owner_store().await.unwrap();
    documents.lock().await.sync_applied_log().await.unwrap();
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    wait_for_archive(ctx, barrier).await;
    let pending = commit_unapplied_put(&owner).await;
    assert_eq!(pending.epoch, head.epoch);
    assert!(!ctx.archive_durability.permits_reclamation(pending.position));
    let policy = crate::runtime::TakeoverPolicy::configured(&settings)
        .unwrap()
        .unwrap();
    let error = try_quorum_trim(&owner, &seeded.store, &policy)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<DocError>(),
            Some(DocError::ReclaimedReplay(ReclaimedReplayError::TrimArchive(
                strata_node::repl::FencedRestoreError::UnarchivedQuorumTip(tip)
            ))) if *tip == pending
        ),
        "{error:#}"
    );
    let log = shared_log(owner.env().as_ref());
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    documents.lock().await.sync_applied_log().await.unwrap();
    drop(documents);
    wait_for_archive(ctx, pending.position).await;
    assert!(
        try_quorum_trim(&owner, &seeded.store, &policy)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(live_anchor(log).base.point, seeded.cut);

    peer.shutdown().await.unwrap();
    let written = shrink_and_write(&owner, &seeded.store, &head).await;
    owner.shutdown().await.unwrap();
    let recovered = RunningNode::start(settings).await.unwrap();
    assert_protected_restart(&recovered, &seeded, written).await;
    let documents = recovered.context().owner_store().await.unwrap();
    let write = documents
        .lock()
        .await
        .get(
            recovered.env().as_ref(),
            &put_request("pending-quorum-upload").key,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(write.version), pending);
    recovered.shutdown().await.unwrap();
}

async fn commit_unapplied_put(node: &RunningNode) -> LogPoint {
    use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind};

    let request = put_request("pending-quorum-upload");
    let record = DocLogRecord {
        kind: DocRecordKind::Put,
        updated_at_micros: i64::try_from(node.env().clock().wall().0).unwrap(),
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::Put {
            key: request.key,
            new_json: request.json,
            previous: None,
            expiry: strata_node::doc::DocumentExpiry::default(),
        }],
    };
    let documents = node.context().owner_store().await.unwrap();
    let mut documents = documents.lock().await;
    // The archive producer consumes the applied prefix, so this quorum commit
    // stays pending until the test explicitly applies it.
    let owner = documents.owner_mut();
    let positions = owner
        .commit_batch(node.env().as_ref(), vec![record.encode().unwrap()])
        .await
        .unwrap();
    LogPoint {
        position: positions[0],
        epoch: owner.head().epoch,
    }
}

async fn try_quorum_trim(
    node: &RunningNode,
    primary: &FilesystemObjectStore,
    policy: &crate::runtime::TakeoverPolicy,
) -> anyhow::Result<Option<NonZeroU64>> {
    use crate::runtime::journal_reclaim::{ProofEnv, ReclaimEnv};
    use strata_substrate::LogError;

    let ctx = node.context();
    let store = ctx.owner_store().await.unwrap();
    let documents = store.lock().await;
    let owner = documents.owner().capture_live_journal_cut_owner();
    let fold = documents.capture_fold().unwrap();
    drop(documents);
    let proof = ProofEnv::new(Arc::clone(node.env()));
    let proof = &proof;
    let mode = ReclaimMode::Filesystem(primary.clone());
    Box::pin(reclaim_one(
        ReclaimEnv {
            env: node.env().as_ref(),
            proof: Some(proof),
            allow_staged_barrier: false,
        },
        shared_log(node.env().as_ref()),
        &owner,
        &fold,
        Some(policy),
        ctx.subscribe_shutdown(),
        |owner, replay| async move {
            let evidence = proof
                .take_evidence()
                .map_err(|error| LogError::Io(error.to_string()))?;
            mode.reserve(ctx, store, &owner, replay, Some(evidence))
                .await
        },
    ))
    .await
}

pub(super) async fn shrink_and_write(
    node: &RunningNode,
    store: &FilesystemObjectStore,
    prior: &PartitionHead,
) -> LogPoint {
    let docs = node.context().owner_store().await.unwrap();
    docs.lock()
        .await
        .owner_mut()
        .read_index_with_shrink(
            node.env().as_ref(),
            &strata_node::repl::ReconfigPolicy::default(),
        )
        .await
        .unwrap();
    let head = load_head(store, PARTITION).await.unwrap().0;
    assert!(head.activated && head.uses_shared_a5() && head.epoch > prior.epoch);
    assert_eq!(head.owner_node_epoch, prior.owner_node_epoch);
    let written = put_shared_document(node, "after-shared-quorum-trim").await;
    assert_eq!(written.epoch, head.epoch);
    written
}

async fn assert_protected_restart(
    node: &RunningNode,
    seeded: &SharedOwnerJournal,
    written: LogPoint,
) {
    wait_for_owner(node).await;
    let head = load_head(&seeded.store, PARTITION).await.unwrap().0;
    assert!(head.activated && head.uses_shared_a5() && head.epoch > written.epoch);
    let ctx = node.context();
    assert_eq!(
        ctx.replica.as_ref().unwrap().replay_base().await,
        seeded.cut
    );
    let docs = ctx.owner_store().await.unwrap();
    let mut docs = docs.lock().await;
    for (key, expected) in [
        ("shared-before-restart", seeded.written),
        ("after-shared-quorum-trim", written),
    ] {
        let recovered = docs
            .get(node.env().as_ref(), &put_request(key).key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(put_point(recovered.version), expected);
    }
}
