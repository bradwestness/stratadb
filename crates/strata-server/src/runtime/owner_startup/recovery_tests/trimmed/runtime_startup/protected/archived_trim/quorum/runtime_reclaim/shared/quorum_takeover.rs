use strata_node::archive::{ArchiveReader, ArchiveStep, CatalogBuilder, publish_catalog};
use strata_node::coord::RetentionClass;
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind};
use strata_node::sst::manifest::ManifestStore;

use super::quorum_restart::regrow_shared_owner;
use super::quorum_worker::shrink_and_write;
use super::*;

struct QuorumCutFixture {
    store: FilesystemObjectStore,
    legacy_end: LogPosition,
    shared_written: LogPoint,
    quorum_written: LogPoint,
    beyond_legacy_cut: LogPoint,
}

#[tokio::test]
async fn shared_quorum_worker_reclaims_beyond_legacy_a5_and_recovers_after_shrink() {
    let dir = tempfile::tempdir().unwrap();
    let (peer, fixture) = Box::pin(run_worker_reclaim_beyond_legacy(dir.path())).await;
    let settings = quorum_worker_settings(dir.path(), &peer, false);
    let enabled = quorum_worker_settings(dir.path(), &peer, true);
    let owner = RunningNode::start(enabled).await.unwrap();
    let active = load_head(&fixture.store, PARTITION).await.unwrap().0;
    let log = shared_log(owner.env().as_ref());
    wait_for_quorum_cut(log, fixture.beyond_legacy_cut).await;
    assert!(fixture.beyond_legacy_cut.position > fixture.legacy_end);
    let barrier = active.owner_history[&active.epoch.0]
        .first_position
        .unwrap();
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);

    peer.shutdown().await.unwrap();
    let shrunk_write = shrink_and_write(&owner, &fixture.store, &active).await;
    owner.shutdown().await.unwrap();

    let recovered = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&recovered).await;
    assert_eq!(
        recovered
            .context()
            .replica
            .as_ref()
            .unwrap()
            .replay_base()
            .await,
        fixture.beyond_legacy_cut
    );
    assert_all_documents(&recovered, &fixture, shrunk_write).await;
    recovered.shutdown().await.unwrap();
}

#[tokio::test]
async fn standby_takes_over_after_worker_generated_quorum_cut_beyond_legacy_a5() {
    let dir = tempfile::tempdir().unwrap();
    let (peer, fixture) = Box::pin(run_worker_reclaim_beyond_legacy(dir.path())).await;
    let enabled = quorum_worker_settings(dir.path(), &peer, true);
    let owner = RunningNode::start(enabled).await.unwrap();
    let active = load_head(&fixture.store, PARTITION).await.unwrap().0;
    let log = shared_log(owner.env().as_ref());
    wait_for_quorum_cut(log, fixture.beyond_legacy_cut).await;

    peer.shutdown().await.unwrap();
    let shrunk_write = shrink_and_write(&owner, &fixture.store, &active).await;
    let shrunk_head = load_head(&fixture.store, PARTITION).await.unwrap().0;
    owner.shutdown().await.unwrap();
    // Expire the former owner's liveness so the standby can retire and take over.
    fixture
        .store
        .delete(&liveness_path(OWNER).unwrap())
        .await
        .unwrap();

    let mut standby_cfg = config(dir.path(), PEER);
    standby_cfg.network = shared_config(dir.path()).network;
    standby_cfg.network.staged_a5 = false;
    let standby = RunningNode::start(standby_cfg).await.unwrap();
    wait_for_owner(&standby).await;
    let taken = load_head(&fixture.store, PARTITION).await.unwrap().0;
    assert_eq!(taken.owner, PEER);
    assert!(taken.activated && taken.uses_shared_a5() && taken.epoch > shrunk_head.epoch);
    assert_all_documents(&standby, &fixture, shrunk_write).await;
    let post_takeover = put_shared_document(&standby, "after-standby-takeover").await;
    assert_eq!(post_takeover.epoch, taken.epoch);
    standby.shutdown().await.unwrap();
}

async fn run_worker_reclaim_beyond_legacy(dir: &Path) -> (RunningNode, QuorumCutFixture) {
    let seeded = seed_shared_owner(dir, None).await;
    let legacy_end = seeded.expiration.position;

    // Write two large shared-only documents (no legacy A5 copy) so segment 3 seals
    // right at shared_written (strictly beyond published legacy A5 coverage),
    // then regrow to quorum and add an expiration write > 5 min later.
    let node = RunningNode::start(shared_config(dir)).await.unwrap();
    wait_for_owner(&node).await;
    let shared_head = load_head(&seeded.store, PARTITION).await.unwrap().0;
    assert!(shared_head.uses_shared_a5());
    let shared_written = put_large_shared_document(&node, "beyond-legacy-shared").await;
    publish_live_fold(&node).await;
    let shared_roll = put_large_shared_document(&node, "beyond-legacy-roll").await;
    assert!(shared_written.position > legacy_end);
    wait_for_archive(node.context(), shared_roll.position).await;
    node.shutdown().await.unwrap();

    // Ensure both shared-only epochs' STSG archives are cataloged.
    publish_epoch_catalog(&seeded.store, &seeded.head, 60_000).await;
    publish_epoch_catalog(&seeded.store, &shared_head, 120_000).await;

    // Copy the complete log to PEER and start PEER so it can join the quorum.
    copy_owner_journal_to_peer(dir, shared_roll.position).await;
    let peer = RunningNode::start(config(dir, PEER)).await.unwrap();
    // Start OWNER with PEER configured, regrow to quorum, and write a quorum doc
    // > 5 minutes after shared_written so the sealed cut becomes eligible for reclamation.
    let owner = RunningNode::start(quorum_worker_settings(dir, &peer, false))
        .await
        .unwrap();
    wait_for_owner(&owner).await;
    regrow_shared_owner(&owner, PEER).await;
    let quorum_head = load_head(&seeded.store, PARTITION).await.unwrap().0;
    assert!(quorum_head.activated && !quorum_head.degraded);
    let quorum_written = commit_future_quorum_put(&owner, shared_roll).await;
    publish_live_fold(&owner).await;
    wait_for_archive(owner.context(), quorum_written.position).await;
    owner.shutdown().await.unwrap();
    publish_epoch_catalog(&seeded.store, &quorum_head, 180_000).await;

    // Re-open with the small segment limit to seal through shared_written
    // (strictly beyond published legacy A5 coverage), keeping the quorum barrier active.
    let beyond_legacy_cut = seal_journal_through(dir, shared_written).await;
    assert!(beyond_legacy_cut.position > legacy_end);
    assert!(
        beyond_legacy_cut.position
            < quorum_head.owner_history[&quorum_head.epoch.0]
                .first_position
                .unwrap()
    );
    (
        peer,
        QuorumCutFixture {
            store: seeded.store,
            legacy_end,
            shared_written,
            quorum_written,
            beyond_legacy_cut,
        },
    )
}

fn quorum_worker_settings(path: &Path, peer: &RunningNode, enable_reclaim: bool) -> ServerConfig {
    let mut settings = shared_config(path);
    settings.network.staged_a5 = false;
    settings.network.staged_a5_journal_reclaim = if enable_reclaim {
        JournalReclaim::Enabled
    } else {
        JournalReclaim::Disabled
    };
    settings
        .network
        .peers
        .insert(PEER.into(), peer.endpoint_uri());
    settings
}

async fn put_large_shared_document(node: &RunningNode, name: &str) -> LogPoint {
    let mut request = put_request(name);
    request.json = Bytes::from(format!(r#"{{"value":"{}"}}"#, "b".repeat(12_000)));
    put_point(
        node.context()
            .owner_store()
            .await
            .unwrap()
            .lock()
            .await
            .put(node.env().as_ref(), request)
            .await
            .unwrap()
            .version,
    )
}

async fn commit_future_quorum_put(node: &RunningNode, after: LogPoint) -> LogPoint {
    let request = put_request("quorum-expiration-doc");
    let now_us = i64::try_from(node.env().clock().wall().0).unwrap();
    let future_us = now_us.saturating_add(305_000_000);
    let record = DocLogRecord {
        kind: DocRecordKind::Put,
        updated_at_micros: future_us,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::Put {
            key: request.key,
            new_json: request.json,
            previous: None,
            expiry: strata_node::doc::DocumentExpiry::default(),
        }],
    };
    let docs = node.context().owner_store().await.unwrap();
    let mut docs = docs.lock().await;
    let positions = docs
        .owner_mut()
        .commit_batch(node.env().as_ref(), vec![record.encode().unwrap()])
        .await
        .unwrap();
    docs.sync_applied_log().await.unwrap();
    let point = LogPoint {
        position: positions[0],
        epoch: docs.owner().head().epoch,
    };
    assert!(point.position > after.position);
    point
}

async fn publish_live_fold(node: &RunningNode) {
    let docs = node.context().owner_store().await.unwrap();
    let docs = docs.lock().await;
    let fold = docs.capture_fold().unwrap();
    drop(docs);
    fold.publish(node.env().as_ref()).await.unwrap().unwrap();
    let metadata = ManifestStore::new(node.env().as_ref(), fold.scope().unwrap()).unwrap();
    assert!(metadata.load().await.unwrap().is_some());
}

async fn publish_epoch_catalog(
    store: &FilesystemObjectStore,
    head: &PartitionHead,
    bucket_ms: u64,
) {
    let mut reader = ArchiveReader::open(
        store,
        &head.partition_id,
        RetentionClass::Standard,
        &head.owner,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let mut catalog = CatalogBuilder::new(
        head.generation,
        &head.owner,
        head.owner_node_epoch,
        bucket_ms,
    )
    .unwrap();
    let progress = strata_node::archive::ArchiveProgress::new(head.generation);
    while let ArchiveStep::Segment(segment) = reader.next().await.unwrap() {
        catalog.record_verified(&segment).unwrap();
    }
    let draft = catalog.finish(&progress).unwrap();
    let _ = publish_catalog(store, head.generation, &draft).await;
}

async fn copy_owner_journal_to_peer(dir: &Path, through: LogPosition) {
    let log = PartitionJournal::open_bound(
        journal_path(dir, OWNER),
        JournalConfig::default(),
        0,
        PARTITION,
    )
    .unwrap();
    let copy = PartitionJournal::open_bound(
        journal_path(dir, PEER),
        JournalConfig::default(),
        0,
        PARTITION,
    )
    .unwrap();
    let entries = log
        .read(LogPosition(1), usize::try_from(through.0).unwrap() + 4)
        .await
        .unwrap();
    assert_eq!(entries.last().unwrap().position, through);
    let meta = log.load_meta().await.unwrap().unwrap();
    copy.save_meta(&ReplicaMeta {
        promised_epoch: meta.promised_epoch,
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    for entry in &entries {
        copy.append(None, std::slice::from_ref(entry))
            .await
            .unwrap();
    }
    copy.save_meta(&meta).await.unwrap();
}

async fn wait_for_quorum_cut(log: &impl LogDevice, cut: LogPoint) {
    tokio::time::timeout(Duration::from_secs(45), async {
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

async fn seal_journal_through(dir: &Path, target_cut: LogPoint) -> LogPoint {
    // Rewrite OWNER's journal with a 32 KiB segment limit so segment 1 seals right
    // at target_cut (strictly beyond legacy A5) while keeping the quorum barrier active.
    let src_dir = journal_path(dir, OWNER);
    let src =
        PartitionJournal::open_bound(&src_dir, JournalConfig::default(), 0, PARTITION).unwrap();
    let entries = src.read(LogPosition(1), 64).await.unwrap();
    let meta = src.load_meta().await.unwrap().unwrap();
    drop(src);
    std::fs::remove_dir_all(&src_dir).unwrap();
    let dst = PartitionJournal::open_bound(
        &src_dir,
        JournalConfig {
            max_segment_bytes: 32 * 1024,
            ..JournalConfig::default()
        },
        0,
        PARTITION,
    )
    .unwrap();
    dst.save_meta(&ReplicaMeta {
        promised_epoch: meta.promised_epoch,
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    for entry in &entries {
        dst.append(None, std::slice::from_ref(entry)).await.unwrap();
    }
    dst.save_meta(&meta).await.unwrap();
    let applied = LogPoint {
        position: entries.last().unwrap().position,
        epoch: entries.last().unwrap().epoch,
    };
    let plan = dst
        .trimmer()
        .for_live_maintenance()
        .plan_oldest_trim(BTreeMap::from([(dst.partition_id(), applied)]))
        .await
        .unwrap()
        .unwrap();
    let first_cut = plan.bases().partitions()[&dst.partition_id()].point;
    assert_eq!(first_cut, target_cut);
    target_cut
}

async fn assert_all_documents(
    node: &RunningNode,
    fixture: &QuorumCutFixture,
    shrunk_write: LogPoint,
) {
    let docs = node.context().owner_store().await.unwrap();
    let mut docs = docs.lock().await;
    for (key, expected) in [
        ("beyond-legacy-shared", fixture.shared_written),
        ("quorum-expiration-doc", fixture.quorum_written),
        ("after-shared-quorum-trim", shrunk_write),
    ] {
        let recovered = docs
            .get(node.env().as_ref(), &put_request(key).key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(put_point(recovered.version), expected);
    }
}
