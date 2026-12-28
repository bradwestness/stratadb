use strata_node::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, ArchivePartition, ArchiveProgress, ArchiveReader,
    ArchiveStep, CatalogBuilder, FenceRetention, FenceStep, SegmentUploader, UploaderConfig,
    publish_catalog,
};
use strata_node::repl::{degraded_segment_path, encode_stle, journal_frame_header};
use strata_substrate::Clock;

use crate::config::ProtectedArchiveConfig;
use crate::grpc::ServerContext;
use crate::protected_takeover::{TakeoverPolicy, run_until_owner};

use super::super::sealed_checkpoint::reclaim_sealed_journal;
use super::*;

#[path = "protected/activation_write.rs"]
mod activation_write;
#[path = "protected/archived_trim.rs"]
mod archived_trim;
#[path = "protected/pending_claim.rs"]
mod pending_claim;

#[tokio::test]
async fn reclaimed_legacy_replica_recovers_from_confirmed_seals_and_restarts() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, before) = prepare_protected_takeover(&fixture, dir.path()).await;
    let settings = || {
        let mut settings = config(dir.path(), PEER);
        settings.network.protected_archive = Some(protected_config(&before));
        settings
    };

    let candidate = RunningNode::start(settings()).await.unwrap();
    wait_for_owner(&candidate).await;
    let (activated, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(activated.activated && activated.degraded);
    assert_eq!(activated.owner, PEER);
    assert_eq!(activated.epoch, Epoch(before.epoch.0 + 1));
    let barrier = activated.owner_history[&activated.epoch.0]
        .first_position
        .unwrap();
    assert_eq!(barrier, LogPosition(fixture.expiration.position.0 + 1));
    let uploaded = degraded_segment_path(
        PARTITION,
        activated.epoch,
        LogPosition(fixture.cut.position.0 + 1),
        barrier,
    )
    .unwrap();
    assert!(store.head(&uploaded).await.is_ok());
    read_recovered_documents(&candidate, &fixture).await;
    candidate.shutdown().await.unwrap();

    let restarted = RunningNode::start(settings()).await.unwrap();
    wait_for_owner(&restarted).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.activated && head.degraded);
    assert_eq!(head.epoch, Epoch(activated.epoch.0 + 1));
    read_recovered_documents(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_legacy_takeover_retries_unavailable_manifest_in_the_same_boot() {
    assert_reclaimed_takeover_retries_unavailable_manifest(false).await;
}

#[tokio::test]
async fn reclaimed_staged_takeover_retries_unavailable_manifest_in_the_same_boot() {
    assert_reclaimed_takeover_retries_unavailable_manifest(true).await;
}

async fn assert_reclaimed_takeover_retries_unavailable_manifest(staged: bool) {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, before) = prepare_protected_takeover(&fixture, dir.path()).await;
    let candidate = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let policy = TakeoverPolicy::try_from(&protected_config(&before)).unwrap();
    let staged_ctx = staged.then(|| staged_takeover_context(candidate.context(), &policy));
    let ctx = staged_ctx.as_ref().unwrap_or_else(|| candidate.context());

    // Boot the passive node first, then obstruct CURRENT before running takeover.
    let manifest = ManifestScope::new(NonZeroU64::new(before.generation).unwrap(), PARTITION)
        .unwrap()
        .current_path()
        .unwrap();
    let path = dir.path().join("store/objects").join(manifest.as_str());
    let parent = path.parent().unwrap();
    let backup = dir.path().join("manifests-backup");
    std::fs::rename(parent, &backup).unwrap();
    std::fs::write(parent, b"temporary manifest failure").unwrap();
    assert!(matches!(
        store.get(&manifest, None).await,
        Err(StoreError::Unavailable(_))
    ));

    let mut recover = Box::pin(run_until_owner(ctx, policy, None));
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            result = &mut recover => panic!("takeover ended before the manifest recovered: {result:?}"),
            () = ctx.protected_install_unavailable.notified() => {}
        }
    })
    .await
    .expect("the activated owner must defer installation while CURRENT is unavailable");
    let published = load_head(&store, PARTITION).await.unwrap();
    assert!(published.0.activated);
    assert_eq!(published.0.owner, PEER);
    assert_eq!(published.0.epoch, Epoch(before.epoch.0 + 1));
    assert!(ctx.owner_store().await.is_none());
    std::fs::remove_file(parent).unwrap();
    std::fs::rename(&backup, parent).unwrap();
    let uploader = tokio::time::timeout(Duration::from_secs(10), &mut recover)
        .await
        .expect("the same boot must install its activated owner once CURRENT recovers")
        .unwrap();
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), published);
    assert!(ctx.owner_store().await.is_some());
    if let Some(uploader) = uploader {
        assert!(staged);
        assert_eq!(
            published.0.a5_archive_mode(),
            strata_node::coord::A5ArchiveMode::Staged
        );
        let written = ctx
            .owner_store()
            .await
            .unwrap()
            .lock()
            .await
            .put(ctx.env.as_ref(), put_request("after-staged-install-retry"))
            .await
            .unwrap();
        assert_eq!(put_point(written.version).epoch, published.0.epoch);
        ctx.trigger_shutdown();
        uploader.join(ctx).await.unwrap();
    } else {
        assert!(!staged);
        read_recovered_documents(&candidate, &fixture).await;
    }
    drop(recover);
    candidate.shutdown().await.unwrap();
}

fn staged_takeover_context(ctx: &ServerContext, policy: &TakeoverPolicy) -> Arc<ServerContext> {
    let mut staged = ServerContext::new(
        ctx.node_id.clone(),
        ctx.zone.clone(),
        ctx.advertise_addr.clone(),
        ctx.partition_id.clone(),
        ctx.namespace.clone(),
        ctx.keyspace.clone(),
        Arc::clone(&ctx.env),
        ctx.replica.clone(),
    );
    staged.staged_a5 = Some(policy.streams().clone());
    Arc::new(staged)
}

async fn prepare_protected_takeover(
    fixture: &Fixture,
    dir: &Path,
) -> (FilesystemObjectStore, PartitionHead) {
    let journal = journal_path(dir, PEER);
    fixture.write_bound_journal(&journal).await;
    let (head, _) = reclaim_sealed_journal(fixture, &journal).await;
    publish_sealed_prefix(fixture, &head).await;
    (copy_store(fixture, dir).await, head)
}

pub(super) fn protected_config(head: &PartitionHead) -> ProtectedArchiveConfig {
    ProtectedArchiveConfig {
        generation: NonZeroU64::new(head.generation).unwrap(),
        retention_classes: [head.retention_class].into(),
        historical: Vec::new(),
    }
}

async fn wait_for_owner(node: &RunningNode) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while node.context().owner_store().await.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the protected candidate must install its owner store");
}

async fn read_recovered_documents(node: &RunningNode, fixture: &Fixture) {
    let mut reader = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, fixture).await;
}

async fn publish_sealed_prefix(fixture: &Fixture, head: &PartitionHead) {
    let entries = fixture.env.log.read(LogPosition(1), 8).await.unwrap();
    publish_sealed_entries(&fixture.env, head, &entries).await;
}

pub(super) async fn publish_sealed_entries(
    env: &TestEnv<impl LogDevice>,
    head: &PartitionHead,
    entries: &[LogEntry],
) {
    let env = Arc::new(env.replace_log(MemoryLogDevice::default()));
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: head.owner.clone(),
        node_epoch: head.owner_node_epoch,
        flush_tick: Duration::from_millis(100),
        max_in_flight: 1,
    };
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::clone(&env), config, ArchivePartition::P0).unwrap();
    let mut previous = Epoch(0);
    for entry in entries {
        let header = journal_frame_header(entry, 0, previous).unwrap();
        let frame = encode_stle(&header, &entry.payload).unwrap();
        handle.try_queue(head.epoch, frame).unwrap();
        previous = entry.epoch;
    }
    drop(handle);
    uploader.run().await.unwrap();
    let mut catalog =
        CatalogBuilder::new(head.generation, &head.owner, head.owner_node_epoch, 0).unwrap();
    let primary = env.primary_store();
    let mut reader = ArchiveReader::open(
        primary,
        PARTITION,
        head.retention_class,
        &head.owner,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
        panic!("expected the legacy archive prefix");
    };
    catalog.record_verified(&segment).unwrap();
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(primary, head.generation, &draft)
        .await
        .unwrap()
        .unwrap();

    let mut cursor = ArchiveFenceCursor::new(
        PARTITION,
        head.generation,
        head.retention_class,
        ArchiveIncarnation {
            node_id: head.owner.clone(),
            node_epoch: head.owner_node_epoch,
        },
        Epoch(head.epoch.0 + 1),
        env.clock().wall().0 / 1_000,
        &FenceRetention::Protected(primary),
    )
    .unwrap();
    assert!(matches!(
        cursor.next().await.unwrap(),
        FenceStep::Occupied { sequence: 1 }
    ));
    assert!(matches!(
        cursor.next().await.unwrap(),
        FenceStep::Sealed { .. }
    ));
}
