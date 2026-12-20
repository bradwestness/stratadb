use super::*;

#[tokio::test]
async fn pinned_reclamation_retires_a_default_size_journal_segment() {
    use crate::env::{ConfiguredLogDevice, ServerEnv};
    use strata_host::{TonicPeerTransport, TonicTransportConfig};

    let dir = tempfile::tempdir().unwrap();
    let config = JournalConfig::default();
    let segment_bytes = usize::try_from(config.max_segment_bytes).unwrap();
    let log = PartitionJournal::open_bound(dir.path(), config, 0, PARTITION).unwrap();
    let fixture = ScopedJournalEnv {
        env: TestEnv::new(log.clone()).await,
        partition: PARTITION,
    };
    let mut documents = open_legacy_documents(&fixture).await;
    let json = Bytes::from(format!(r#"{{"value":"{}"}}"#, "a".repeat(1024 * 1024)));
    let cut = fill_default_segment(&fixture, &mut documents, &json).await;
    publish_fold(&documents, &fixture).await;
    fixture.clock().advance(Duration::from_secs(301));
    let mut expiration = put_request("default-segment");
    expiration.idempotency_key = Some("large-segment-expiration".into());
    expiration.json = json;
    let expiration = put_point(documents.put(&fixture, expiration).await.unwrap().version);
    publish_fold(&documents, &fixture).await;

    let entries = log
        .read(LogPosition(1), usize::try_from(cut.position.0).unwrap())
        .await
        .unwrap();
    assert_eq!(entries.last().unwrap().position, cut.position);
    assert!(
        entries
            .iter()
            .map(strata_node::repl::estimated_entry_wire_bytes)
            .sum::<usize>()
            > segment_bytes
    );
    drop(entries);
    let primary = ConfiguredObjectStore::Memory(MemoryObjectStore::default());
    copy_fixture_objects(&fixture, &primary).await;
    let mut server = ServerEnv::new(
        primary,
        Some(ConfiguredLogDevice::Shared(log.clone())),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    )
    .with_log_partition(PARTITION.into());
    server.set_local_identity(OWNER.into(), fixture.env.boot);
    let ctx = install_reclaim_context(server, documents).await;
    let mut uploader = tokio::spawn({
        let ctx = Arc::clone(&ctx);
        async move { crate::archive_runtime::run(&ctx).await }
    });
    tokio::select! {
        biased;
        result = &mut uploader => panic!("archive uploader exited before confirming the cut: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(30), async {
            while !ctx.archive_durability.permits_reclamation(expiration.position) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }) => result.unwrap(),
    }

    catalog_through(ctx.env.primary_store(), expiration.position).await;
    let mut shutdown = ctx.subscribe_shutdown();
    assert!(
        reclaim_current_owner(&ctx, &log, &ReclaimMode::Pinned, None, &mut shutdown)
            .await
            .unwrap()
            .is_some()
    );
    assert_pinned_cut(&ctx, &log, cut).await;
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();

    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let proof = ReclaimedJournalStartup::prepare_for_node(ctx.env.as_ref(), &replica, OWNER)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.replay_anchor().base, live_anchor(&log).base);
    proof
        .install_for_owner(ctx.env.as_ref(), &replica)
        .await
        .unwrap();
}

async fn fill_default_segment(
    env: &ScopedJournalEnv,
    documents: &mut PartitionDocumentStore,
    json: &Bytes,
) -> LogPoint {
    let mut request = put_request("default-segment");
    request.json = json.clone();
    let mut cut = LogPoint::default();
    // Overwrites record both images, filling the segment before the expiration write.
    for index in 0..32 {
        request.idempotency_key = Some(format!("default-segment-{index}"));
        cut = put_point(documents.put(env, request.clone()).await.unwrap().version);
    }
    cut
}

async fn catalog_through(store: &impl ObjectStore, through: LogPosition) {
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    let mut reader = ArchiveReader::open(
        store,
        PARTITION,
        head.retention_class,
        &head.owner,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let mut catalog =
        CatalogBuilder::new(head.generation, &head.owner, head.owner_node_epoch, 0).unwrap();
    let mut progress = ArchiveProgress::new(head.generation);
    // The live uploader publishes catalogs by wall-clock minute. Publish the
    // verified test coverage immediately so the trim can use it within this minute.
    loop {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("expected an archived segment through {through:?}");
        };
        catalog.record_verified(&segment).unwrap();
        progress.observe(&segment).unwrap();
        if segment
            .runs()
            .iter()
            .any(|run| run.index().last_pos >= through)
        {
            break;
        }
    }
    publish_catalog(store, head.generation, &catalog.finish(&progress).unwrap())
        .await
        .unwrap()
        .unwrap();
}
