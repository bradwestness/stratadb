use strata_node::coord::RetentionClass;

use super::*;

#[path = "shared_live/contention.rs"]
mod contention;

#[tokio::test]
async fn shared_a5_reclamation_remains_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let mut settings = staged_config(dir.path());
    settings.network.shared_only_a5 = true;
    let policy = crate::runtime::TakeoverPolicy::configured(&settings).unwrap();
    let node = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&node).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.uses_shared_a5());
    let ctx = node.context();
    wait_for_archive(ctx, cut.position).await;
    let log = shared_log(node.env().as_ref());
    let mut shutdown = ctx.subscribe_shutdown();
    assert_eq!(
        reclaim_current_owner(
            ctx,
            log,
            &ReclaimMode::Filesystem(store),
            policy.as_ref(),
            &mut shutdown,
        )
        .await
        .unwrap(),
        None
    );
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_a5_reclaims_an_earlier_epoch_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let settings = || {
        let mut settings = staged_config(dir.path());
        settings.network.shared_only_a5 = true;
        settings.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
        settings
    };
    let node = RunningNode::start(settings()).await.unwrap();
    wait_for_owner(&node).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.uses_shared_a5());
    let log = node.env().log_device().unwrap();
    wait_for_reclaimed_base(log, cut).await;
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    let written = write_after_reclamation(&node).await;
    node.shutdown().await.unwrap();

    let restarted = RunningNode::start(settings()).await.unwrap();
    wait_for_owner(&restarted).await;
    let (current, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(current.uses_shared_a5() && current.epoch > head.epoch);
    assert_eq!(
        restarted
            .context()
            .replica
            .as_ref()
            .unwrap()
            .replay_base()
            .await,
        cut
    );
    assert_recovers_shared_write(&restarted, written).await;
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_shared_startup_retries_an_unavailable_archive_slot() {
    use crate::runtime::partition_startup::recover_reclaimed_partition;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let (store, cut, _) = prepare_staged_reclaim(path).await;
    let (prior, _) = load_head(&store, PARTITION).await.unwrap();
    let node = start_shared_owner(path).await;
    let fixture = SharedTrimFixture::stop(path, node).await;
    assert!(fixture.attempt(&store, None).await.unwrap().is_some());
    drop(fixture);
    let record = load_head(&store, PARTITION).await.unwrap();
    assert!(record.0.uses_shared_a5());
    let barrier = record.0.owner_history[&record.0.epoch.0]
        .first_position
        .unwrap();

    let config = shared_config(path);
    let policy = crate::runtime::TakeoverPolicy::configured(&config)
        .unwrap()
        .unwrap();
    let archived_cut = slot_path(&prior, prior.retention_class, 1);
    let env = TestEnv::new(open_quorum_journal(&journal_path(path, OWNER)))
        .await
        .with_store(store)
        .busy_readback(archived_cut);
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    assert_eq!(replica.commit_index().await, LogPosition(0));
    assert_eq!(replica.replay_base().await, cut);

    let mut startup = std::pin::pin!(recover_reclaimed_partition(
        &env,
        OWNER,
        &config.network,
        &replica,
        Some(policy.streams())
    ));
    tokio::select! {
        biased;
        () = env.primary_store().captured.notified() => {}
        result = &mut startup => panic!("startup finished before reading the faulted slot: {result:?}"),
    }
    assert_eq!(replica.commit_index().await, LogPosition(0));
    let (installed, anchor) = startup.await.unwrap();
    assert_eq!(installed, record);
    assert_eq!(anchor.base.point, cut);
    assert_eq!(replica.commit_index().await, barrier);
}

async fn write_after_reclamation(node: &RunningNode) -> LogPoint {
    let ctx = node.context();
    let documents = ctx.owner_store().await.unwrap();
    let written = documents
        .lock()
        .await
        .put(ctx.env.as_ref(), put_request("after-shared-reclamation"))
        .await
        .unwrap();
    put_point(written.version)
}

async fn assert_recovers_shared_write(node: &RunningNode, written: LogPoint) {
    let ctx = node.context();
    let documents = ctx.owner_store().await.unwrap();
    let recovered = documents
        .lock()
        .await
        .get(
            ctx.env.as_ref(),
            &put_request("after-shared-reclamation").key,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(recovered.version), written);
}

#[tokio::test]
async fn shared_a5_restarts_with_a_corrupt_excluded_archive_copy() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let (prior, _) = load_head(&store, PARTITION).await.unwrap();
    let node = start_shared_owner(dir.path()).await;
    let written = write_after_reclamation(&node).await;
    let fixture = SharedTrimFixture::stop(dir.path(), node).await;
    let hot = install_excluded_copy(&store, &prior).await;

    assert!(fixture.attempt(&store, None).await.unwrap().is_some());
    assert_eq!(live_anchor(fixture.log()).base.point, cut);
    drop(fixture);

    let restarted = start_shared_owner(dir.path()).await;
    assert_recovers_shared_write(&restarted, written).await;
    assert_eq!(store.get(&hot, None).await.unwrap().bytes, "corrupt");
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_a5_resumes_an_interrupted_claim_with_a_corrupt_excluded_copy() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let (prior, _) = load_head(&store, PARTITION).await.unwrap();
    let node = start_shared_owner(dir.path()).await;
    let written = write_after_reclamation(&node).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    let fixture = SharedTrimFixture::stop(dir.path(), node).await;
    assert!(fixture.attempt(&store, None).await.unwrap().is_some());
    drop(fixture);

    let pending = super::shared::interrupt_claim(dir.path(), &store, &head, cut).await;
    install_excluded_copy(&store, &prior).await;
    let restarted = start_shared_owner(dir.path()).await;
    assert_recovers_shared_write(&restarted, written).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.owner_history[&pending.epoch.0].is_abandoned());
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_a5_refuses_a_gap_below_the_acknowledged_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let node = start_shared_owner(dir.path()).await;
    let written = write_after_reclamation(&node).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    let entry = &head.owner_history[&head.epoch.0];
    assert_eq!(entry.last_position, Some(written.position));
    assert!(entry.first_position.unwrap() < written.position);
    let mut archive = open_stream(&store, &head, head.retention_class).await;
    let path = loop {
        let ArchiveStep::Segment(segment) = archive.next().await.unwrap() else {
            panic!("archive did not cover the acknowledged write");
        };
        if segment
            .runs()
            .iter()
            .any(|run| run.index().last_pos == written.position)
        {
            break slot_path(&head, head.retention_class, segment.header.sequence);
        }
    };
    let fixture = SharedTrimFixture::stop(dir.path(), node).await;
    let object = store.get(&path, None).await.unwrap();
    store.delete(&path).await.unwrap();

    let error = fixture.attempt(&store, None).await.unwrap_err();
    assert!(format!("{error:#}").contains("does not reach the takeover's recorded A5 watermark"));
    let log = fixture.log();
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    assert_eq!(
        log.read(written.position, 1).await.unwrap()[0].position,
        written.position
    );

    store
        .put(&path, object.bytes, PutMode::Create)
        .await
        .unwrap();
    assert!(fixture.attempt(&store, None).await.unwrap().is_some());
    assert_eq!(live_anchor(log).base.point, cut);
}

#[tokio::test]
async fn shared_a5_rechecks_archive_and_fold_objects_after_reserving_filesystem_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let (prior, _) = load_head(&store, PARTITION).await.unwrap();
    let node = start_shared_owner(dir.path()).await;
    let fixture = SharedTrimFixture::stop(dir.path(), node).await;
    let log = fixture.log();
    let scope = ManifestScope::new(NonZeroU64::new(prior.generation).unwrap(), PARTITION).unwrap();
    for path in [
        slot_path(&prior, prior.retention_class, 1),
        scope.current_path().unwrap(),
    ] {
        let object = store.get(&path, None).await.unwrap();
        let error = fixture.attempt(&store, Some(&path)).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("precondition failed for {path}")),
            "{error:#}"
        );
        assert_eq!(live_anchor(log).base.point, LogPoint::default());
        assert_eq!(
            log.read(cut.position, 1).await.unwrap()[0].position,
            cut.position
        );
        store
            .put(&path, object.bytes, PutMode::Create)
            .await
            .unwrap();
    }

    assert!(fixture.attempt(&store, None).await.unwrap().is_some());
    assert_eq!(live_anchor(log).base.point, cut);
}

fn shared_config(dir: &Path) -> crate::config::ServerConfig {
    let mut settings = staged_config(dir);
    settings.network.shared_only_a5 = true;
    settings
}

async fn start_shared_owner(dir: &Path) -> RunningNode {
    // Leave the background trim disabled so each test controls when proof and publication run.
    let node = RunningNode::start(shared_config(dir)).await.unwrap();
    wait_for_owner(&node).await;
    node
}

struct SharedTrimFixture {
    env: Arc<crate::env::ServerEnv>,
    documents: crate::runtime::base_adoption::OwnerStore,
    policy: crate::runtime::TakeoverPolicy,
}

impl SharedTrimFixture {
    async fn stop(dir: &Path, node: RunningNode) -> Self {
        let documents = node.context().owner_store().await.unwrap();
        let env = Arc::clone(node.env());
        let policy = crate::runtime::TakeoverPolicy::configured(&shared_config(dir))
            .unwrap()
            .unwrap();
        // Drain the fold and uploader tasks so only the injected storage mutation
        // can change the evidence between proof capture and reservation.
        node.shutdown().await.unwrap();
        Self {
            env,
            documents,
            policy,
        }
    }

    fn log(&self) -> &strata_host::PartitionJournal {
        shared_log(self.env.as_ref())
    }

    async fn attempt(
        &self,
        store: &FilesystemObjectStore,
        delete_before_reservation: Option<&strata_substrate::ObjectPath>,
    ) -> anyhow::Result<Option<NonZeroU64>> {
        use crate::runtime::journal_reclaim::{ProofEnv, ReclaimEnv, reserve_filesystem};
        use strata_substrate::LogError;

        let documents = self.documents.lock().await;
        let owner = documents.owner().capture_live_journal_cut_owner();
        let fold = documents.capture_fold().unwrap();
        let proof = ProofEnv::new(Arc::clone(&self.env));
        let (_shutdown, cancel) = tokio::sync::watch::channel(false);
        Box::pin(reclaim_one(
            ReclaimEnv {
                env: self.env.as_ref(),
                proof: Some(&proof),
                allow_staged_barrier: false,
            },
            self.log(),
            &owner,
            &fold,
            Some(&self.policy),
            cancel,
            |_, _| async {
                if let Some(path) = delete_before_reservation {
                    store.delete(path).await.unwrap();
                }
                let evidence = proof
                    .take_evidence()
                    .map_err(|error| LogError::Io(error.to_string()))?;
                reserve_filesystem(store, self.env.as_ref(), &owner, evidence)
                    .await
                    .map(Some)
            },
        ))
        .await
    }
}

async fn install_excluded_copy(
    store: &FilesystemObjectStore,
    prior: &PartitionHead,
) -> strata_substrate::ObjectPath {
    use strata_node::archive::catalog_path;

    let standard = slot_path(prior, prior.retention_class, 1);
    let hot = slot_path(prior, RetentionClass::Hot, 1);
    let original = store.get(&standard, None).await.unwrap();
    let hot_version = store
        .put(&hot, original.bytes, PutMode::Create)
        .await
        .unwrap();

    // The unfiltered checkpoint reader reaches the Hot catalog before the Standard one.
    publish_class_catalog(store, prior, prior.retention_class, 60_000).await;
    store
        .delete(&catalog_path(prior.generation, &prior.owner, prior.owner_node_epoch, 0).unwrap())
        .await
        .unwrap();
    publish_class_catalog(store, prior, RetentionClass::Hot, 0).await;
    store
        .put(
            &hot,
            Bytes::from_static(b"corrupt"),
            PutMode::Update(hot_version.token),
        )
        .await
        .unwrap();
    hot
}

async fn publish_class_catalog(
    store: &FilesystemObjectStore,
    head: &PartitionHead,
    class: RetentionClass,
    time: u64,
) {
    let mut archive = open_stream(store, head, class).await;
    let ArchiveStep::Segment(segment) = archive.next().await.unwrap() else {
        panic!("expected the archived cut");
    };
    let mut catalog =
        CatalogBuilder::new(head.generation, &head.owner, head.owner_node_epoch, time).unwrap();
    catalog.record_verified(&segment).unwrap();
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(store, head.generation, &draft)
        .await
        .unwrap();
}

async fn open_stream<'a>(
    store: &'a FilesystemObjectStore,
    head: &PartitionHead,
    class: RetentionClass,
) -> ArchiveReader<'a, FilesystemObjectStore> {
    ArchiveReader::open(store, PARTITION, class, &head.owner, head.owner_node_epoch)
        .await
        .unwrap()
}

pub(super) fn slot_path(
    head: &PartitionHead,
    class: RetentionClass,
    sequence: u64,
) -> strata_substrate::ObjectPath {
    let path = strata_node::archive::segment_path(
        head.generation,
        class,
        &head.owner,
        head.owner_node_epoch,
        sequence,
    )
    .unwrap();
    strata_substrate::ObjectPath::parse(path.as_str().replacen("segments/", "segments/p0/", 1))
        .unwrap()
}
