use super::super::super::super::fixture::ScopedJournalEnv;
use super::*;
use strata_node::doc::{DocLogRecord, ReclaimedJournalStartup};

#[path = "quorum/fold_selection.rs"]
mod fold_selection;
#[path = "quorum/pending_fold.rs"]
mod pending_fold;
#[path = "quorum/runtime_reclaim.rs"]
mod runtime_reclaim;
#[path = "quorum/same_boot.rs"]
mod same_boot;
#[path = "quorum/staged.rs"]
mod staged;

#[tokio::test]
async fn retained_barrier_does_not_allow_an_archived_cut_without_current() {
    let mut fixture = Fixture::legacy_a5_with_fold(true).await;
    fixture.env.boot = fixture.env.boot.saturating_add(1);
    let dir = tempfile::tempdir().unwrap();
    fixture.write_bound_journal(dir.path()).await;
    let log = open_quorum_journal(dir.path());
    let entries = fixture.env.log.read(LogPosition(1), 2).await.unwrap();
    let env = ScopedJournalEnv {
        env: fixture.env.replace_log(log),
        partition: PARTITION,
    };
    let owner = activate(&env.env).await;
    let head = owner.head();
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert!(barrier > fixture.expiration.position);
    let mut archive_head = head.clone();
    archive_head.epoch = fixture.cut.epoch;
    archive_head.owner_node_epoch = head.owner_history[&fixture.cut.epoch.0].node_epoch;
    publish_sealed_entries(&env.env, &archive_head, &entries).await;
    let log = &env.env.log;
    let anchor = live_anchor(log);
    fixture
        .context
        .clone()
        .capture_archived_recovery_prefix(&owner, &env, BTreeMap::new())
        .await
        .unwrap();
    let current = ManifestScope::new(NonZeroU64::new(head.generation).unwrap(), PARTITION)
        .unwrap()
        .current_path()
        .unwrap();
    env.primary_store().delete(&current).await.unwrap();

    assert!(matches!(
        fixture.context.capture_archived_recovery_prefix(&owner, &env, BTreeMap::new()).await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::BaseCoverage(point)))
            if point == fixture.cut
    ));
    assert_eq!(live_anchor(log), anchor);
}

#[tokio::test]
async fn pinned_fold_proves_expiration_after_current_advances_past_the_local_tip() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, context, cut, expiration) = legacy_cut(dir.path()).await;
    let owner = documents.owner();
    let before = live_anchor(&env.env.log);
    assert!(matches!(
        context.clone().capture_archived_recovery_prefix(owner, &env, BTreeMap::new()).await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::TrimExpirationBarrier(point)))
            if point == expiration
    ));
    assert_eq!(live_anchor(&env.env.log), before);

    let published = publish_fold(&documents, &env).await;
    assert_eq!(published.current.applied_position, expiration.position);
    let captured = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(owner.head_token(), &before)
        .unwrap();
    assert!(captured.encode().starts_with(b"STNJDOC3"));
    let mut later = copy_complete_log(&env).await;
    reclaim_first_cut(&env.env.log, &captured, expiration).await;
    assert_eq!(live_anchor(&env.env.log).base.point, cut);
    owner
        .local_replica()
        .sync_promised_epoch(&env.env.log)
        .await
        .unwrap();
    assert_eq!(owner.local_replica().replay_base().await, cut);
    drop(documents);

    later.boot = later.boot.saturating_add(1);
    let successor = activate(&later).await;
    let mut documents = PartitionDocumentStore::open_recovered_with_overlay(
        successor,
        &later,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    let ahead = put_point(
        documents
            .put(&later, put_request("ahead-of-reclaimed-replica"))
            .await
            .unwrap()
            .version,
    );
    assert_eq!(
        publish_fold(&documents, &later)
            .await
            .current
            .applied_position,
        ahead.position
    );
    let replica = ReplicaState::open(PARTITION, &env.env.log).await.unwrap();
    assert_eq!(replica.last_point().await, expiration);
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    proof.install(&env, &replica).await.unwrap();
    assert_eq!(replica.commit_index().await, expiration.position);
    drop(replica);

    assert_substituted_expiration_rejected(&env, cut, expiration).await;

    let log = &env.env.log;
    let head = documents.owner().head();
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert!(barrier > expiration.position && barrier < ahead.position);
    log.save_meta(&ReplicaMeta {
        promised_epoch: head.epoch,
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    log.append(None, &later.log.read(barrier, 1).await.unwrap())
        .await
        .unwrap();
    let replica = ReplicaState::open(PARTITION, log).await.unwrap();
    let proof = ReclaimedJournalStartup::prepare(&env, &replica)
        .await
        .unwrap()
        .unwrap();
    proof.install(&env, &replica).await.unwrap();
    assert_eq!(replica.commit_index().await, barrier);
    drop(replica);
    assert_substituted_expiration_rejected(&env, cut, expiration).await;

    let scope = ManifestScope::new(published.current.generation, PARTITION).unwrap();
    let witness_manifest = scope
        .manifest_path(NonZeroU64::new(published.current.manifest_version).unwrap())
        .unwrap();
    env.primary_store().delete(&witness_manifest).await.unwrap();
    let reopened = ReplicaState::open(PARTITION, &env.env.log).await.unwrap();
    assert!(
        ReclaimedJournalStartup::prepare(&env, &reopened)
            .await
            .is_err()
    );
    assert_eq!(reopened.commit_index().await, LogPosition(0));
}

async fn assert_substituted_expiration_rejected(
    env: &ScopedJournalEnv,
    cut: LogPoint,
    expiration: LogPoint,
) {
    let log = &env.env.log;
    let original = log.read(expiration.position, 2).await.unwrap();
    let mut substituted = original.clone();
    let LogRecord::Data { payload } = LogRecord::decode(&original[0].payload).unwrap() else {
        panic!("expected a document mutation");
    };
    let mut record = DocLogRecord::decode(&payload).unwrap();
    record.idempotency_key = Some("substituted-expiration".into());
    substituted[0].payload = LogRecord::Data {
        payload: record.encode().unwrap(),
    }
    .encode()
    .unwrap();
    log.append(Some(cut.position), &substituted).await.unwrap();
    let replica = ReplicaState::open(PARTITION, log).await.unwrap();
    assert_eq!(
        replica.last_point().await.position,
        original.last().unwrap().position
    );
    assert!(matches!(
        ReclaimedJournalStartup::prepare(env, &replica).await,
        Err(DocError::FoldedReplayMismatch(position)) if position == expiration.position
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
    drop(replica);
    log.append(Some(cut.position), &original).await.unwrap();
}

async fn copy_complete_log(env: &ScopedJournalEnv) -> TestEnv<MemoryLogDevice> {
    let full = MemoryLogDevice::default();
    full.save_meta(&env.env.log.load_meta().await.unwrap().unwrap())
        .await
        .unwrap();
    full.append(None, &env.env.log.read(LogPosition(1), 8).await.unwrap())
        .await
        .unwrap();
    env.env.replace_log(full)
}

#[tokio::test]
async fn quorum_owner_rejects_trim_and_restarts_after_interrupted_shrink() {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let dir = tempfile::tempdir().unwrap();
    let (head, _) = load_head(fixture.env.primary_store(), PARTITION)
        .await
        .unwrap();
    let entries = fixture.env.log.read(LogPosition(1), 2).await.unwrap();
    let mut archive_head = head.clone();
    archive_head.epoch = fixture.cut.epoch;
    archive_head.owner_node_epoch = head.owner_history[&fixture.cut.epoch.0].node_epoch;
    publish_sealed_entries(&fixture.env, &archive_head, &entries).await;
    for id in [OWNER, PEER] {
        fixture
            .write_bound_journal(&journal_path(dir.path(), id))
            .await;
    }
    let archive = copy_store(&fixture, dir.path()).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let protected = || {
        let mut settings = owner_config(dir.path(), &peer);
        settings.network.protected_archive = Some(protected_config(&head));
        settings
    };
    let node = RunningNode::start(protected()).await.unwrap();
    let store = node.context().owner_store().await.unwrap();
    let documents = store.lock().await;
    let owner = documents.owner();
    assert!(owner.is_ready() && !owner.head().degraded);
    let env = node.context().env.as_ref();
    let before = live_anchor(shared_log(env));
    let capture = crate::runtime::capture_archived_recovery_prefix;
    let ordinary = owner_config(dir.path(), &peer);
    assert!(matches!(
        capture(&ordinary, owner, env, fixture.context.clone())
            .await
            .unwrap_err()
            .downcast::<DocError>()
            .unwrap(),
        DocError::ReclaimedReplay(ReclaimedReplayError::TrimQuorumOwner)
    ));
    let error = capture(&protected(), owner, env, fixture.context.clone())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("protected archive startup requires a complete local journal prefix")
    );
    assert_eq!(live_anchor(shared_log(env)), before);
    assert_eq!(
        shared_log(env)
            .read(fixture.cut.position, 1)
            .await
            .unwrap()
            .len(),
        1
    );
    drop(documents);
    drop(store);
    node.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();

    // Model an interruption after shrink publishes its pending head.
    let (head, token) = load_head(&archive, PARTITION).await.unwrap();
    let pending = head
        .next_shrink_degraded(OWNER, head.write_nonce + 1)
        .unwrap();
    assert!(!pending.activated && pending.degraded);
    assert!(matches!(
        cas_update_head(&archive, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let restarted = RunningNode::start(ordinary).await.unwrap();
    assert_eq!(
        live_anchor(shared_log(restarted.context().env.as_ref()))
            .base
            .point,
        before.base.point
    );
    assert!(
        restarted
            .context()
            .owner_store()
            .await
            .unwrap()
            .lock()
            .await
            .owner()
            .head()
            .degraded
    );
    read_recovered_documents(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn archive_scan_failure_after_concurrent_reclamation_reports_a_stale_attachment() {
    let dir = tempfile::tempdir().unwrap();
    let (mut env, documents, context, cut, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let pinned = context
        .clone()
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(owner.head_token(), &live_anchor(&env.env.log))
        .unwrap();
    assert!(pinned.encode().starts_with(b"STNJDOC3"));
    drop(documents);
    env.env.boot = env.env.boot.saturating_add(1);
    let owner = activate(&env.env).await;
    let documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let owner = documents.owner();
    // Prepare the competing trim from the original unpinned cut so it uses
    // the new owner's activation barrier instead of the prior fold witness.
    let installed = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(owner.head_token(), &live_anchor(&env.env.log))
        .unwrap();
    assert!(installed.encode().starts_with(b"STNJDOC2"));
    let slot = env
        .primary_store()
        .list(None, None)
        .await
        .unwrap()
        .into_iter()
        .find(|object| object.path.as_str().ends_with("/000000000001.stsg"))
        .unwrap()
        .path;
    let env = ScopedJournalEnv {
        env: env.env.pause_readback(slot, 1),
        partition: PARTITION,
    };
    let store = env.primary_store();
    let mut capture =
        std::pin::pin!(pinned.capture_archived_recovery_prefix(owner, &env, BTreeMap::new()));
    tokio::select! {
        biased;
        result = &mut capture => panic!("capture returned before the archive slot read paused: {result:?}"),
        () = store.captured.notified() => {}
    }
    reclaim_first_cut(&env.env.log, &installed, expiration).await;
    assert_eq!(live_anchor(&env.env.log).base.point, cut);
    store.resume.notify_one();

    assert!(matches!(
        capture.await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
}

type LegacyCutFixture = (
    ScopedJournalEnv,
    PartitionDocumentStore,
    DocumentReplayContext,
    LogPoint,
    LogPoint,
);

async fn legacy_cut(dir: &Path) -> LegacyCutFixture {
    legacy_cut_after(dir, Duration::from_secs(301)).await
}

async fn legacy_cut_after(dir: &Path, delay: Duration) -> LegacyCutFixture {
    let env = quorum_env(dir).await;
    let documents = open_legacy_documents(&env).await;
    let (documents, context, cut, expiration) = write_cut_after(&env, documents, delay).await;
    let entries = env.env.log.read(LogPosition(1), 2).await.unwrap();
    assert_eq!(entries.last().unwrap().position, cut.position);
    publish_sealed_entries(&env.env, documents.owner().head(), &entries).await;
    (env, documents, context, cut, expiration)
}

async fn open_legacy_documents(env: &ScopedJournalEnv) -> PartitionDocumentStore {
    let head = PartitionHead::initial(PARTITION, OWNER, [OWNER.into()].into(), 1).unwrap();
    create_head(env.primary_store(), &head).await.unwrap();
    let owner = activate(&env.env).await;
    PartitionDocumentStore::open_recovered_with_overlay(owner, env, DocStoreConfig::default())
        .await
        .unwrap()
}

async fn quorum_env(dir: &Path) -> ScopedJournalEnv {
    ScopedJournalEnv {
        env: TestEnv::new(open_quorum_journal(dir)).await,
        partition: PARTITION,
    }
}

async fn copy_fixture_store(env: &ScopedJournalEnv, dir: &Path) -> FilesystemObjectStore {
    let destination = FilesystemObjectStore::open(dir.join("store")).unwrap();
    copy_fixture_objects(env, &destination).await;
    destination
}

async fn copy_fixture_objects(env: &ScopedJournalEnv, destination: &impl ObjectStore) {
    let source = env.primary_store();
    for meta in source.list(None, None).await.unwrap() {
        let object = source.get(&meta.path, None).await.unwrap();
        destination
            .put(&meta.path, object.bytes, PutMode::Create)
            .await
            .unwrap();
    }
}

type CutDocuments = (
    PartitionDocumentStore,
    DocumentReplayContext,
    LogPoint,
    LogPoint,
);

async fn write_cut(
    env: &ScopedJournalEnv<impl ObjectStore + 'static>,
    documents: PartitionDocumentStore,
) -> CutDocuments {
    write_cut_after(env, documents, Duration::from_secs(301)).await
}

async fn write_cut_after(
    env: &ScopedJournalEnv<impl ObjectStore + 'static>,
    mut documents: PartitionDocumentStore,
    delay: Duration,
) -> CutDocuments {
    // Two records of this size force the bound journal to seal the segment at the cut.
    let json = Bytes::from(format!(r#"{{"value":"{}"}}"#, "a".repeat(9_000)));
    let mut first = put_request("cut");
    first.json = json.clone();
    let cut = put_point(documents.put(env, first).await.unwrap().version);
    let snapshot = publish_fold(&documents, env).await;
    assert_eq!(snapshot.current.applied_position, cut.position);
    let scope = documents.capture_fold().unwrap().scope().unwrap();
    env.clock().advance(delay);
    let mut second = put_request("expiration");
    second.json = json;
    let expiration = put_point(documents.put(env, second).await.unwrap().version);
    let owner = documents.owner();
    assert!(owner.head().degraded);
    assert_eq!(owner.commit_index(), expiration.position);
    assert_eq!(cut.epoch, expiration.epoch);
    let barrier = owner.head().owner_history[&cut.epoch.0]
        .first_position
        .unwrap();
    assert!(barrier < expiration.position);

    let context = DocumentReplayContext::new(scope, cut, expiration, &snapshot).unwrap();
    (documents, context, cut, expiration)
}

fn open_quorum_journal(dir: &Path) -> PartitionJournal {
    let config = JournalConfig {
        max_segment_bytes: SEGMENT_LIMIT,
        ..JournalConfig::default()
    };
    PartitionJournal::open_bound(dir, config, 0, PARTITION).unwrap()
}

async fn reclaim_first_cut(
    log: &PartitionJournal,
    context: &DocumentReplayContext,
    expiration: LogPoint,
) {
    let trimmer = log.trimmer();
    let frontiers = BTreeMap::from([(0, expiration)]);
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    let cut = context.sealed_recovery_anchor().unwrap().point;
    plan.set_replay_context(0, cut, &context.encode()).unwrap();
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(NonZeroU64::MIN)
    );
}
