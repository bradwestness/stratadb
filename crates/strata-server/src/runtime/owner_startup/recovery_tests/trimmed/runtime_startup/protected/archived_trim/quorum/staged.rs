use std::num::NonZeroUsize;

use strata_node::archive::UploadError;
use strata_node::coord::A5ArchiveMode;
use strata_node::doc::JournalUploadQueue;

use super::super::super::super::staged_a5::staged_config;
use super::*;

#[path = "staged/archive_read.rs"]
mod archive_read;
#[path = "staged/live_cut.rs"]
mod live_cut;

#[tokio::test(start_paused = true)]
async fn staged_dual_write_rejects_a_fold_backed_cut_through_its_activation_barrier() {
    assert_staged_barrier_retained(A5ArchiveMode::Staged).await;
}

#[tokio::test(start_paused = true)]
async fn legacy_owner_with_attached_staged_queue_retains_its_activation_barrier() {
    assert_staged_barrier_retained(A5ArchiveMode::Legacy).await;
}

#[tokio::test]
async fn late_staged_attachment_invalidates_a_captured_barrier_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, context, _, _) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let token = owner.head_token().clone();
    let capture = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap();
    let queue = unused_staged_queue(&env, owner.head());
    let anchor = live_anchor(&env.env.log);
    documents.attach_staged_archive(queue).await.unwrap();
    assert_eq!(documents.owner().head_token(), &token);
    assert_eq!(live_anchor(&env.env.log), anchor);
    assert!(matches!(
        capture.into_context(&token, &anchor),
        Err(ReclaimedReplayError::Invalid(message)) if message.contains("staged A5 activation barrier")
    ));
}

#[tokio::test]
async fn staged_attachment_rejects_a_released_or_reclaimed_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, context, _, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let head = owner.head().clone();
    let token = owner.head_token().clone();
    let log = &env.env.log;
    let context = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(&token, &live_anchor(log))
        .unwrap();
    let queue = unused_staged_queue(&env, &head);
    assert!(matches!(
        documents.attach_staged_archive(Arc::clone(&queue)).await,
        Err(ReplError::InvalidRequest(message)) if message.contains("activation barrier")
    ));
    reclaim_first_cut(log, &context, expiration).await;
    drop(documents);
    let reopened = Arc::new(ReplicaState::open(PARTITION, log).await.unwrap());
    let owner = PartitionOwner::new(OWNER, head, token, reopened).unwrap();
    assert!(matches!(
        owner.with_staged_archive(queue).await,
        Err(ReplError::InvalidRequest(message)) if message.contains("activation barrier")
    ));
}

#[tokio::test]
async fn staged_owner_restarts_with_a_protected_reclaimed_activation_barrier() {
    assert_reclaims_staged_barrier_on_restart(A5ArchiveMode::Staged, false).await;
}

#[tokio::test]
async fn staged_owner_with_a_reclaimed_activation_barrier_can_switch_to_shared() {
    assert_reclaims_staged_barrier_on_restart(A5ArchiveMode::Shared, true).await;
}

#[tokio::test]
async fn stale_staged_catalog_allows_cutover_after_successor_activation() {
    let dir = tempfile::tempdir().unwrap();
    let (env, before, cut) = build_covered_staged_barrier(dir.path(), true).await;
    let store = copy_fixture_store(&env, dir.path()).await;
    drop(env);

    // Stop at the durable state between the successor activation and shared-mode CAS.
    let staged = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let activated = assert_recovers_with_replay_base(&staged, &store, &before, cut).await;
    assert_eq!(activated.a5_archive_mode(), A5ArchiveMode::Staged);
    assert!(
        activated.owner_history[&activated.epoch.0]
            .first_position
            .unwrap()
            > cut.position
    );
    staged.shutdown().await.unwrap();

    let mut settings = staged_config(dir.path());
    settings.network.shared_only_a5 = true;
    let shared = RunningNode::start(settings).await.unwrap();
    let head = assert_recovers_with_replay_base(&shared, &store, &activated, cut).await;
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Shared);
    shared.shutdown().await.unwrap();
}

#[tokio::test]
async fn generic_reclaimed_proof_cannot_admit_a_staged_owner_without_its_archived_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let (env, head, _) = build_covered_staged_barrier(dir.path(), false).await;
    env.primary_store()
        .delete(&staged_barrier_slot(&head))
        .await
        .unwrap();
    let replica = ReplicaState::open(PARTITION, &env.env.log).await.unwrap();
    let prepare = || ReclaimedJournalStartup::prepare_for_node(&env, &replica, OWNER);
    let proof = prepare().await.unwrap().unwrap();
    assert!(matches!(
        proof.install_for_owner(&env, &replica).await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::Invalid(message)))
            if message.contains("protected archive evidence")
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));

    let proof = prepare().await.unwrap().unwrap();
    proof.install(&env, &replica).await.unwrap();
    assert!(replica.commit_index().await > replica.replay_base().await.position);
}

async fn assert_reclaims_staged_barrier_on_restart(mode: A5ArchiveMode, barrier_catalog: bool) {
    let dir = tempfile::tempdir().unwrap();
    let (env, before, cut) = build_covered_staged_barrier(dir.path(), barrier_catalog).await;
    let store = copy_fixture_store(&env, dir.path()).await;
    drop(env);
    let settings = || {
        let mut settings = staged_config(dir.path());
        settings.network.shared_only_a5 = mode == A5ArchiveMode::Shared;
        settings
    };
    assert_missing_staged_barrier_rejects_startup(&store, &before, settings()).await;

    let node = RunningNode::start(settings()).await.unwrap();
    let head = assert_recovers_with_replay_base(&node, &store, &before, cut).await;
    assert_eq!(head.a5_archive_mode(), mode);
    node.shutdown().await.unwrap();

    if mode == A5ArchiveMode::Shared {
        let restarted = RunningNode::start(settings()).await.unwrap();
        let next = assert_recovers_with_replay_base(&restarted, &store, &head, cut).await;
        assert_eq!(next.a5_archive_mode(), A5ArchiveMode::Shared);
        assert_eq!(next.shared_a5_since_epoch, head.shared_a5_since_epoch);
        restarted.shutdown().await.unwrap();
    }
}

async fn assert_recovers_with_replay_base(
    node: &RunningNode,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    cut: LogPoint,
) -> PartitionHead {
    wait_for_owner(node).await;
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    assert!(head.epoch > before.epoch);
    let ctx = node.context();
    assert_eq!(ctx.replica.as_ref().unwrap().replay_base().await, cut);
    let owner = ctx.owner_store().await.unwrap();
    let recovered = owner
        .lock()
        .await
        .get(ctx.env.as_ref(), &put_request("cut").key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(recovered.version), cut);
    head
}

async fn build_covered_staged_barrier(
    dir: &Path,
    barrier_catalog: bool,
) -> (ScopedJournalEnv, PartitionHead, LogPoint) {
    let env = quorum_env(&journal_path(dir, OWNER)).await;
    let (documents, barrier, tasks) = open_with_staged_archive(&env, A5ArchiveMode::Staged).await;
    let (documents, context, cut, expiration) = write_cut(&env, documents).await;
    assert!(barrier < cut.position);
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let head = owner.head().clone();
    if barrier_catalog {
        // Model a publisher that indexed the barrier before the cut's slot landed.
        publish_staged_catalog(&env, &head, 1).await;
    }
    let log = &env.env.log;
    let context = context
        .capture_sealed_recovery_prefix(owner, &env)
        .await
        .unwrap()
        .into_context(owner.head_token(), &live_anchor(log))
        .unwrap();
    // Seed the on-disk state for restart verification independently of the live worker.
    reclaim_first_cut(log, &context, expiration).await;
    assert_eq!(live_anchor(log).base.point, cut);
    assert_eq!(
        log.read(barrier, 1).await.unwrap()[0].position,
        expiration.position
    );
    tasks.finish(documents).await;
    (env, head, cut)
}

pub(super) fn staged_barrier_slot(head: &PartitionHead) -> ObjectPath {
    ObjectPath::parse(format!(
        "gen-{}/segments/{PARTITION}/standard/{OWNER}/{}/000000000001.stsg",
        head.generation, head.owner_node_epoch
    ))
    .unwrap()
}

async fn assert_missing_staged_barrier_rejects_startup(
    store: &FilesystemObjectStore,
    head: &PartitionHead,
    settings: ServerConfig,
) {
    let path = staged_barrier_slot(head);
    let archived = store.get(&path, None).await.unwrap();
    let head_before = load_head(store, PARTITION).await.unwrap();
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    store.delete(&path).await.unwrap();
    let Err(error) = RunningNode::start(settings).await else {
        panic!("startup must verify the archived activation barrier");
    };
    assert!(
        matches!(
            error.downcast_ref::<DocError>(),
            Some(DocError::ReclaimedReplay(
                ReclaimedReplayError::StartupSealedCheckpoint(_)
            ))
        ),
        "{error:#}"
    );
    assert_eq!(load_head(store, PARTITION).await.unwrap(), head_before);
    assert!(matches!(
        store.head(&boot_path).await,
        Err(StoreError::NotFound(_))
    ));
    store
        .put(&path, archived.bytes, PutMode::Create)
        .await
        .unwrap();
}

fn unused_staged_queue(
    env: &ScopedJournalEnv,
    head: &PartitionHead,
) -> Arc<tokio::sync::Mutex<JournalUploadQueue>> {
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: head.owner.clone(),
        node_epoch: env.env.boot.get(),
        flush_tick: Duration::from_millis(25),
        max_in_flight: 1,
    };
    let (handle, _uploader) = SegmentUploader::new_for_partition(
        Arc::new(env.env.replace_log(env.env.log.clone())),
        config,
        ArchivePartition::P0,
    )
    .unwrap();
    let (queue, _) = JournalUploadQueue::new(
        handle,
        ArchivePartition::P0,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    Arc::new(tokio::sync::Mutex::new(queue))
}

async fn assert_staged_barrier_retained(mode: A5ArchiveMode) {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(dir.path()).await;
    let (documents, barrier, tasks) = open_with_staged_archive(&env, mode).await;
    let (mut documents, context, cut, expiration) = write_cut(&env, documents).await;
    assert!(barrier < cut.position);
    assert_eq!(
        publish_fold(&documents, &env)
            .await
            .current
            .applied_position,
        expiration.position
    );
    let owner = documents.owner();
    assert_eq!(owner.head().a5_archive_mode(), mode);
    publish_staged_catalog(&env, owner.head(), usize::MAX).await;
    let log = &env.env.log;
    let anchor = live_anchor(log);

    let result = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await;
    assert!(
        matches!(
            result,
            Err(DocError::Repl(ReplError::InvalidRequest(ref message)))
                if message.contains("staged A5 activation barrier")
        ),
        "{result:?}"
    );
    assert_eq!(live_anchor(log), anchor);
    assert_eq!(log.read(barrier, 1).await.unwrap().len(), 1);
    documents
        .put(&env, put_request("after-rejected-cut"))
        .await
        .unwrap();
    tasks.finish(documents).await;
}

pub(super) struct StagedArchiveTasks {
    queue: Arc<tokio::sync::Mutex<JournalUploadQueue>>,
    uploader: tokio::task::JoinHandle<Result<(), UploadError>>,
    collector: tokio::task::JoinHandle<()>,
}

impl StagedArchiveTasks {
    pub(super) async fn finish(self, documents: PartitionDocumentStore) {
        drop(documents);
        self.drain().await;
    }

    pub(super) async fn drain(self) {
        drop(self.queue);
        self.collector.await.unwrap();
        self.uploader.await.unwrap().unwrap();
    }
}

pub(super) async fn open_with_staged_archive(
    env: &ScopedJournalEnv<impl ObjectStore + 'static>,
    mode: A5ArchiveMode,
) -> (PartitionDocumentStore, LogPosition, StagedArchiveTasks) {
    let head = PartitionHead::initial(PARTITION, OWNER, [OWNER.into()].into(), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: head.owner.clone(),
        node_epoch: env.env.boot.get(),
        flush_tick: Duration::from_millis(25),
        max_in_flight: 1,
    };
    let flush_tick = config.flush_tick;
    let mut upload_env = env.env.replace_log(env.env.log.clone());
    // Drive archive flushes independently of the owner's retry window and A5 deadline.
    upload_env.clock = Arc::default();
    let upload_clock = upload_env.shared_clock();
    let upload_env = ScopedJournalEnv {
        env: upload_env,
        partition: env.partition,
    };
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::new(upload_env), config, ArchivePartition::P0)
            .unwrap();
    let (queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::P0,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let uploader = tokio::spawn(uploader.run_until(async move {
        let mut ticks = tokio::time::interval(flush_tick);
        loop {
            ticks.tick().await;
            upload_clock.advance(flush_tick);
        }
    }));
    let collector = tokio::spawn(async move { while receipts.next().await.unwrap().is_some() {} });
    let log = &env.env.log;
    let replica = Arc::new(ReplicaState::open(PARTITION, log).await.unwrap());
    let queue = Arc::new(tokio::sync::Mutex::new(queue));
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let (mut owner, late_queue) = if mode == A5ArchiveMode::Legacy {
        (owner, Some(Arc::clone(&queue)))
    } else {
        (
            owner.with_staged_archive(Arc::clone(&queue)).await.unwrap(),
            None,
        )
    };
    let barrier = owner.recover_and_activate(env).await.unwrap();
    let mut documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, env, DocStoreConfig::default())
            .await
            .unwrap();
    if let Some(queue) = late_queue {
        documents.attach_staged_archive(queue).await.unwrap();
    }
    (
        documents,
        barrier,
        StagedArchiveTasks {
            queue,
            uploader,
            collector,
        },
    )
}

pub(super) async fn publish_staged_catalog(
    env: &ScopedJournalEnv<impl ObjectStore + 'static>,
    head: &PartitionHead,
    slots: usize,
) {
    let store = env.primary_store();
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
    for _ in 0..slots {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            break;
        };
        catalog.record_verified(&segment).unwrap();
    }
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(store, head.generation, &draft)
        .await
        .unwrap()
        .unwrap();
}
