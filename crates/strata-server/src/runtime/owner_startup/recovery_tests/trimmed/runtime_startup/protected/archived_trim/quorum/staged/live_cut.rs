use strata_node::archive::CheckpointRetentionPolicy;
use strata_node::coord::{RetentionClass, reserve_boot_incarnation};
use strata_substrate::LogError;

use crate::runtime::TakeoverPolicy;
use crate::runtime::journal_reclaim::{ProofEnv, ReclaimEnv, reclaim_one, reserve_filesystem};

use super::*;

#[tokio::test(start_paused = true)]
async fn owner_keeps_staging_after_a_verified_live_cut_covers_its_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(dir.path()).await;
    let (documents, barrier, tasks) = open_with_staged_archive(&env, A5ArchiveMode::Staged).await;
    let (mut documents, context, cut, expiration) = write_cut(&env, documents).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let head = owner.head().clone();
    let mut captured = owner.capture_live_journal_cut_owner();
    publish_staged_catalog(&env, &head, usize::MAX).await;
    let log = &env.env.log;
    let anchor = live_anchor(log);
    let retention = CheckpointRetentionPolicy::new([head.retention_class].into(), BTreeMap::new());
    let context = context
        .capture_staged_archived_cut(&mut captured, &env, &env, &retention)
        .await
        .unwrap()
        .into_live_context(&captured, &anchor)
        .unwrap();

    assert!(captured.matches(documents.owner()));
    reclaim_first_cut(log, &context, expiration).await;
    assert!(barrier <= cut.position);
    assert_eq!(live_anchor(log).base.point, cut);
    assert_eq!(
        log.read(barrier, 1).await.unwrap()[0].position,
        expiration.position
    );
    let after = put_point(
        documents
            .put(&env, put_request("after-reclaimed-staged-barrier"))
            .await
            .unwrap()
            .version,
    );
    assert_eq!(after.epoch, head.epoch);
    assert_eq!(after.position, LogPosition(expiration.position.0 + 1));
    assert_eq!(
        documents.owner().head().owner_node_epoch,
        head.owner_node_epoch
    );
    assert_eq!(documents.owner().commit_index(), after.position);
    assert!(!captured.matches(documents.owner()));
    tasks.finish(documents).await;
}

#[tokio::test(start_paused = true)]
async fn a_live_staged_cut_requires_the_protected_copy_of_its_current_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(dir.path()).await;
    let (documents, _, tasks) = open_with_staged_archive(&env, A5ArchiveMode::Staged).await;
    let (documents, context, _, _) = write_cut(&env, documents).await;
    publish_fold(&documents, &env).await;
    let head = documents.owner().head();
    let mut owner = documents.owner().capture_journal_cut_owner();
    publish_staged_catalog(&env, head, usize::MAX).await;
    let initial = live_anchor(&env.env.log);
    let unprotected =
        CheckpointRetentionPolicy::new([RetentionClass::Archive].into(), BTreeMap::new());
    assert!(matches!(
        context
            .clone()
            .capture_staged_archived_cut(&mut owner, &env, &env, &unprotected)
            .await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::Invalid(_)))
    ));
    let retention = CheckpointRetentionPolicy::new([head.retention_class].into(), BTreeMap::new());
    env.primary_store()
        .delete(&staged_barrier_slot(head))
        .await
        .unwrap();
    assert!(matches!(
        context
            .capture_staged_archived_cut(&mut owner, &env, &env, &retention)
            .await,
        Err(DocError::ReclaimedReplay(
            ReclaimedReplayError::TrimArchive(_)
        ))
    ));
    assert_eq!(live_anchor(&env.env.log), initial);
    tasks.finish(documents).await;
}

struct FilesystemStagedCut {
    env: Arc<ScopedJournalEnv<FilesystemObjectStore>>,
    documents: PartitionDocumentStore,
    tasks: StagedArchiveTasks,
    policy: TakeoverPolicy,
    cut: LogPoint,
    barrier: LogPosition,
}

impl FilesystemStagedCut {
    async fn prepare(dir: &Path) -> Self {
        let store = FilesystemObjectStore::open(dir.join("store")).unwrap();
        let log = open_quorum_journal(&journal_path(dir, OWNER));
        let mut env = TestEnv::new(log).await.with_store(store);
        env.boot = reserve_boot_incarnation(env.primary_store(), OWNER, env.clock().wall())
            .await
            .unwrap();
        let env = Arc::new(ScopedJournalEnv {
            env,
            partition: PARTITION,
        });
        let (documents, barrier, tasks) =
            open_with_staged_archive(env.as_ref(), A5ArchiveMode::Staged).await;
        let (documents, _, cut, _) = write_cut(env.as_ref(), documents).await;
        publish_fold(&documents, env.as_ref()).await;
        publish_staged_catalog(env.as_ref(), documents.owner().head(), usize::MAX).await;
        let policy = TakeoverPolicy::configured(&staged_config(dir))
            .unwrap()
            .unwrap();
        Self {
            env,
            documents,
            tasks,
            policy,
            cut,
            barrier,
        }
    }

    async fn reclaim(
        &self,
        allow_staged_barrier: bool,
        replacement: Option<(&FilesystemObjectStore, &ObjectPath)>,
    ) -> anyhow::Result<Option<NonZeroU64>> {
        let env = self.env.as_ref();
        let primary = env.primary_store();
        let proof = ProofEnv::new(Arc::clone(&self.env));
        let proof = &proof;
        let owner = self.documents.owner().capture_live_journal_cut_owner();
        let fold = self.documents.capture_fold().unwrap();
        let (_shutdown, cancel) = tokio::sync::watch::channel(false);
        Box::pin(reclaim_one(
            ReclaimEnv {
                env,
                proof: Some(proof),
                allow_staged_barrier,
            },
            &env.env.log,
            &owner,
            &fold,
            Some(&self.policy),
            cancel,
            |bound_owner, _| async move {
                assert!(bound_owner.matches(self.documents.owner()));
                if let Some((writer, path)) = replacement {
                    let original = writer.get(path, None).await.unwrap();
                    writer
                        .put(path, original.bytes, PutMode::Update(original.token))
                        .await
                        .unwrap();
                }
                let evidence = proof
                    .take_evidence()
                    .map_err(|error| LogError::Io(error.to_string()))?;
                reserve_filesystem(primary, env, &bound_owner, evidence)
                    .await
                    .map(Some)
            },
        ))
        .await
    }
}

#[tokio::test]
async fn filesystem_worker_reclaims_the_current_staged_barrier_and_the_owner_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = FilesystemStagedCut::prepare(dir.path()).await;
    let head = fixture.documents.owner().head().clone();
    let store = fixture.env.primary_store().clone();
    let log = &fixture.env.env.log;
    assert_eq!(fixture.reclaim(false, None).await.unwrap(), None);
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    assert!(fixture.reclaim(true, None).await.unwrap().is_some());
    assert_eq!(live_anchor(log).base.point, fixture.cut);
    assert!(log.read(fixture.barrier, 1).await.unwrap()[0].position > fixture.barrier);

    let previous = fixture.documents.owner();
    let replica = Arc::clone(previous.local_replica());
    assert_eq!(replica.replay_base().await, LogPoint::default());
    let committed = previous.commit_index();
    let owner =
        PartitionOwner::new(OWNER, head.clone(), previous.head_token().clone(), replica).unwrap();
    drop(fixture.documents);
    assert_eq!(owner.commit_index(), LogPosition(0));
    let env = fixture.env.as_ref();
    let mut owner = owner
        .with_startup_archive(env, Arc::clone(&fixture.tasks.queue), false)
        .await
        .unwrap();
    assert_eq!(owner.local_replica().replay_base().await, fixture.cut);
    assert_eq!(owner.recover_and_activate(env).await.unwrap(), committed);
    let mut documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, env, DocStoreConfig::default())
            .await
            .unwrap();
    let key = put_request("continued-after-filesystem-staged-trim");
    let after = put_point(documents.put(env, key.clone()).await.unwrap().version);
    assert_eq!(after.epoch, head.epoch);
    assert_eq!(after.position, LogPosition(committed.0 + 1));
    fixture.tasks.finish(documents).await;
    drop(fixture.env);

    let restarted = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let recovered = assert_recovers_with_replay_base(&restarted, &store, &head, fixture.cut).await;
    assert_eq!(recovered.a5_archive_mode(), A5ArchiveMode::Staged);
    let documents = restarted.context().owner_store().await.unwrap();
    let document = documents
        .lock()
        .await
        .get(restarted.env().as_ref(), &key.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(document.version), after);
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn filesystem_worker_rejects_a_staged_barrier_version_changed_after_proof() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = FilesystemStagedCut::prepare(dir.path()).await;
    let path = staged_barrier_slot(fixture.documents.owner().head());
    let writer = FilesystemObjectStore::open(dir.path().join("store")).unwrap();
    let log = &fixture.env.env.log;
    let initial = live_anchor(log);
    let failure = fixture
        .reclaim(true, Some((&writer, &path)))
        .await
        .unwrap_err();
    let expected = StoreError::Precondition(path).to_string();
    assert!(
        matches!(failure.downcast_ref::<LogError>(), Some(LogError::Io(message)) if message.contains(&expected)),
        "{failure:#}"
    );
    assert_eq!(live_anchor(log), initial);
    assert!(fixture.reclaim(true, None).await.unwrap().is_some());
    assert_eq!(live_anchor(log).base.point, fixture.cut);
    fixture.tasks.finish(fixture.documents).await;
}
