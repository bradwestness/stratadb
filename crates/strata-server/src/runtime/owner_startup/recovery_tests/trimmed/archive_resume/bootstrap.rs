use strata_node::archive::{ArchiveProgress, CatalogBuilder, publish_catalog};
use strata_node::coord::{ArchiveFenceRef, HeadCasOutcome, cas_update_head, head_path};
use strata_node::doc::ReclaimedJournalStartup;
use strata_substrate::{SharedPrimaryStore, VersionToken};

use crate::config::ProtectedArchiveConfig;
use crate::protected_takeover::{self, TakeoverPolicy};
use crate::runtime::owner_startup::activate_starting_owner;
use crate::runtime::partition_startup::recover_reclaimed_partition;

use super::super::fixture::{PausedReadbackStore, ServerEnvWithStore};
use super::*;

#[tokio::test]
async fn reclaimed_bootstrap_uses_the_cut_without_a_catalog() {
    let mut startup = prepared(false).await;
    let cut = startup.anchor.base.point;
    assert_eq!(startup.prepare().await.unwrap(), Some(cut));
}

#[tokio::test]
async fn reclaimed_bootstrap_resumes_the_cataloged_suffix_of_the_outgoing_owner() {
    let mut startup = prepared(true).await;
    let barrier = startup.barrier;
    startup.record_barrier_commit();
    assert_eq!(startup.prepare().await.unwrap(), Some(barrier));
    assert!(!startup.ctx.archive_durability.accepts_degraded_writes());
    assert_eq!(
        load_head(startup.ctx.env.primary_store(), PARTITION)
            .await
            .unwrap(),
        (startup.head, startup.token)
    );
}

#[tokio::test]
async fn reclaimed_bootstrap_rejects_a_same_point_reset() {
    let mut startup = prepared(true).await;
    let log = startup.ctx.env.log_device().unwrap();
    log.reset(startup.anchor.base.point).await.unwrap();

    let Err(error) = startup.prepare().await else {
        panic!("a reset journal unexpectedly accepted startup archive coverage");
    };
    assert!(
        error
            .to_string()
            .contains("startup archive proof no longer matches")
    );
    assert!(startup.ctx.bootstrap_archive.is_none());
}

#[tokio::test]
async fn reclaimed_bootstrap_requires_the_verified_cut() {
    let mut startup = prepared(false).await;
    let mut record = (startup.head, startup.token);
    let Err(error) =
        archive_runtime::prepare_bootstrap(&mut startup.ctx, Some(&mut record), None).await
    else {
        panic!("reclaimed bootstrap accepted an unverified resume point");
    };
    assert!(
        error
            .to_string()
            .contains("verified coverage through the reclaimed journal cut")
    );
    assert!(startup.ctx.bootstrap_archive.is_none());
}

#[tokio::test]
async fn reclaimed_bootstrap_accepts_a_verified_passive_replica_before_publishing_coverage() {
    let mut startup = prepared(true).await;
    startup.record_barrier_commit();
    let successor = startup.publish_successor().await;
    assert_eq!(startup.prepare().await.unwrap(), None);
    assert_eq!(startup.head, successor);
    let record = startup.record();
    assert_passive_without_bootstrap(startup, record).await;
}

#[tokio::test]
async fn reclaimed_bootstrap_recovers_a_passive_replica_when_readback_observes_a_successor() {
    Box::pin(assert_successor_during_readback(1)).await;
}

#[tokio::test]
async fn reclaimed_bootstrap_retires_when_activation_observes_a_successor() {
    Box::pin(assert_successor_during_readback(2)).await;
}

#[tokio::test]
async fn reclaimed_activation_retry_rejects_legacy_only_passive_commit_evidence() {
    let fixture = Fixture::legacy_a5().await;
    let expiration = fixture.expiration;
    archive_prefix(&fixture).await;
    let mut startup = reopen_startup(fixture).await;
    let cut = startup.anchor.base.point;
    assert!(startup.barrier.position < cut.position);
    let replica = startup.ctx.replica.as_ref().unwrap();
    assert_eq!(replica.commit_index().await, expiration.position);
    let mut record = startup.record();
    let _worker = archive_runtime::prepare_bootstrap(
        &mut startup.ctx,
        Some(&mut record),
        Some(&startup.anchor),
    )
    .await
    .unwrap()
    .unwrap();
    startup.publish_successor().await;
    let Err(error) = retry_superseded_activation(&startup.ctx, record).await else {
        panic!("activation retry accepted owner-only evidence for passive startup");
    };
    assert!(
        matches!(error.downcast_ref::<DocError>(), Some(DocError::ReclaimedReplay(ReclaimedReplayError::StartupCommitProof(point))) if *point == expiration),
        "unexpected retry error: {error:#}"
    );
}

#[tokio::test]
async fn reclaimed_preflight_retries_as_passive_after_peer_takeover() {
    let startup = prepared(false).await;
    let config = staged_startup_config(startup.dir.path());
    let policy = policy(&startup.head);
    let env = pause_proof_installation(&startup);
    let replica = ReplicaState::open(PARTITION, env.log_device().unwrap())
        .await
        .unwrap();
    let mut recover = Box::pin(recover_reclaimed_partition(
        &env,
        OWNER,
        &config.network,
        &replica,
        Some(policy.streams()),
    ));
    tokio::select! {
        biased;
        _ = &mut recover => panic!("preflight finished before proof installation"),
        () = env.store.captured.notified() => {}
    }
    let successor = publish_successor(env.primary_store(), &startup.head, &startup.token).await;
    env.store.resume.notify_one();

    let ((head, _), anchor) = recover.await.unwrap();
    assert_eq!(head, successor);
    assert_eq!(anchor, startup.anchor);
    assert_eq!(replica.commit_index().await, startup.barrier.position);
}

#[tokio::test]
async fn reclaimed_bootstrap_rebuilds_passive_proof_when_successor_activates() {
    let startup = prepared(false).await;
    let env = pause_proof_installation(&startup);
    let store = env.primary_store();
    let successor = publish_successor(store, &startup.head, &startup.token).await;
    let (_, token) = load_head(store, PARTITION).await.unwrap();
    let activated = successor
        .next_activate_at(
            successor.write_nonce.wrapping_add(1),
            Some(LogPosition(startup.barrier.position.0 + 1)),
        )
        .unwrap();
    let replica = ReplicaState::open(PARTITION, env.log_device().unwrap())
        .await
        .unwrap();
    let mut recover = Box::pin(archive_runtime::recover_passive_replica(
        &env,
        &replica,
        OWNER,
        ReplError::Fenced {
            promised_epoch: successor.epoch,
        }
        .into(),
    ));
    tokio::select! {
        biased;
        _ = &mut recover => panic!("passive recovery finished before proof installation"),
        () = env.store.captured.notified() => {}
    }
    assert!(matches!(
        cas_update_head(store, &token, &activated).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    env.store.resume.notify_one();

    assert_eq!(recover.await.unwrap().0, activated);
    assert_eq!(replica.commit_index().await, startup.barrier.position);
}

fn pause_proof_installation(
    startup: &StartupArchive,
) -> ServerEnvWithStore<PausedReadbackStore<ConfiguredObjectStore>> {
    ServerEnvWithStore {
        env: Arc::clone(&startup.ctx.env),
        store: Arc::new(PausedReadbackStore::new(
            startup.ctx.env.shared_primary_store(),
            head_path(PARTITION).unwrap(),
            2,
        )),
    }
}

async fn assert_successor_during_readback(read_number: usize) {
    let mut startup = prepared(true).await;
    startup.record_barrier_commit();
    let readback = PausedReadbackStore::new(
        startup.ctx.env.shared_primary_store(),
        head_path(PARTITION).unwrap(),
        read_number,
    );
    let mut record = startup.record();
    let mut prepare = Box::pin(archive_runtime::prepare_bootstrap_with_readback(
        &mut startup.ctx,
        Some(&mut record),
        Some(&startup.anchor),
        &readback,
    ));
    tokio::select! {
        biased;
        _ = &mut prepare => panic!("bootstrap finished before the head response was paused"),
        () = readback.captured.notified() => {}
    }
    let successor = publish_successor(&readback, &startup.head, &startup.token).await;
    readback.resume.notify_one();

    let result = prepare.await.unwrap();
    if read_number == 1 {
        assert!(result.is_none());
        assert_eq!(record.0, successor);
        assert_passive_without_bootstrap(startup, record).await;
    } else {
        let worker = result.unwrap();
        assert_superseded_bootstrap_retires(startup, |ctx| worker.spawn(ctx)).await;
    }
}

async fn assert_passive_without_bootstrap(
    startup: StartupArchive,
    record: (PartitionHead, VersionToken),
) {
    let ctx = Arc::new(startup.ctx);
    assert!(ctx.bootstrap_archive.is_none());
    assert_eq!(
        load_head(ctx.env.primary_store(), PARTITION).await.unwrap(),
        record
    );
    assert!(matches!(
        activate_starting_owner(&ctx, Some(record), None, None)
            .await
            .unwrap(),
        Startup::Ready
    ));
    assert!(ctx.owner_store().await.is_none());
    let replica = ctx.replica.as_ref().unwrap();
    assert_eq!(replica.commit_index().await, startup.barrier.position);
    assert_passive_with_reclaimed_archive(&ctx, policy(&startup.head)).await;
}

async fn assert_superseded_bootstrap_retires(
    startup: StartupArchive,
    worker: impl FnOnce(&Arc<ServerContext>) -> tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    assert_eq!(startup.queued().await, startup.barrier);
    assert!(!startup.ctx.archive_durability.accepts_degraded_writes());
    let ctx = Arc::new(startup.ctx);
    let worker = worker(&ctx);
    let state = retry_superseded_activation(&ctx, (startup.head.clone(), startup.token))
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(ctx.owner_store().await.is_none());
    assert!(
        ctx.bootstrap_archive
            .as_ref()
            .unwrap()
            .queue(&startup.head)
            .is_err()
    );
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_passive_with_reclaimed_archive(&ctx, policy(&startup.head)).await;
}

async fn retry_superseded_activation(
    ctx: &ServerContext,
    record: (PartitionHead, VersionToken),
) -> anyhow::Result<Option<Startup>> {
    let Startup::WaitForArchive(pending) =
        activate_starting_owner(ctx, Some(record), None, None).await?
    else {
        panic!("expected the superseded startup to be fenced");
    };
    retry_staged_startup(ctx, None, None, pending, || {
        load_head(ctx.env.primary_store(), PARTITION)
    })
    .await
}

fn policy(head: &PartitionHead) -> TakeoverPolicy {
    TakeoverPolicy::try_from(&ProtectedArchiveConfig {
        generation: NonZeroU64::new(head.generation).unwrap(),
        retention_classes: [head.retention_class].into(),
        historical: Vec::new(),
    })
    .unwrap()
}

async fn assert_passive_with_reclaimed_archive(ctx: &Arc<ServerContext>, policy: TakeoverPolicy) {
    tokio::time::timeout(
        Duration::from_secs(5),
        protected_takeover::run_until_owner(ctx, policy, None),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!ctx.is_shutting_down());
    assert!(!ctx.archive_durability.accepts_degraded_writes());
}

async fn publish_successor(
    store: &impl ObjectStore,
    head: &PartitionHead,
    token: &VersionToken,
) -> PartitionHead {
    let fence = ArchiveFenceRef {
        survivor_node: OWNER.into(),
        next_seq: 2,
    };
    let successor = head
        .next_takeover(PEER, head.write_nonce.wrapping_add(1), Some(fence))
        .unwrap();
    assert!(matches!(
        cas_update_head(store, token, &successor).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    successor
}

struct StartupArchive {
    dir: tempfile::TempDir,
    ctx: ServerContext,
    head: PartitionHead,
    token: VersionToken,
    anchor: LogReplayAnchor,
    barrier: LogPoint,
}

impl StartupArchive {
    fn record(&self) -> (PartitionHead, VersionToken) {
        (self.head.clone(), self.token.clone())
    }

    fn record_barrier_commit(&self) {
        self.ctx
            .archive_durability
            .record_degraded_commit(self.barrier.position, tokio::time::Instant::now());
    }

    async fn publish_successor(&self) -> PartitionHead {
        let store = self.ctx.env.primary_store();
        publish_successor(store, &self.head, &self.token).await
    }

    async fn prepare(&mut self) -> anyhow::Result<Option<LogPoint>> {
        let mut record = self.record();
        let worker = archive_runtime::prepare_bootstrap(
            &mut self.ctx,
            Some(&mut record),
            Some(&self.anchor),
        )
        .await?;
        (self.head, self.token) = record;
        if worker.is_some() {
            Ok(Some(self.queued().await))
        } else {
            Ok(None)
        }
    }

    async fn queued(&self) -> LogPoint {
        let queue = self
            .ctx
            .bootstrap_archive
            .as_ref()
            .unwrap()
            .queue(&self.head)
            .unwrap();
        queue.lock().await.queued()
    }
}

async fn prepared(catalog_outgoing: bool) -> StartupArchive {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    archive_prefix(&fixture).await;
    let store = fixture.env.primary_store();
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let shrunk = head
        .next_shrink_degraded(OWNER, head.write_nonce.wrapping_add(1))
        .unwrap();
    assert!(matches!(
        cas_update_head(store, &token, &shrunk).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let owner = activate(&fixture.env).await;
    if catalog_outgoing {
        catalog_retained_suffix(&fixture, owner.head()).await;
    }
    drop(owner);
    reopen_startup(fixture).await
}

async fn reopen_startup(fixture: Fixture) -> StartupArchive {
    let dir = tempfile::tempdir().unwrap();
    let mut env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    drop(fixture);
    env.boot = env.boot.checked_add(1).unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut ctx = archive_context(env, Arc::clone(&replica));
    enable_staged(&mut ctx, dir.path());
    let proof = ReclaimedJournalStartup::prepare_for_node(ctx.env.as_ref(), &replica, OWNER)
        .await
        .unwrap()
        .unwrap();
    let anchor = proof.replay_anchor().clone();
    let (head, token) = proof
        .install_for_owner(ctx.env.as_ref(), &replica)
        .await
        .unwrap();
    let barrier = LogPoint {
        epoch: head.epoch,
        position: head.owner_history[&head.epoch.0].first_position.unwrap(),
    };
    StartupArchive {
        dir,
        ctx,
        head,
        token,
        anchor,
        barrier,
    }
}

async fn catalog_retained_suffix(fixture: &Fixture, head: &PartitionHead) {
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: OWNER.into(),
        node_epoch: head.owner_node_epoch,
        flush_tick: Duration::from_millis(100),
        max_in_flight: 1,
    };
    let env = Arc::new(fixture.env.replace_log(MemoryLogDevice::default()));
    let (handle, uploader) =
        SegmentUploader::new_for_partition(env, config, ArchivePartition::P0).unwrap();
    let entries = fixture
        .env
        .log
        .read(LogPosition(fixture.cut.position.0 + 1), 10)
        .await
        .unwrap();
    let mut previous = fixture.cut.epoch;
    for entry in entries {
        let header = journal_frame_header(&entry, 0, previous).unwrap();
        handle
            .try_queue(head.epoch, encode_stle(&header, &entry.payload).unwrap())
            .unwrap();
        previous = entry.epoch;
    }
    drop(handle);
    uploader.run().await.unwrap();

    let store = fixture.env.primary_store();
    let mut reader = ArchiveReader::open(
        store,
        PARTITION,
        head.retention_class,
        OWNER,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
        panic!("outgoing archive suffix did not land");
    };
    let mut catalog =
        CatalogBuilder::new(head.generation, OWNER, head.owner_node_epoch, 0).unwrap();
    catalog.record_verified(&segment).unwrap();
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(store, head.generation, &draft)
        .await
        .unwrap()
        .unwrap();
}
