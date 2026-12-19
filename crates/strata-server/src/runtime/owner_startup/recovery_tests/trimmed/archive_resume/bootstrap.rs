use strata_node::archive::{ArchiveProgress, CatalogBuilder, publish_catalog};
use strata_node::coord::{ArchiveFenceRef, HeadCasOutcome, cas_update_head, head_path};
use strata_node::doc::ReclaimedJournalStartup;
use strata_substrate::{SharedPrimaryStore, VersionToken};

use crate::runtime::owner_startup::activate_starting_owner;

use super::super::fixture::PausedReadbackStore;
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
    startup
        .ctx
        .archive_durability
        .record_degraded_commit(barrier.position, tokio::time::Instant::now());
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
    let Err(error) =
        archive_runtime::prepare_bootstrap(&mut startup.ctx, Some(&startup.head), None).await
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
async fn reclaimed_bootstrap_rechecks_the_head_before_publishing_coverage() {
    let mut startup = prepared(true).await;
    publish_successor(
        startup.ctx.env.primary_store(),
        &startup.head,
        &startup.token,
    )
    .await;
    let Err(error) = startup.prepare().await else {
        panic!("a successor head unexpectedly accepted startup archive coverage");
    };
    assert!(matches!(
        error.downcast_ref::<ReplError>(),
        Some(ReplError::Fenced { .. })
    ));
    assert!(startup.ctx.bootstrap_archive.is_none());
}

#[tokio::test]
async fn reclaimed_bootstrap_rejects_a_successor_during_head_readback() {
    assert_successor_during_readback(1).await;
}

#[tokio::test]
async fn reclaimed_bootstrap_rejects_a_successor_during_final_head_readback() {
    assert_successor_during_readback(2).await;
}

async fn assert_successor_during_readback(read_number: usize) {
    let mut startup = prepared(true).await;
    startup
        .ctx
        .archive_durability
        .record_degraded_commit(startup.barrier.position, tokio::time::Instant::now());
    let readback = PausedReadbackStore::new(
        startup.ctx.env.shared_primary_store(),
        head_path(PARTITION).unwrap(),
        read_number,
    );
    let mut prepare = Box::pin(archive_runtime::prepare_bootstrap_with_readback(
        &mut startup.ctx,
        Some(&startup.head),
        Some((&startup.anchor, &startup.token)),
        &readback,
    ));
    tokio::select! {
        biased;
        _ = &mut prepare => panic!("bootstrap finished before the head response was paused"),
        () = readback.captured.notified() => {}
    }
    let successor = publish_successor(&readback, &startup.head, &startup.token).await;
    readback.resume.notify_one();

    let result = prepare.await;
    if read_number == 1 {
        let Err(error) = result else {
            panic!("the second readback failed to detect the successor");
        };
        assert!(matches!(
            error.downcast_ref::<ReplError>(),
            Some(ReplError::Fenced { promised_epoch }) if *promised_epoch == successor.epoch
        ));
        assert!(startup.ctx.bootstrap_archive.is_none());
    } else {
        let worker = result.unwrap().unwrap();
        assert_eq!(startup.queued().await, startup.barrier);
        assert!(!startup.ctx.archive_durability.accepts_degraded_writes());
        let state = activate_starting_owner(
            &startup.ctx,
            Some((startup.head.clone(), startup.token.clone())),
            None,
            None,
        )
        .await
        .unwrap();
        let Startup::WaitForArchive(pending) = state else {
            panic!("expected the superseded startup to be fenced");
        };
        let load = || load_head(startup.ctx.env.primary_store(), PARTITION);
        let state = retry_staged_startup(&startup.ctx, None, None, pending, load)
            .await
            .unwrap();
        assert!(matches!(state, Some(Startup::Ready)));
        assert!(startup.ctx.owner_store().await.is_none());
        assert!(
            startup
                .ctx
                .bootstrap_archive
                .as_ref()
                .unwrap()
                .queue(&startup.head)
                .is_err()
        );
        drop(worker);
    }
    assert!(!startup.ctx.archive_durability.accepts_degraded_writes());
}

async fn publish_successor(
    store: &impl ObjectStore,
    head: &PartitionHead,
    token: &VersionToken,
) -> PartitionHead {
    let successor = head
        .next_takeover(
            PEER,
            head.write_nonce.wrapping_add(1),
            Some(ArchiveFenceRef {
                survivor_node: OWNER.into(),
                next_seq: 2,
            }),
        )
        .unwrap();
    assert!(matches!(
        cas_update_head(store, token, &successor).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    successor
}

struct StartupArchive {
    _dir: tempfile::TempDir,
    ctx: ServerContext,
    head: PartitionHead,
    token: VersionToken,
    anchor: LogReplayAnchor,
    barrier: LogPoint,
}

impl StartupArchive {
    async fn prepare(&mut self) -> anyhow::Result<Option<LogPoint>> {
        let worker = archive_runtime::prepare_bootstrap(
            &mut self.ctx,
            Some(&self.head),
            Some((&self.anchor, &self.token)),
        )
        .await?;
        let queued = if worker.is_some() {
            Some(self.queued().await)
        } else {
            None
        };
        Ok(queued)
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
    let head = owner.head().clone();
    let token = owner.head_token().clone();
    let barrier = LogPoint {
        epoch: head.epoch,
        position: head.owner_history[&head.epoch.0].first_position.unwrap(),
    };
    if catalog_outgoing {
        catalog_retained_suffix(&fixture, &head).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    drop(fixture);
    env.boot = NonZeroU64::new(head.owner_node_epoch.checked_add(1).unwrap()).unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut ctx = archive_context(env, Arc::clone(&replica));
    enable_staged(&mut ctx, dir.path());
    let proof = ReclaimedJournalStartup::prepare(ctx.env.as_ref(), &replica)
        .await
        .unwrap()
        .unwrap();
    let anchor = proof.replay_anchor().clone();
    assert_eq!(
        proof.install(ctx.env.as_ref(), &replica).await.unwrap(),
        (head.clone(), token.clone())
    );
    StartupArchive {
        _dir: dir,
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
