mod bootstrap;
mod proof_contention;
mod startup;

use strata_host::{TonicPeerTransport, TonicTransportConfig};
use strata_node::archive::{
    ArchivePartition, ArchiveProgress, ArchiveReader, ArchiveStep, CatalogBuilder, SegmentUploader,
    UploaderConfig, publish_catalog,
};
use strata_node::doc::DocumentVersion;
use strata_node::repl::{encode_stle, journal_frame_header};
use strata_substrate::LogReplayAnchor;

use crate::archive_runtime::{self, ArchiveSource, PreparedOwnerArchive};
use crate::grpc::ServerContext;
use crate::protected_takeover::TakeoverPolicy;
use crate::runtime::tests::staged_startup_config;
use crate::{ConfiguredLogDevice, ConfiguredObjectStore, ServerEnv};

use super::super::{
    Startup, claim_successor, installation_after_error, retry_staged_startup, with_install_fence,
};
use super::*;

#[tokio::test]
async fn archive_worker_starts_after_the_verified_cut_without_an_old_catalog() {
    let Recovered {
        _dir,
        ctx,
        store,
        cut,
        retained,
        ..
    } = recovered().await;
    let ctx = Arc::new(ctx);
    let head = store.owner().head().clone();
    *ctx.archive_source.write().await = ArchiveSource::new(&store);
    let worker = archive_runtime::spawn(&ctx).await.unwrap();
    let version = DocumentVersion {
        epoch: retained.epoch,
        position: retained.position,
    };
    ctx.archive_durability
        .wait_from(&ctx, version, tokio::time::Instant::now(), false)
        .await
        .unwrap();

    let mut reader = ArchiveReader::open(
        ctx.env.primary_store(),
        PARTITION,
        head.retention_class,
        OWNER,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
        panic!("first retained segment was not archived");
    };
    assert_eq!(segment.runs()[0].index().first_pos.0, cut.position.0 + 1);
    assert!(
        ctx.archive_durability
            .wait_from(
                &ctx,
                DocumentVersion {
                    epoch: cut.epoch,
                    position: cut.position
                },
                tokio::time::Instant::now(),
                false
            )
            .await
            .is_err()
    );
    let log = ctx.env.log_device().unwrap();
    let entry = log.read(retained.position, 1).await.unwrap().remove(0);
    log.reset(cut).await.unwrap();
    assert!(
        store
            .owner()
            .local_replica()
            .matches_cached_commit(head.epoch, &entry)
            .await
    );
    let status = ctx
        .archive_durability
        .wait_from(&ctx, version, tokio::time::Instant::now(), false)
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);
    ctx.trigger_shutdown();
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn archive_worker_rejects_a_recovered_cut_replaced_by_a_reset() {
    let Recovered {
        _dir,
        ctx,
        store,
        cut,
        ..
    } = recovered().await;
    let ctx = Arc::new(ctx);
    *ctx.archive_source.write().await = ArchiveSource::new(&store);
    ctx.env.log_device().unwrap().reset(cut).await.unwrap();
    assert!(archive_runtime::spawn(&ctx).await.is_none());
}

#[tokio::test]
async fn staged_attachment_rejects_a_reset_after_resume_preparation() {
    let Recovered {
        _dir: dir,
        mut ctx,
        store,
        cut,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
        .await
        .unwrap();
    ctx.archive_durability
        .record_degraded_commit(cut.position, tokio::time::Instant::now());
    ctx.env.log_device().unwrap().reset(cut).await.unwrap();
    let Err((error, _)) = ctx.install_recovered_store(store, archive).await else {
        panic!("owner store was installed after its journal was reset");
    };
    assert_eq!(
        error.to_string(),
        "staged A5 archive resume proof no longer matches the journal"
    );
    assert!(installation_after_error(&ctx, error, None).is_err());
    assert!(ctx.owner_store().await.is_none());
    assert!(!ctx.archive_durability.accepts_degraded_writes());
}

#[tokio::test]
async fn prepared_resume_waits_for_replica_resync_before_publishing_coverage() {
    let Recovered {
        _dir: dir,
        mut ctx,
        store,
        cut,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
        .await
        .unwrap();
    ctx.archive_durability
        .record_degraded_commit(cut.position, tokio::time::Instant::now());
    let log = ctx.env.log_device().unwrap();
    interrupt_after_recovery(log, &store).await;

    let mut attach = Box::pin(archive.attach(&ctx, &store));
    assert!(futures::poll!(&mut attach).is_pending());
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    let attached = tokio::time::timeout(Duration::from_secs(5), attach)
        .await
        .unwrap()
        .unwrap();
    let mut store = store;
    let source = attached.finish(&ctx, &mut store).await.unwrap();
    assert!(source.is_some());
    assert!(ctx.archive_durability.accepts_degraded_writes());
}

#[tokio::test]
async fn staged_attachment_fence_after_final_authority_check_reloads_the_head() {
    let Recovered {
        _dir: dir,
        mut ctx,
        mut store,
        cut,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
        .await
        .unwrap();
    let attempted = (
        store.owner().head().clone(),
        store.owner().head_token().clone(),
    );
    store
        .verify_recovered_authority(ctx.env.as_ref())
        .await
        .unwrap();
    ctx.archive_durability
        .record_degraded_commit(cut.position, tokio::time::Instant::now());
    let old_owner = PartitionOwner::new(
        ctx.node_id.clone(),
        attempted.0.clone(),
        attempted.1.clone(),
        Arc::clone(ctx.replica.as_ref().unwrap()),
    )
    .unwrap();
    let log = ctx.env.log_device().unwrap();
    let mut meta = log.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = Epoch(attempted.0.epoch.0 + 1);
    log.save_meta(&meta).await.unwrap();
    assert_eq!(
        store.owner().local_replica().promised_epoch().await,
        attempted.0.epoch
    );

    let Err(error) = archive.attach(&ctx, &store).await else {
        panic!("staged archive accepted the superseded plan");
    };
    assert!(matches!(
        error.downcast_ref::<ReplError>(),
        Some(ReplError::Fenced { promised_epoch }) if *promised_epoch == meta.promised_epoch
    ));
    claim_successor(&ctx, &old_owner).await;
    let Startup::WaitForArchive(pending) =
        installation_after_error(&ctx, with_install_fence(error, || attempted), None).unwrap()
    else {
        panic!("expected a fenced installation to reload the head");
    };
    let state = retry_staged_startup(&ctx, None, None, pending, || {
        load_head(ctx.env.primary_store(), PARTITION)
    })
    .await
    .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(!ctx.is_shutting_down());
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
    assert!(!ctx.archive_durability.accepts_degraded_writes());
}

#[tokio::test]
async fn receipt_proof_rejects_a_persisted_fence_awaiting_publication() {
    let Recovered {
        _dir,
        ctx,
        store,
        retained,
        ..
    } = recovered().await;
    let log = ctx.env.log_device().unwrap();
    let replica = store.owner().local_replica();
    let epoch = store.owner().head().epoch;
    let entry = log.read(retained.position, 1).await.unwrap().remove(0);
    assert!(
        replica
            .verify_committed_entry(log, epoch, &entry)
            .await
            .unwrap()
    );

    let published = log.load_meta().await.unwrap().unwrap();
    let successor = ReplicaMeta {
        promised_epoch: Epoch(epoch.0 + 1),
        ..published.clone()
    };
    log.save_meta(&successor).await.unwrap();
    // Model shared-journal readers between persistence and publication:
    // load_meta still sees the old promise while the combined guard is unavailable.
    let publishing = PendingPromisePublication { log, published };
    assert!(
        !replica
            .verify_committed_entry(&publishing, epoch, &entry)
            .await
            .unwrap()
    );
}

struct PendingPromisePublication<'a> {
    log: &'a ConfiguredLogDevice,
    published: ReplicaMeta,
}

impl LogDevice for PendingPromisePublication<'_> {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log.append(after, entries).await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.log.reset(base).await
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.log.read(from, max).await
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.log.trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.log.save_meta(meta).await
    }

    fn load_meta(&self) -> impl Future<Output = Result<Option<ReplicaMeta>, LogError>> + Send {
        std::future::ready(Ok(Some(self.published.clone())))
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        self.log.with_replay_anchor(inspect)
    }

    fn with_promised_replay_anchor(
        &self,
        _epoch: Epoch,
        _inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        Ok(None)
    }
}

fn enable_staged(ctx: &mut ServerContext, dir: &Path) {
    ctx.staged_a5 = TakeoverPolicy::configured(&staged_startup_config(dir))
        .unwrap()
        .map(|policy| policy.streams().clone());
}

async fn interrupt_after_recovery(log: &ConfiguredLogDevice, store: &PartitionDocumentStore) {
    let ConfiguredLogDevice::Shared(shared) = log else {
        panic!("expected shared journal");
    };
    interrupt_replica_append(shared, store.owner(), store.owner().head().epoch).await;
}

struct Recovered {
    _dir: tempfile::TempDir,
    ctx: ServerContext,
    store: PartitionDocumentStore,
    cut: LogPoint,
    retained: LogPoint,
    peer: Arc<TestPeer<MemoryLogDevice>>,
}

async fn recovered() -> Recovered {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    archive_prefix(&fixture).await;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen(dir.path()).await;
    let (cut, retained) = (fixture.cut, fixture.expiration);
    drop(fixture);
    let store =
        PartitionDocumentStore::open_recovered_from_base(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let peer = Arc::clone(&env.peer);
    let ctx = serving_context(env, &store);
    Recovered {
        _dir: dir,
        ctx,
        store,
        cut,
        retained,
        peer,
    }
}

fn serving_context(
    env: TestEnv<PartitionJournal>,
    store: &PartitionDocumentStore,
) -> ServerContext {
    archive_context(env, Arc::clone(store.owner().local_replica()))
}

fn archive_context(env: TestEnv<PartitionJournal>, replica: Arc<ReplicaState>) -> ServerContext {
    let mut server = ServerEnv::new(
        ConfiguredObjectStore::Memory(Arc::try_unwrap(env.store).ok().unwrap()),
        Some(ConfiguredLogDevice::Shared(env.log)),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    );
    server.set_local_identity(env.node.into(), env.boot);
    ServerContext::new(
        OWNER.into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        PARTITION.into(),
        "default".into(),
        "default".into(),
        Arc::new(server),
        Some(replica),
    )
}

async fn archive_prefix(fixture: &Fixture) {
    let (head, _) = load_head(fixture.env.primary_store(), PARTITION)
        .await
        .unwrap();
    let history = &head.owner_history[&fixture.cut.epoch.0];
    let config = UploaderConfig {
        generation: head.generation,
        retention_class: head.retention_class,
        node_id: OWNER.into(),
        node_epoch: history.node_epoch,
        flush_tick: Duration::from_millis(100),
        max_in_flight: 1,
    };
    let env = Arc::new(fixture.env.replace_log(MemoryLogDevice::default()));
    let (handle, uploader) =
        SegmentUploader::new_for_partition(env, config, ArchivePartition::P0).unwrap();
    let entries = fixture
        .env
        .log
        .read(
            LogPosition(1),
            usize::try_from(fixture.cut.position.0).unwrap(),
        )
        .await
        .unwrap();
    let mut previous = Epoch(0);
    for entry in entries {
        let header = journal_frame_header(&entry, 0, previous).unwrap();
        handle
            .try_queue(
                fixture.cut.epoch,
                encode_stle(&header, &entry.payload).unwrap(),
            )
            .unwrap();
        previous = entry.epoch;
    }
    drop(handle);
    uploader.run().await.unwrap();
}

async fn catalog_stream(store: &impl ObjectStore, head: &PartitionHead, boot: u64) {
    let mut reader = ArchiveReader::open(store, PARTITION, head.retention_class, OWNER, boot)
        .await
        .unwrap();
    let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
        panic!("expected the archive through the local cut");
    };
    let mut catalog = CatalogBuilder::new(head.generation, OWNER, boot, 0).unwrap();
    catalog.record_verified(&segment).unwrap();
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(store, head.generation, &draft)
        .await
        .unwrap()
        .unwrap();
}
