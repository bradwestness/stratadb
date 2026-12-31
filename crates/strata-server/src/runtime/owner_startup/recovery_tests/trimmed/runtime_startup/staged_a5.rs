use strata_node::coord::{A5ArchiveMode, ArchiveFenceRef, RetentionClass};
use strata_node::repl::degraded_segment_path;
use strata_substrate::Clock;

use crate::config::ProtectedArchiveConfig;
use crate::grpc::ServerContext;
use crate::runtime::owner_startup::{
    Activation, StagedRetry, Startup, attach_bootstrap, finish_activation, retry_staged_startup,
    try_activate,
};
use crate::runtime::{StartupPartition, TakeoverPolicy, archive_runtime, boot_node};

use super::*;

#[path = "staged_a5/activation.rs"]
mod activation;

#[tokio::test]
async fn staged_a5_owner_restarts_twice_after_reclaiming_its_original_barrier() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let (before, _) = load_head(&store, PARTITION).await.unwrap();
    let first = before.owner_history[&before.epoch.0]
        .first_position
        .unwrap();
    assert!(first < fixture.cut.position);
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let owner = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let head = assert_staged_owner(&store, &owner, &fixture, before.epoch).await;
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let key = v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::StringValue(
                "after-staged-start".into(),
            )),
        }],
    };
    let keyspace = v1::KeyspaceRef {
        namespace: "default".into(),
        keyspace: "default".into(),
    };
    let written = client
        .put(v1::PutRequest {
            keyspace: Some(keyspace.clone()),
            key: Some(key.clone()),
            json: Bytes::from_static(br#"{"value":42}"#),
            ..v1::PutRequest::default()
        })
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    owner.shutdown().await.unwrap();

    let next = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let restarted = assert_staged_owner(&store, &next, &fixture, head.epoch).await;
    let next_barrier = restarted.owner_history[&restarted.epoch.0]
        .first_position
        .unwrap();
    assert_eq!(next_barrier, LogPosition(written.position + 1));
    let document = StrataDataClient::connect(next.endpoint_uri())
        .await
        .unwrap()
        .get(v1::GetRequest {
            keyspace: Some(keyspace),
            key: Some(key),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner()
        .document
        .unwrap();
    assert_eq!(document.version, Some(written));
    next.shutdown().await.unwrap();
}

#[tokio::test]
async fn staged_a5_owner_restarts_after_the_pending_head_precedes_the_local_promise() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let (before, token) = load_head(&store, PARTITION).await.unwrap();
    let fence = ArchiveFenceRef {
        survivor_node: OWNER.into(),
        next_seq: fixture.expiration.position.0 + 1,
    };
    let pending = before.next_takeover(OWNER, 123, Some(fence)).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let path = journal_path(dir.path(), OWNER);
    fixture.reclaim_bound_journal(&path).await;
    let meta = NodeJournal::open(&path, SEGMENT_LIMIT)
        .unwrap()
        .load_replica_meta(0)
        .unwrap()
        .unwrap();
    assert_eq!(meta.promised_epoch, before.epoch);
    assert!(meta.promised_epoch < pending.epoch);

    let owner = RunningNode::start(staged_config(dir.path())).await.unwrap();
    assert_staged_owner(&store, &owner, &fixture, pending.epoch).await;
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_staged_node_restarts_as_a_passive_replica_under_a_peer_head() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let owner = RunningNode::start(staged_config(dir.path())).await.unwrap();
    owner.shutdown().await.unwrap();

    let (head, token) = load_head(&store, PARTITION).await.unwrap();
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    let fence = ArchiveFenceRef {
        survivor_node: OWNER.into(),
        next_seq: startup_archive_next_seq(&store, &head).await,
    };
    let successor = head.next_takeover(PEER, 123, Some(fence)).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &successor).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));

    let replica = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let ctx = replica.context();
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.bootstrap_archive.is_none());
    assert_eq!(ctx.replica.as_ref().unwrap().commit_index().await, barrier);
    let mut reader = StrataDataClient::connect(replica.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;
    assert_eq!(load_head(&store, PARTITION).await.unwrap().0, successor);
    replica.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_staged_owner_retries_installation_after_current_is_unavailable() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let (ctx, mut owner, worker) = start_reclaimed_archive(&staged_config(dir.path())).await;
    let activation = try_activate(&ctx, &mut owner, None).await.unwrap();
    assert!(matches!(activation, Activation::Complete));
    let activated = load_head(&store, PARTITION).await.unwrap();
    assert!(activated.0.activated);

    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    let path = scope.current_path().unwrap();
    let current = dir.path().join(format!("store/objects/{path}@obj"));
    let backup = current.with_extension("backup");
    std::fs::rename(&current, &backup).unwrap();
    // Reading a directory at CURRENT yields a temporary object-store I/O error.
    std::fs::create_dir(&current).unwrap();
    let result = finish_activation(&ctx, Box::new(owner), None, activation).await;
    std::fs::remove_dir(&current).unwrap();
    std::fs::rename(&backup, &current).unwrap();
    let Startup::WaitForArchive(pending) = result.unwrap() else {
        panic!("temporarily unavailable CURRENT did not defer installation");
    };
    assert!(matches!(
        pending.retry,
        StagedRetry::ReloadAfterTemporaryError(_)
    ));
    assert!(ctx.owner_store().await.is_none());

    let state = retry_staged_startup(&ctx, None, None, pending, || load_head(&store, PARTITION))
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(ctx.owner_store().await.is_some());
    assert!(ctx.archive_source.read().await.is_some());
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), activated);
    ctx.trigger_shutdown();
    worker.await.unwrap().unwrap();
}

pub(super) async fn start_reclaimed_archive(
    config: &ServerConfig,
) -> (
    Arc<ServerContext>,
    PartitionOwner,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let policy = TakeoverPolicy::configured(config).unwrap().unwrap();
    let (_, mut env) = boot_node(config).unwrap().into_parts();
    let startup = StartupPartition::open(
        &env,
        OWNER,
        &config.network,
        config.dr.generation,
        Some(policy.streams()),
    )
    .await
    .unwrap()
    .unwrap();
    let boot =
        crate::runtime::reserve_boot_incarnation(env.primary_store(), OWNER, env.clock().wall())
            .await
            .unwrap();
    env.set_local_identity(OWNER.into(), boot);
    let mut ctx = ServerContext::new(
        OWNER.into(),
        "local".into(),
        "http://127.0.0.1:9000".into(),
        PARTITION.into(),
        "default".into(),
        "default".into(),
        Arc::new(env),
        Some(Arc::clone(&startup.replica)),
    );
    ctx.staged_a5 = Some(policy.streams().clone());
    ctx.shared_only_a5 = config.network.shared_only_a5;
    let mut record = startup.head;
    let worker =
        archive_runtime::prepare_bootstrap(&mut ctx, Some(&mut record), startup.reclaimed.as_ref())
            .await
            .unwrap()
            .unwrap();
    let owner = PartitionOwner::new(OWNER, record.0, record.1, startup.replica).unwrap();
    let owner = attach_bootstrap(&ctx, owner).await.unwrap();
    let ctx = Arc::new(ctx);
    let worker = worker.spawn(&ctx);
    (ctx, owner, worker)
}

async fn startup_archive_next_seq(store: &FilesystemObjectStore, head: &PartitionHead) -> u64 {
    let mut reader = strata_node::archive::ArchiveReader::open(
        store,
        PARTITION,
        head.retention_class,
        OWNER,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    let mut next_seq = 1;
    while let strata_node::archive::ArchiveStep::Segment(_) = reader.next().await.unwrap() {
        next_seq += 1;
    }
    next_seq
}

#[tokio::test]
async fn reclaimed_staged_startup_rejects_an_unprotected_stream_before_boot_admission() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let mut config = staged_config(dir.path());
    config
        .network
        .protected_archive
        .as_mut()
        .unwrap()
        .generation = NonZeroU64::new(2).unwrap();

    let Err(error) = RunningNode::start(config).await else {
        panic!("reclaimed startup admitted an unprotected archive stream");
    };
    assert!(format!("{error:#}").contains("requires continuous protection"));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
    assert_not_admitted(&store, OWNER).await;
}

pub(super) fn staged_config(dir: &Path) -> ServerConfig {
    let mut config = config(dir, OWNER);
    config.network.staged_a5 = true;
    config.network.protected_archive = Some(ProtectedArchiveConfig {
        generation: NonZeroU64::MIN,
        retention_classes: [RetentionClass::Standard].into(),
        historical: Vec::new(),
    });
    config
}

async fn assert_staged_owner(
    store: &FilesystemObjectStore,
    owner: &RunningNode,
    fixture: &Fixture,
    prior_epoch: Epoch,
) -> PartitionHead {
    assert!(owner.context().owner_store().await.is_some());
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    assert_eq!(head.epoch, Epoch(prior_epoch.0 + 1));
    assert!(head.activated && head.degraded);
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Staged);
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    let legacy = degraded_segment_path(PARTITION, head.epoch, barrier, barrier).unwrap();
    assert!(store.head(&legacy).await.is_ok());
    let mut reader = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, fixture).await;
    head
}
