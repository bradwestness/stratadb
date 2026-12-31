use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::archive::UploadError;
use strata_node::coord::{CoordError, RetentionClass, load_head};
use strata_node::doc::{
    CommittedMutation, DocLogRecord, DocRecordKind, DocumentVersion, PartitionDocumentStore,
    PutRequest,
};
use strata_node::repl::{
    LogRecord, PartitionOwner, ReplError, ReplicaState, degraded_segment_path,
};
use strata_proto::v1::{self, key_value, strata_data_server::StrataData};
use strata_substrate::{
    Epoch, LogEntry, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError,
};
use tokio::time::Instant;
use tonic::{Code, Request};

use crate::grpc::data_service::StrataDataService;

use super::owner_startup::{Startup, install_owner_store, retry_staged_startup};
use super::partition_startup::ensure_partition_head;
use super::*;

pub(super) fn staged_startup_config(dir: &std::path::Path) -> ServerConfig {
    let mut cfg = crate::dev_config("node-a".into(), "zone-a".into(), dir, true);
    cfg.network.staged_a5 = true;
    cfg.network.protected_archive = Some(crate::ProtectedArchiveConfig {
        generation: NonZeroU64::MIN,
        retention_classes: BTreeSet::from([RetentionClass::Standard]),
        historical: Vec::new(),
    });
    cfg
}

#[tokio::test]
async fn occupied_bootstrap_slot_prevents_first_a5_activation() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = staged_startup_config(dir.path());
    let (mut ctx, head, token) = startup_context(&cfg, 7).await;
    let occupied =
        ObjectPath::parse("gen-1/segments/p0/standard/node-a/7/000000000001.stsg").unwrap();
    ctx.env
        .primary_store()
        .put(&occupied, Bytes::from_static(b"occupied"), PutMode::Create)
        .await
        .unwrap();
    ctx.staged_a5 = TakeoverPolicy::configured(&cfg)
        .unwrap()
        .map(|policy| policy.streams().clone());
    let replica = Arc::clone(ctx.replica.as_ref().unwrap());
    let archive = archive_runtime::prepare_bootstrap(
        &mut ctx,
        Some(&mut (head.clone(), token.clone())),
        None,
    )
    .await
    .unwrap()
    .unwrap();
    let ctx = Arc::new(ctx);
    let task = archive.spawn(&ctx);
    let owner = PartitionOwner::new("node-a", head.clone(), token, replica).unwrap();
    let failed = install_owner_store(&ctx, owner, None).await.unwrap_err();
    assert!(matches!(
        failed.downcast_ref::<ReplError>(),
        Some(ReplError::QuorumFailed {
            position: LogPosition(1),
            ..
        })
    ));
    assert!(ctx.owner_store().await.is_none());
    let (current, _) = load_head(ctx.env.primary_store(), "p0").await.unwrap();
    assert_eq!(current, head);
    let barrier = LogPosition(1);
    let legacy = degraded_segment_path("p0", Epoch(1), barrier, barrier).unwrap();
    assert!(matches!(
        ctx.env.primary_store().get(&legacy, None).await,
        Err(StoreError::NotFound(_))
    ));
    ctx.trigger_shutdown();
    let failure = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        failure.downcast_ref::<UploadError>(),
        Some(UploadError::SlotOccupied(path)) if path == &occupied
    ));
}

#[tokio::test(start_paused = true)]
async fn timed_out_startup_uses_the_same_queue_and_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = staged_startup_config(dir.path());
    let (mut ctx, head, token) = startup_context(&cfg, 1).await;
    let takeover = TakeoverPolicy::configured(&cfg).unwrap().unwrap();
    ctx.staged_a5 = Some(takeover.streams().clone());
    // Hold the worker until the activation's queued barrier has exceeded its deadline.
    let archive = archive_runtime::prepare_bootstrap(
        &mut ctx,
        Some(&mut (head.clone(), token.clone())),
        None,
    )
    .await
    .unwrap()
    .unwrap();
    let ctx = Arc::new(ctx);
    let state = activate_starting_owner(&ctx, Some((head, token)), Some(&takeover), None)
        .await
        .unwrap();
    assert!(matches!(state, Startup::WaitForArchive(_)));
    assert!(!ctx.is_ready());
    assert!(ctx.owner_store().await.is_none());
    let (pending, _) = load_head(ctx.env.primary_store(), "p0").await.unwrap();
    assert!(!pending.activated);

    tokio::time::resume();
    let uploader = archive.spawn(&ctx);
    let retry = spawn_partition_task(&ctx, Some(takeover), None, state);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ctx.is_ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (head, _) = load_head(ctx.env.primary_store(), "p0").await.unwrap();
    assert!(head.activated);
    assert_eq!(head.owner_node_epoch, 1);
    assert_eq!(head.epoch, Epoch(1));
    assert_eq!(
        ctx.replica.as_ref().unwrap().last_point().await.position,
        LogPosition(1)
    );
    ctx.trigger_shutdown();
    tokio::time::timeout(Duration::from_secs(5), retry)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), uploader)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn staged_restart_retries_transient_head_reads_without_rescanning_legacy_archive() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = staged_startup_config(dir.path());
    let (mut ctx, prior) = restart_context(&cfg).await;
    let takeover = TakeoverPolicy::configured(&cfg).unwrap().unwrap();
    ctx.staged_a5 = Some(takeover.streams().clone());
    let (head, token) = load_head(ctx.env.primary_store(), "p0").await.unwrap();
    let archive = archive_runtime::prepare_bootstrap(
        &mut ctx,
        Some(&mut (head.clone(), token.clone())),
        None,
    )
    .await
    .unwrap()
    .unwrap();
    let ctx = Arc::new(ctx);
    let Startup::WaitForArchive(owner) =
        activate_starting_owner(&ctx, Some((head, token)), Some(&takeover), None)
            .await
            .unwrap()
    else {
        panic!("expected a staged receipt timeout");
    };
    let store = ctx.env.primary_store();
    let (pending, _) = load_head(store, "p0").await.unwrap();
    assert!(!pending.activated);
    assert_eq!(pending.owner_node_epoch, 2);
    assert_eq!(pending.epoch, Epoch(2));

    // A recovery scan would now fail reading this span. The retained preparation
    // already verified its original bytes and should proceed from the local journal.
    let path = degraded_segment_path("p0", Epoch(1), prior.position, prior.position).unwrap();
    let original = store.get(&path, None).await.unwrap();
    let invalid = store
        .put(
            &path,
            Bytes::from_static(b"invalid legacy segment"),
            PutMode::Update(original.token),
        )
        .await
        .unwrap();

    let mut reads = 0;
    let mut archive = Some(archive);
    let mut uploader = None;
    let load = || {
        reads += 1;
        if reads == 3 {
            uploader = Some(archive.take().unwrap().spawn(&ctx));
        }
        let unavailable = reads == 1;
        async move {
            if unavailable {
                return Err(StoreError::Unavailable("one interrupted head read".into()).into());
            }
            load_head(store, "p0").await
        }
    };
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        retry_staged_startup(&ctx, Some(&takeover), None, owner, load),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(result, Some(Startup::Ready)));
    assert_eq!(reads, 3);
    let (activated, _) = load_head(store, "p0").await.unwrap();
    assert!(activated.activated);
    assert_eq!(activated.epoch, pending.epoch);
    assert_eq!(activated.owner_node_epoch, pending.owner_node_epoch);
    assert_eq!(
        activated.owner_history[&activated.epoch.0].last_position,
        Some(LogPosition(prior.position.0 + 1))
    );
    store
        .put(&path, original.bytes, PutMode::Update(invalid.token))
        .await
        .unwrap();
    let owner = ctx.owner_store().await.unwrap();
    let retry = owner
        .lock()
        .await
        .put(ctx.env.as_ref(), put("prior"))
        .await
        .unwrap();
    assert_eq!(retry.version, prior);
    assert!(retry.deduplicated);
    ctx.trigger_shutdown();
    uploader.unwrap().await.unwrap().unwrap();
}

async fn restart_context(cfg: &ServerConfig) -> (ServerContext, DocumentVersion) {
    let (mut ctx, head, token) = startup_context(cfg, 1).await;
    let replica = Arc::clone(ctx.replica.as_ref().unwrap());
    let owner = PartitionOwner::new("node-a", head, token, replica).unwrap();
    let mut store = PartitionDocumentStore::open_and_activate(
        owner,
        ctx.env.as_ref(),
        strata_node::doc::DocStoreConfig::default(),
    )
    .await
    .unwrap();
    let prior = store
        .put(ctx.env.as_ref(), put("prior"))
        .await
        .unwrap()
        .version;
    drop(store);
    Arc::get_mut(&mut ctx.env)
        .unwrap()
        .set_local_identity("node-a".into(), NonZeroU64::new(2).unwrap());
    let replica = ReplicaState::open("p0", ctx.env.log_device().unwrap())
        .await
        .unwrap();
    ctx.replica = Some(Arc::new(replica));
    (ctx, prior)
}

#[tokio::test(start_paused = true)]
async fn permanent_staged_startup_failure_stops_liveness() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = staged_startup_config(dir.path());
    let (mut ctx, head, token) = startup_context(&cfg, 1).await;
    let takeover = TakeoverPolicy::configured(&cfg).unwrap().unwrap();
    ctx.staged_a5 = Some(takeover.streams().clone());
    let _archive = archive_runtime::prepare_bootstrap(
        &mut ctx,
        Some(&mut (head.clone(), token.clone())),
        None,
    )
    .await
    .unwrap()
    .unwrap();
    let ctx = Arc::new(ctx);
    let startup = activate_starting_owner(&ctx, Some((head, token.clone())), Some(&takeover), None)
        .await
        .unwrap();
    assert!(matches!(startup, Startup::WaitForArchive(_)));
    ctx.env
        .primary_store()
        .put(
            &ObjectPath::parse("partitions/p0/head").unwrap(),
            Bytes::from_static(b"invalid head"),
            PutMode::Update(token),
        )
        .await
        .unwrap();
    let renewer = LivenessRenewer::new("node-a", "zone-a", &ctx.advertise_addr, 1).unwrap();
    let liveness = spawn_liveness_task(
        Arc::clone(&ctx.env),
        Arc::new(tokio::sync::Mutex::new(renewer)),
        ctx.subscribe_shutdown(),
        Arc::clone(&ctx.metrics),
    );
    let failed = spawn_partition_task(&ctx, Some(takeover), None, startup)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        failed.downcast_ref::<CoordError>(),
        Some(CoordError::Codec(_))
    ));
    assert!(ctx.is_shutting_down());
    assert!(!ctx.is_ready());
    tokio::time::timeout(Duration::from_secs(1), liveness)
        .await
        .unwrap()
        .unwrap();
}

pub(super) async fn startup_context(
    cfg: &ServerConfig,
    incarnation: u64,
) -> (ServerContext, PartitionHead, VersionToken) {
    let (_, mut env) = boot_node(cfg).unwrap().into_parts();
    env.set_local_identity("node-a".into(), NonZeroU64::new(incarnation).unwrap());
    let replica = Arc::new(
        ReplicaState::open("p0", env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let head_res = ensure_partition_head(&env, "node-a", &cfg.network, cfg.dr.generation, &replica);
    let (head, token) = head_res.await.unwrap();
    let ctx = ServerContext::new(
        "node-a".into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        "p0".into(),
        "default".into(),
        "default".into(),
        Arc::new(env),
        Some(replica),
    );
    (ctx, head, token)
}

async fn activate_without_uploader(cfg: &ServerConfig, incarnation: u64) -> Arc<ServerContext> {
    let (mut ctx, head, token) = startup_context(cfg, incarnation).await;
    ctx.require_degraded_archive = true;
    let replica = Arc::clone(ctx.replica.as_ref().unwrap());
    let owner = PartitionOwner::new(ctx.node_id.clone(), head, token, replica).unwrap();
    install_owner_store(&ctx, owner, None).await.unwrap();
    ctx.set_ready(true);
    Arc::new(ctx)
}

fn put(key: &str) -> PutRequest {
    PutRequest {
        key: encode_tuple(&[KeyElement::String(key.into())]).unwrap(),
        json: Bytes::from_static(b"{}"),
        if_version: None,
        if_not_exists: false,
        idempotency_key: Some(key.into()),
        expiry: None,
    }
}

#[tokio::test]
async fn recovered_a5_backlog_blocks_fresh_writes_until_archive_catches_up() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::dev_config("node-a".into(), "zone-a".into(), dir.path(), false);
    let original = {
        let ctx = activate_without_uploader(&cfg, 1).await;
        let handle = ctx.owner_store().await.unwrap();
        let mut store = handle.lock().await;
        assert!(ctx.archive_durability.accepts_degraded_writes());
        store.put(ctx.env.as_ref(), put("original")).await.unwrap()
    };

    let ctx = activate_without_uploader(&cfg, 2).await;
    check_recovered_admission(&ctx, original.version).await;
    let handle = ctx.owner_store().await.unwrap();
    let retry = handle
        .lock()
        .await
        .put(ctx.env.as_ref(), put("original"))
        .await
        .unwrap();
    assert!(retry.deduplicated);
    assert_eq!(retry.version, original.version);
}

#[tokio::test]
async fn a5_activation_of_uncommitted_tail_blocks_fresh_writes_until_archive_catches_up() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::dev_config("node-a".into(), "zone-a".into(), dir.path(), false);
    let original = {
        let ctx = activate_without_uploader(&cfg, 1).await;
        let handle = ctx.owner_store().await.unwrap();
        let store = handle.lock().await;
        assert!(ctx.archive_durability.accepts_degraded_writes());
        let replica = store.owner().local_replica();
        let prev = replica.last_point().await;
        let record = DocLogRecord {
            kind: DocRecordKind::Put,
            updated_at_micros: 1,
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: vec![CommittedMutation::Put {
                key: put("original").key,
                new_json: Bytes::from_static(b"{}"),
                previous: None,
                expiry: strata_node::doc::DocumentExpiry::default(),
            }],
        };
        let version = DocumentVersion {
            epoch: prev.epoch,
            position: LogPosition(2),
        };
        let entry = LogEntry {
            epoch: version.epoch,
            position: version.position,
            payload: LogRecord::Data {
                payload: record.encode().unwrap(),
            }
            .encode()
            .unwrap(),
        };
        replica
            .append_as_owner(
                ctx.env.log_device().unwrap(),
                "p0",
                prev.epoch,
                prev,
                &[entry],
            )
            .await
            .unwrap();
        let (head, _) = load_head(ctx.env.primary_store(), "p0").await.unwrap();
        assert_eq!(
            head.owner_history[&prev.epoch.0].last_position,
            Some(LogPosition(1))
        );
        version
    };

    let ctx = activate_without_uploader(&cfg, 2).await;
    check_recovered_admission(&ctx, original).await;
}

async fn check_recovered_admission(ctx: &Arc<ServerContext>, original: DocumentVersion) {
    let handle = ctx.owner_store().await.unwrap();
    let (replica, before) = {
        let store = handle.lock().await;
        let head = store.owner().head();
        assert!(head.epoch > original.epoch);
        let history = &head.owner_history[&head.epoch.0];
        assert_eq!(history.first_position, Some(LogPosition(3)));
        assert_eq!(history.last_position, history.first_position);
        (
            Arc::clone(store.owner().local_replica()),
            store.applied_position(),
        )
    };
    let request = v1::PutRequest {
        keyspace: Some(v1::KeyspaceRef {
            namespace: ctx.namespace.clone(),
            keyspace: ctx.keyspace.clone(),
        }),
        key: Some(v1::TupleKey {
            components: vec![v1::KeyValue {
                value: Some(key_value::Value::StringValue("fresh".into())),
            }],
        }),
        json: Bytes::from_static(b"{}"),
        ..v1::PutRequest::default()
    };
    let status = StrataDataService::new(Arc::downgrade(ctx))
        .put(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    let detail = strata_proto::decode_error_detail(status.details()).unwrap();
    assert_eq!(detail.info.unwrap().reason, "NO_QUORUM");
    assert_eq!(replica.last_point().await.position, before);

    let uploader = archive_runtime::spawn(ctx).await.unwrap();
    ctx.archive_durability
        .wait_from(ctx, original, Instant::now(), true)
        .await
        .unwrap();
    assert!(ctx.archive_durability.accepts_degraded_writes());
    ctx.trigger_shutdown();
    uploader.await.unwrap();
}
