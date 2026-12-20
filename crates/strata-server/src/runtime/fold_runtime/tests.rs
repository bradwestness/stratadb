#[cfg(target_os = "linux")]
mod journal_boundary;
#[path = "tests/publication.rs"]
mod publication;

use bytes::Bytes;
use futures::poll;
use std::num::NonZeroU64;
use strata_host::{
    FilesystemObjectStore, FormattedJournal, JournalConfig, TonicPeerTransport,
    TonicTransportConfig,
};
use strata_keys::{KeyElement, MAX_ENCODED_KEY_BYTES, encode_tuple};
use strata_node::coord::{PartitionHead, create_head};
use strata_node::doc::{DocError, DocStoreConfig, DocumentVersion, FoldMeasurement, PutRequest};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_node::sst::manifest::{MAX_MANIFEST_BYTES, ManifestWriter};
use strata_node::sst::{BaseSnapshot, SstBuilder, SstRecord, SstStore};
use strata_proto::v1::{self, strata_data_server::StrataData};
use strata_substrate::{
    MonoTime,
    memory::{MemoryLogDevice, MemoryObjectStore},
};

use crate::env::{ConfiguredLogDevice, ConfiguredObjectStore};
use crate::grpc::data_service::StrataDataService;

use super::*;

fn base(position: u64) -> FoldBase {
    FoldBase {
        version: position,
        applied: LogPosition(position),
    }
}

#[test]
fn an_idle_partition_gains_no_deadline_and_a_partial_fold_keeps_the_original_age() {
    let limits = Limits::default();
    let mut schedule = FoldSchedule::at(base(1));
    let idle = MonoTime(999_000_000_000);
    assert!(!schedule.observe(LogPosition(1), MonoTime(0)));
    assert!(!schedule.due(idle, limits));
    assert!(schedule.observe(LogPosition(3), idle));

    let boundary = idle.0 + 300_000_000_000;
    assert!(!schedule.due(MonoTime(boundary - 1), limits));
    assert!(schedule.due(MonoTime(boundary), limits));
    schedule.advance(base(2), LogPosition(3));
    assert!(schedule.due(MonoTime(boundary), limits));
    schedule.advance(base(3), LogPosition(3));
    assert!(!schedule.due(MonoTime(boundary), limits));
}

#[test]
fn the_byte_threshold_counts_only_the_suffix_above_the_published_base() {
    let limits = Limits::default();
    let mut schedule = FoldSchedule::at(base(2));
    assert!(schedule.observe(LogPosition(4), MonoTime(1)));
    schedule.add(FoldMeasurement {
        through: LogPosition(3),
        journal_bytes: limits.bytes - 1,
    });
    assert!(!schedule.due(MonoTime(2), limits));
    schedule.add(FoldMeasurement {
        through: LogPosition(4),
        journal_bytes: 1,
    });
    assert!(schedule.due(MonoTime(3), limits));
    schedule.advance(base(3), LogPosition(4));
    assert_eq!(schedule.measured(), LogPosition(3));
    assert!(!schedule.due(MonoTime(4), limits));
    schedule.advance(base(4), LogPosition(4));
    assert_eq!(schedule.measured(), LogPosition(4));
    assert!(!schedule.due(MonoTime(4), limits));
}

#[tokio::test]
async fn live_fold_worker_publishes_committed_data_and_does_no_extra_work_when_idle() {
    let ctx = &owner_with_log(ConfiguredLogDevice::Memory(MemoryLogDevice::new())).await;
    let owner = ctx.owner_store().await.unwrap();
    let key = encode_tuple(&[KeyElement::str("fold")]).unwrap();
    let doc = Bytes::from_static(br#"{"value":7}"#);
    let (version, scope) = {
        let mut documents = owner.lock().await;
        let result = documents
            .put(
                ctx.env.as_ref(),
                PutRequest {
                    key: key.clone(),
                    json: doc.clone(),
                    if_version: None,
                    if_not_exists: false,
                    idempotency_key: None,
                },
            )
            .await
            .unwrap();
        (
            result.version,
            documents.capture_fold().unwrap().scope().unwrap(),
        )
    };
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    assert!(metadata.load().await.unwrap().is_none());

    let mut worker = Worker::default();
    let publication = Mutex::new(());
    worker
        .tick(ctx, &publication, Limits::default())
        .await
        .unwrap();
    assert!(metadata.load().await.unwrap().is_none());
    let immediate = Limits {
        bytes: 1,
        ..Limits::default()
    };
    worker.tick(ctx, &publication, immediate).await.unwrap();
    let snapshot = BaseSnapshot::load(ctx.env.as_ref(), scope).await.unwrap();
    let record = snapshot.get(&key).await.unwrap().unwrap();
    assert_eq!(record.version, version);
    assert_eq!(record.value, Some(doc.clone()));
    {
        let mut documents = owner.lock().await;
        assert_eq!(documents.doc_count(), 0);
        let found = documents
            .get(ctx.env.as_ref(), &key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.version, version);
        assert_eq!(found.json, doc);
    }

    let published = metadata.load().await.unwrap().unwrap();
    let manifest = published.manifest.unwrap();
    let replay = manifest.folded_replay.unwrap();
    assert_eq!(manifest.applied_position, version.position);
    assert_eq!(replay.applied_epoch, version.epoch);
    assert_eq!(replay.last_mutation_position, version.position);
    let current = published.current;
    worker.tick(ctx, &publication, immediate).await.unwrap();
    assert_eq!(metadata.load().await.unwrap().unwrap().current, current);
}

async fn put_document(ctx: &ServerContext, key: Bytes, json: Bytes) {
    ctx.owner_store()
        .await
        .unwrap()
        .lock()
        .await
        .put(
            ctx.env.as_ref(),
            PutRequest {
                key,
                json,
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
}

async fn owner_with_small_journal_frames(path: &std::path::Path) -> Arc<ServerContext> {
    let journal = FormattedJournal::open(
        path,
        JournalConfig {
            max_frame_bytes: 1024,
            ..JournalConfig::default()
        },
    )
    .unwrap();
    owner_with_log(ConfiguredLogDevice::Formatted(journal)).await
}

async fn owner_with_log(log: ConfiguredLogDevice) -> Arc<ServerContext> {
    owner_with_storage(
        ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
        log,
    )
    .await
}

pub(in crate::runtime) async fn owner_with_storage(
    objects: ConfiguredObjectStore,
    log: ConfiguredLogDevice,
) -> Arc<ServerContext> {
    let mut env = ServerEnv::new(
        objects,
        Some(log),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    )
    .with_log_partition("p0".into());
    env.set_local_identity("node-a".into(), NonZeroU64::MIN);
    let head = PartitionHead::initial("p0", "node-a", ["node-a".into()].into(), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open("p0", env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let mut owner = PartitionOwner::new("node-a", head, token, Arc::clone(&replica)).unwrap();
    owner.recover_and_activate(&env).await.unwrap();
    let store =
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let ctx = Arc::new(ServerContext::new(
        "node-a".into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        "p0".into(),
        "default".into(),
        "default".into(),
        Arc::new(env),
        Some(replica),
    ));
    ctx.set_owner_store(store).await;
    ctx
}

#[tokio::test]
async fn worker_recovers_a_published_receipt_after_a_failed_host_append() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = owner_with_small_journal_frames(dir.path()).await;
    let key = encode_tuple(&[KeyElement::str("covered")]).unwrap();
    put_document(&ctx, key.clone(), Bytes::from_static(b"{}")).await;
    let mut worker = Worker::default();
    let publication = Mutex::new(());
    let (owner, fold) = worker.observe(&ctx).await.unwrap().unwrap();
    let through = fold.through();
    let scope = fold.scope().unwrap();
    let limits = Limits {
        bytes: 1,
        ..Limits::default()
    };
    worker
        .capture_if_due(&ctx, &scope, fold, limits)
        .await
        .unwrap();
    assert!(worker.publish_pending(&ctx, &owner, through).await.unwrap());
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope).unwrap();
    let current = metadata.load_current().await.unwrap().unwrap();

    // Exceed the journal frame budget after the replica marks its append in progress.
    let mut documents = owner.lock().await;
    assert!(matches!(
        documents
            .put(
                ctx.env.as_ref(),
                PutRequest {
                    key,
                    json: format!(r#"{{"value":"{}"}}"#, "a".repeat(1024)).into(),
                    if_version: None,
                    if_not_exists: false,
                    idempotency_key: None,
                }
            )
            .await,
        Err(DocError::Repl(ReplError::Log(_)))
    ));
    assert_eq!(documents.applied_position(), through);
    drop(documents);

    worker.tick(&ctx, &publication, limits).await.unwrap();
    assert!(worker.pending_adoption.is_none());
    assert_eq!(metadata.load_current().await.unwrap().unwrap(), current);
    assert_eq!(owner.lock().await.doc_count(), 0);

    let rpc = StrataDataService::new(Arc::downgrade(&ctx));
    let request = v1::PutRequest {
        keyspace: Some(v1::KeyspaceRef {
            namespace: "default".into(),
            keyspace: "default".into(),
        }),
        key: Some(v1::TupleKey {
            components: vec![v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue("covered".into())),
            }],
        }),
        json: Bytes::from_static(br#"{"after":1}"#),
        idempotency_key: "fold-update".into(),
        return_previous: true,
        ..v1::PutRequest::default()
    };
    let response = rpc
        .put(tonic::Request::new(request.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.previous.as_ref().unwrap().json.as_ref(), b"{}");
    let replay = rpc
        .put(tonic::Request::new(request))
        .await
        .unwrap()
        .into_inner();
    assert!(replay.deduplicated);
    assert_eq!(replay.version, response.version);
    assert_eq!(replay.previous, response.previous);
}

#[tokio::test]
async fn a_queued_request_does_not_starve_adoption_of_a_pinned_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let objects = FilesystemObjectStore::open(dir.path().join("store")).unwrap();
    let ctx = &owner_with_storage(
        ConfiguredObjectStore::Filesystem(objects),
        ConfiguredLogDevice::Memory(MemoryLogDevice::new()),
    )
    .await;
    let key = encode_tuple(&[KeyElement::str("fold-retry")]).unwrap();
    let json = Bytes::from_static(b"{}");
    put_document(ctx, key.clone(), json.clone()).await;

    let mut worker = Worker::default();
    let publication = Mutex::new(());
    let (owner, fold) = worker.observe(ctx).await.unwrap().unwrap();
    let through = fold.through();
    let scope = fold.scope().unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let immediate = Limits {
        bytes: 1,
        ..Limits::default()
    };
    worker
        .capture_if_due(ctx, &scope, fold, immediate)
        .await
        .unwrap();
    worker.publish_pending(ctx, &owner, through).await.unwrap();
    let published = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(published.applied_position, through);

    // Adoption uses its pinned publication receipt even when storage is unavailable.
    let manifests = dir
        .path()
        .join("store/objects/gen-1/partitions/p0/manifests");
    let saved = dir.path().join("saved-manifests");
    std::fs::rename(&manifests, &saved).unwrap();
    std::fs::write(&manifests, b"temporary CURRENT read failure").unwrap();
    let (tick, mut documents) = {
        let busy = owner.lock().await;
        assert_eq!(busy.doc_count(), 1);
        let mut tick = std::pin::pin!(worker.tick(ctx, &publication, immediate));
        assert!(poll!(&mut tick).is_pending());
        let mut request = std::pin::pin!(owner.lock());
        assert!(poll!(&mut request).is_pending());
        drop(busy);
        (tick.await, request.await)
    };
    std::fs::remove_file(&manifests).unwrap();
    std::fs::rename(saved, manifests).unwrap();
    tick.unwrap();
    assert!(worker.pending_adoption.is_none());
    assert_eq!(metadata.load_current().await.unwrap().unwrap(), published);
    assert_eq!(documents.doc_count(), 0);
    assert_eq!(
        documents
            .get(ctx.env.as_ref(), &key)
            .await
            .unwrap()
            .unwrap()
            .json,
        json
    );
    drop(documents);
}

async fn fill_manifest(
    ctx: &ServerContext,
    scope: ManifestScope,
    writer: &ManifestWriter<'_, '_, ServerEnv>,
    key: Bytes,
    min_headroom: usize,
) -> FoldBase {
    let mut builder = SstBuilder::new();
    builder
        .add(&SstRecord {
            key,
            version: DocumentVersion {
                epoch: Epoch(1),
                position: LogPosition(1),
            },
            updated_at_micros: 0,
            value: None,
        })
        .unwrap();
    let bytes = builder.finish().unwrap();
    let tables = SstStore::new(ctx.env.as_ref(), scope.clone());
    let seed = tables
        .upload(&tables.prepare(bytes.clone()).unwrap())
        .await
        .unwrap();
    let reservation = writer.reserve().await.unwrap();
    let reference_size = serde_json::to_vec(&seed).unwrap().len() + 1;
    let header_size = serde_json::to_vec(&serde_json::json!({
        "generation": scope.generation(),
        "partition_id": scope.partition_id(),
        "manifest_version": reservation.version(),
        "writer_epoch": 1,
        "applied_position": 1,
        "applied_hlc_us": 0,
        "table_refs_verified": true,
        "levels": [[]]
    }))
    .unwrap()
    .len();
    let count = (MAX_MANIFEST_BYTES - header_size + 1 - min_headroom) / reference_size;
    let mut level = vec![seed];
    for _ in 1..count {
        level.push(
            tables
                .upload(&tables.prepare(bytes.clone()).unwrap())
                .await
                .unwrap(),
        );
    }
    let current = reservation
        .publish(LogPosition(1), 0, vec![level])
        .await
        .unwrap()
        .current;
    FoldBase {
        version: current.manifest_version,
        applied: current.applied_position,
    }
}

#[tokio::test]
async fn oversized_fold_waits_for_a_new_visible_manifest_before_reserving_again() {
    let ctx = &owner_with_log(ConfiguredLogDevice::Memory(MemoryLogDevice::new())).await;
    let owner = ctx.owner_store().await.unwrap();
    let (head, scope) = {
        let store = owner.lock().await;
        (
            store.owner().head().clone(),
            store.capture_fold().unwrap().scope().unwrap(),
        )
    };
    let key = encode_tuple(&vec![KeyElement::Null; MAX_ENCODED_KEY_BYTES]).unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let mut worker = Worker::default();
    let publication = Mutex::new(());
    worker
        .tick(ctx, &publication, Limits::default())
        .await
        .unwrap();
    let writer = metadata.fence(&head).await.unwrap();
    let filled = fill_manifest(ctx, scope, &writer, key.clone(), 0).await;
    put_document(ctx, key, Bytes::from_static(b"{}")).await;
    let immediate = Limits {
        bytes: 1,
        ..Limits::default()
    };

    worker.tick(ctx, &publication, immediate).await.unwrap();
    let blocked = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(
        worker.blocked_base,
        Some(BlockedFold {
            base_version: filled.version,
            fallback_through: None,
        })
    );
    assert_eq!(blocked.reserved_through, filled.version + 1);
    assert_eq!(blocked.manifest_version, filled.version);

    worker.tick(ctx, &publication, immediate).await.unwrap();
    assert_eq!(metadata.load_current().await.unwrap().unwrap(), blocked);
    let compacting = writer.reserve().await.unwrap();
    worker.tick(ctx, &publication, immediate).await.unwrap();
    assert_eq!(
        metadata
            .load_current()
            .await
            .unwrap()
            .unwrap()
            .reserved_through,
        compacting.version().get()
    );

    compacting.publish(filled.applied, 0, vec![]).await.unwrap();
    worker.tick(ctx, &publication, immediate).await.unwrap();
    let published = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(published.manifest_version, compacting.version().get() + 1);
    assert!(published.applied_position > filled.applied);
    assert!(worker.blocked_base.is_none());
}
