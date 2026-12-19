use bytes::Bytes;
use strata_keys::{KeyElement, MAX_ENCODED_KEY_BYTES, encode_tuple};
use strata_node::doc::{DocumentVersion, FoldMeasurement, PutRequest};
use strata_node::sst::manifest::{MAX_MANIFEST_BYTES, ManifestWriter};
use strata_node::sst::{BaseSnapshot, SstBuilder, SstRecord, SstStore};
use strata_substrate::MonoTime;

use crate::config::dev_config;
use crate::runtime::RunningNode;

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
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let ctx = node.context();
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
    worker.tick(ctx, Limits::default()).await.unwrap();
    assert!(metadata.load().await.unwrap().is_none());
    let immediate = Limits {
        bytes: 1,
        ..Limits::default()
    };
    worker.tick(ctx, immediate).await.unwrap();
    let snapshot = BaseSnapshot::load(ctx.env.as_ref(), scope).await.unwrap();
    let record = snapshot.get(&key).await.unwrap().unwrap();
    assert_eq!(record.version, version);
    assert_eq!(record.value, Some(doc));

    let current = metadata.load().await.unwrap().unwrap().current;
    worker.tick(ctx, immediate).await.unwrap();
    assert_eq!(metadata.load().await.unwrap().unwrap().current, current);
    node.shutdown().await.unwrap();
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

async fn fill_manifest(
    ctx: &ServerContext,
    scope: ManifestScope,
    writer: &ManifestWriter<'_, '_, ServerEnv>,
    key: Bytes,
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
    // Leave space for fewer than one additional reference with maximum-length bounds.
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
    let count = (MAX_MANIFEST_BYTES - header_size + 1) / reference_size;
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
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let ctx = node.context();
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
    worker.tick(ctx, Limits::default()).await.unwrap();
    let writer = metadata.fence(&head).await.unwrap();
    let filled = fill_manifest(ctx, scope, &writer, key.clone()).await;
    put_document(ctx, key, Bytes::from_static(b"{}")).await;
    let immediate = Limits {
        bytes: 1,
        ..Limits::default()
    };

    worker.tick(ctx, immediate).await.unwrap();
    let blocked = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(worker.blocked_base, Some(filled.version));
    assert_eq!(blocked.reserved_through, filled.version + 1);
    assert_eq!(blocked.manifest_version, filled.version);

    worker.tick(ctx, immediate).await.unwrap();
    assert_eq!(metadata.load_current().await.unwrap().unwrap(), blocked);
    let compacting = writer.reserve().await.unwrap();
    worker.tick(ctx, immediate).await.unwrap();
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
    worker.tick(ctx, immediate).await.unwrap();
    let published = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(published.manifest_version, compacting.version().get() + 1);
    assert!(published.applied_position > filled.applied);
    assert!(worker.blocked_base.is_none());
    node.shutdown().await.unwrap();
}
