use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_node::archive::{
    ArchivePartition, ArchiveProgress, ArchiveReader, ArchiveStep, ArchivedSegment, SegmentRun,
    SegmentUploader, UploaderConfig, segment_path,
};
use strata_node::coord::{create_head, load_head};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind};
use strata_node::repl::{
    LogRecord, STLE_VERSION_JOURNAL, StleHeader, StleKind, decode_stle, encode_stle,
    stle_to_log_entry,
};
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::{DocumentVersion, KeyValue, KeyspaceRef, PutRequest, TupleKey, key_value};
use strata_server::{RunningNode, ServerConfig, dev_config};
use strata_substrate::{Env, Epoch, LogDevice, LogPoint, LogPosition, ObjectPath, ObjectStore};

#[path = "archive_runtime/durability.rs"]
mod durability;
#[path = "archive_runtime/protected_takeover.rs"]
mod protected_takeover;
#[path = "archive_runtime/resume.rs"]
mod resume;
#[path = "archive_runtime/staged_a5.rs"]
mod staged_a5;

const DOCUMENT: &[u8] = br#"{"valid":true}"#;

fn point(version: &DocumentVersion) -> LogPoint {
    LogPoint {
        position: LogPosition(version.position),
        epoch: Epoch(version.epoch),
    }
}

fn rf2_config(node: &str, zone: &str, dir: &Path) -> ServerConfig {
    let mut cfg = dev_config(node.to_owned(), zone.to_owned(), dir, false);
    cfg.substrate.log.as_mut().unwrap().path = dir.join(node);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.initial_owner = Some("node-a".to_owned());
    cfg.network.replicas = ["node-a".to_owned(), "node-b".to_owned()].into();
    cfg
}

async fn archived_write(
    node: &RunningNode,
    after: LogPoint,
    position: u64,
    idempotency_key: &str,
) -> (Epoch, u64) {
    let env = node.env();
    let object_store = env.primary_store();
    let ctx = node.context();
    let (head, _) = load_head(object_store, &ctx.partition_id).await.unwrap();
    let mut reader = ArchiveReader::open(
        object_store,
        &ctx.partition_id,
        head.retention_class,
        &ctx.node_id,
        env.local_node_epoch(&ctx.node_id).unwrap().get(),
    )
    .await
    .unwrap();
    let journal = env
        .log_device()
        .unwrap()
        .read(
            LogPosition(after.position.0 + 1),
            usize::try_from(position - after.position.0).unwrap(),
        )
        .await
        .unwrap();
    let mut previous_position = after.position.0;
    let mut previous_epoch = after.epoch;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match reader.next().await.unwrap() {
                ArchiveStep::Segment(segment) => {
                    for frame in segment.runs().iter().flat_map(SegmentRun::frames) {
                        let (header, entry) = stle_to_log_entry(&frame).unwrap();
                        assert_eq!(header.version, STLE_VERSION_JOURNAL);
                        assert_eq!(header.partition_id, 0);
                        assert_eq!(header.position.0, previous_position + 1);
                        assert_eq!(header.prev_epoch, previous_epoch);
                        assert_eq!(
                            entry,
                            journal[usize::try_from(previous_position - after.position.0).unwrap()]
                        );
                        previous_position = header.position.0;
                        previous_epoch = header.epoch;
                        if header.position == LogPosition(position) {
                            assert_eq!(header.kind, StleKind::Write);
                            assert_archive_document(&entry.payload, header.hlc_us, idempotency_key);
                            return (header.epoch, header.hlc_us);
                        }
                        if header.kind == StleKind::Barrier {
                            assert_eq!(
                                LogRecord::decode(&entry.payload).unwrap(),
                                LogRecord::Barrier {
                                    epoch: header.epoch
                                }
                            );
                        }
                    }
                }
                ArchiveStep::Gap { .. } => tokio::time::sleep(Duration::from_millis(10)).await,
                other => panic!("unexpected archive step {other:?}"),
            }
        }
    })
    .await
    .expect("committed write reaches the trusted archive")
}

fn assert_archive_document(journal_payload: &[u8], hlc_us: u64, idempotency_key: &str) {
    let LogRecord::Data { payload } = LogRecord::decode(journal_payload).unwrap() else {
        panic!("expected a document mutation record");
    };
    let record = DocLogRecord::decode(&payload).unwrap();
    assert_eq!(record.kind, DocRecordKind::Put);
    assert_eq!(record.idempotency_key.as_deref(), Some(idempotency_key));
    assert_eq!(u64::try_from(record.updated_at_micros).unwrap(), hlc_us);
    let [
        CommittedMutation::Put {
            new_json,
            previous: None,
            ..
        },
    ] = record.mutations.as_slice()
    else {
        panic!("expected a single insert");
    };
    assert_eq!(new_json.as_ref(), DOCUMENT);
}

async fn put_document(owner: &RunningNode, idempotency_key: &str) -> DocumentVersion {
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    client
        .put(put_request(idempotency_key))
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap()
}

fn put_request(idempotency_key: &str) -> PutRequest {
    PutRequest {
        keyspace: Some(KeyspaceRef {
            namespace: "default".to_owned(),
            keyspace: "default".to_owned(),
        }),
        key: Some(TupleKey {
            components: vec![KeyValue {
                value: Some(key_value::Value::StringValue(idempotency_key.to_owned())),
            }],
        }),
        json: Bytes::from_static(DOCUMENT),
        idempotency_key: idempotency_key.to_owned(),
        ..PutRequest::default()
    }
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn full_owner_resumes_rf2_archiving_across_three_incarnations() {
    let dir = tempfile::tempdir().unwrap();
    let node_b = RunningNode::start(rf2_config("node-b", "b", dir.path()))
        .await
        .unwrap();
    let owner_config = || {
        let mut cfg = rf2_config("node-a", "a", dir.path());
        cfg.network
            .peers
            .insert("node-b".to_owned(), node_b.endpoint_uri());
        cfg
    };
    let mut anchor = LogPoint::default();
    for key in ["first", "second", "third"] {
        let owner = RunningNode::start(owner_config()).await.unwrap();
        let version = put_document(&owner, key).await;
        let archived = archived_write(&owner, anchor, version.position, key).await;
        assert_eq!(archived.0, Epoch(version.epoch));
        assert!(archived.1 > 0);
        anchor = point(&version);
        owner.shutdown().await.unwrap();
    }
    node_b.shutdown().await.unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn existing_textual_head_archives_with_a_mixed_case_node_id() {
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        let mut cfg = dev_config("Node-A".into(), "zone-a".into(), dir.path(), false);
        "orders".clone_into(&mut cfg.network.partition_id);
        "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
        cfg
    };
    let owner = RunningNode::start(config()).await.unwrap();
    let version = put_document(&owner, "textual-first").await;
    archived_write(
        &owner,
        LogPoint::default(),
        version.position,
        "textual-first",
    )
    .await;
    owner.shutdown().await.unwrap();

    let owner = RunningNode::start(config()).await.unwrap();
    let anchor = point(&version);
    let version = put_document(&owner, "textual-second").await;
    assert_eq!(
        archived_write(&owner, anchor, version.position, "textual-second")
            .await
            .0,
        Epoch(version.epoch)
    );
    let env = owner.env();
    let incarnation = env.local_node_epoch("Node-A").unwrap();
    let path = ObjectPath::parse(format!(
        "gen-1/segments/by-partition/6f7264657273/standard/_4e6f64652d41/{incarnation}/000000000001.stsg"
    ))
    .unwrap();
    env.primary_store().head(&path).await.unwrap();
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn canonical_zero_archive_and_p0_have_independent_streams() {
    const CANONICAL_ZERO: &str = "0000000000000000";
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.unwrap();
    let env = node.env();
    let store = env.primary_store();
    let ctx = node.context();
    assert_eq!(ctx.partition_id, "p0");
    let (mut head, _) = load_head(store, "p0").await.unwrap();
    let node_epoch = env.local_node_epoch(&ctx.node_id).unwrap().get();
    // Both heads authorize this uploader at the same epoch and activation position.
    CANONICAL_ZERO.clone_into(&mut head.partition_id);
    create_head(store, &head).await.unwrap();

    let old_frame = encode_stle(
        &StleHeader {
            version: 1,
            kind: StleKind::Barrier,
            flags: 0,
            partition_id: 0,
            epoch: head.epoch,
            position: LogPosition(1),
            hlc_us: 42,
            prev_epoch: Epoch(0),
        },
        b"legacy barrier",
    )
    .unwrap();
    let (producer, uploader) = SegmentUploader::new(
        Arc::clone(env),
        UploaderConfig {
            generation: head.generation,
            retention_class: head.retention_class,
            node_id: ctx.node_id.clone(),
            node_epoch,
            flush_tick: Duration::from_millis(100),
            max_in_flight: 1,
        },
    )
    .unwrap();
    let receipt = producer.try_queue(head.epoch, old_frame.clone()).unwrap();
    drop(producer);
    let timeout = Duration::from_secs(5);
    tokio::time::timeout(timeout, uploader.run())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        receipt.wait().await.unwrap().path,
        segment_path(
            head.generation,
            head.retention_class,
            &ctx.node_id,
            node_epoch,
            1
        )
        .unwrap()
    );

    let open = |partition| {
        ArchiveReader::open(
            store,
            partition,
            head.retention_class,
            &ctx.node_id,
            node_epoch,
        )
    };
    let mut legacy = open(CANONICAL_ZERO).await.unwrap();
    let ArchiveStep::Segment(legacy) = legacy.next().await.unwrap() else {
        panic!("expected the original canonical zero segment");
    };
    assert_eq!(
        legacy
            .runs()
            .iter()
            .flat_map(SegmentRun::frames)
            .collect::<Vec<_>>(),
        [old_frame]
    );

    let p0 = tokio::time::timeout(timeout, wait_for_first_segment(open("p0").await.unwrap()))
        .await
        .expect("p0 lands its own first segment");
    let p0_frames = p0
        .runs()
        .iter()
        .flat_map(SegmentRun::frames)
        .collect::<Vec<_>>();
    assert_eq!(p0_frames.len(), 1);
    assert_eq!(decode_stle(&p0_frames[0]).unwrap().header.hlc_us, 0);

    let mut progress = ArchiveProgress::new(head.generation);
    progress.observe(&p0).unwrap();
    assert_eq!(
        progress.partition_watermark(&ArchivePartition::P0),
        LogPosition(1)
    );
    assert_eq!(progress.watermark(0), LogPosition(0));
    progress.observe(&legacy).unwrap();
    assert_eq!(progress.watermark(0), LogPosition(1));
    node.shutdown().await.unwrap();
}

async fn wait_for_first_segment(reader: ArchiveReader<'_, impl ObjectStore>) -> ArchivedSegment {
    wait_for_segment(reader, LogPosition(1)).await
}

async fn wait_for_segment(
    mut reader: ArchiveReader<'_, impl ObjectStore>,
    through: LogPosition,
) -> ArchivedSegment {
    loop {
        match reader.next().await.unwrap() {
            ArchiveStep::Segment(segment) => {
                if segment
                    .runs()
                    .iter()
                    .any(|run| run.index().last_pos >= through)
                {
                    return segment;
                }
            }
            ArchiveStep::Gap { .. } => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => panic!("unexpected archive step {other:?}"),
        }
    }
}
