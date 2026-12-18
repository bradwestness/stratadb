use strata_proto::v1::{self, BatchOp, BatchRequest, DeleteRequest, Durability, PatchRequest};
use strata_substrate::PutMode;
use tonic::Code;

use super::*;

const ARCHIVED: i32 = Durability::Archived as i32;

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn archived_retry_acknowledges_the_original_rf2_commit() {
    let dir = tempfile::tempdir().unwrap();
    let follower = RunningNode::start(rf2_config("node-b", "b", dir.path()))
        .await
        .unwrap();
    let config = || {
        let mut cfg = rf2_config("node-a", "a", dir.path());
        cfg.network
            .peers
            .insert("node-b".to_owned(), follower.endpoint_uri());
        cfg
    };
    let owner = RunningNode::start(config()).await.unwrap();
    let version = put_document(&owner, "upgrade-durability").await;
    let request = PutRequest {
        durability: ARCHIVED,
        ..put_request("upgrade-durability")
    };
    assert_deduplicated(&owner, request.clone(), &version).await;
    assert_archive_through(&owner, &version).await;
    owner.shutdown().await.unwrap();

    let restarted = RunningNode::start(config()).await.unwrap();
    assert_deduplicated(&restarted, request, &version).await;
    restarted.shutdown().await.unwrap();
    follower.shutdown().await.unwrap();
}

async fn assert_deduplicated(owner: &RunningNode, request: PutRequest, version: &DocumentVersion) {
    let result = client(owner).await.put(request).await.unwrap().into_inner();
    assert_eq!(result.achieved_durability(), Durability::Archived);
    assert!(result.deduplicated);
    assert_eq!(result.version.as_ref(), Some(version));
}

#[tokio::test]
async fn archive_acknowledges_patch_delete_and_batch_including_a_logged_noop() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.unwrap();
    let mut client = client(&node).await;
    let mut put = put_request("document");
    put.durability = ARCHIVED;
    let initial = client.put(put.clone()).await.unwrap().into_inner();
    assert_eq!(initial.achieved_durability(), Durability::Archived);
    assert_archive_through(&node, &initial.version.unwrap()).await;

    let patch = PatchRequest {
        keyspace: put.keyspace.clone(),
        key: put.key.clone(),
        ops: vec![v1::PatchOp {
            op: Some(v1::patch_op::Op::Set(v1::PatchSetOp {
                path: "/valid".into(),
                json_value: Bytes::from_static(b"false"),
            })),
        }],
        durability: ARCHIVED,
        ..PatchRequest::default()
    };
    let patch = client.patch(patch).await.unwrap().into_inner();
    assert_eq!(patch.achieved_durability(), Durability::Archived);
    assert_archive_through(&node, &patch.version.unwrap()).await;

    let delete = DeleteRequest {
        keyspace: put.keyspace.clone(),
        key: put.key.clone(),
        durability: ARCHIVED,
        ..DeleteRequest::default()
    };
    let deleted = client.delete(delete.clone()).await.unwrap().into_inner();
    assert_eq!(deleted.achieved_durability(), Durability::Archived);
    let version = deleted.version.unwrap();
    assert_archive_through(&node, &version).await;
    let unlogged = client.delete(delete.clone()).await.unwrap().into_inner();
    assert_eq!(unlogged.achieved_durability(), Durability::Archived);
    assert!(!unlogged.deleted);
    let mut logged = delete;
    "logged-noop".clone_into(&mut logged.idempotency_key);
    let result = client.delete(logged.clone()).await.unwrap().into_inner();
    assert_eq!(result.achieved_durability(), Durability::Archived);
    assert!(!result.deleted);
    assert!(result.version.is_none());
    assert_archive_through(
        &node,
        &DocumentVersion {
            position: version.position + 1,
            epoch: version.epoch,
        },
    )
    .await;
    assert!(
        client
            .delete(logged)
            .await
            .unwrap()
            .into_inner()
            .deduplicated
    );
    assert_batch_durability(&mut client, &node).await;
    node.shutdown().await.unwrap();
}

async fn assert_batch_durability(
    client: &mut StrataDataClient<tonic::transport::Channel>,
    node: &RunningNode,
) {
    let mut put = put_request("batch-document");
    put.idempotency_key.clear();
    put.durability = i32::MAX;
    let status = client.put(put.clone()).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);

    let batch = |put: PutRequest| BatchRequest {
        keyspace: put.keyspace.clone(),
        ops: vec![BatchOp {
            op: Some(v1::batch_op::Op::Put(put)),
        }],
        durability: ARCHIVED,
        ..BatchRequest::default()
    };
    put.durability = ARCHIVED;
    let status = client.batch(batch(put.clone())).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    put.durability = Durability::Unspecified as i32;
    let result = client.batch(batch(put)).await.unwrap().into_inner();
    assert_eq!(result.achieved_durability(), Durability::Archived);
    assert_archive_through(node, &result.version.unwrap()).await;
}

async fn client(owner: &RunningNode) -> StrataDataClient<tonic::transport::Channel> {
    StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap()
}

// I2: immediately after acknowledgement, the trusted prefix through the version
// must already be readable verbatim, including each preceding committed entry.
async fn assert_archive_through(node: &RunningNode, version: &DocumentVersion) {
    let env = node.env();
    let store = env.primary_store();
    let ctx = node.context();
    let (head, _) = load_head(store, &ctx.partition_id).await.unwrap();
    let mut reader = ArchiveReader::open(
        store,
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
        .read(LogPosition(1), usize::try_from(version.position).unwrap())
        .await
        .unwrap();
    let mut verified = 0;
    loop {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("ARCHIVED returned before the trusted prefix was readable");
        };
        for frame in segment.runs().iter().flat_map(SegmentRun::frames) {
            let (header, entry) = stle_to_log_entry(&frame).unwrap();
            assert_eq!(entry, journal[verified]);
            verified += 1;
            if header.position.0 == version.position {
                assert_eq!(header.epoch.0, version.epoch);
                assert_eq!(verified, journal.len());
                return;
            }
        }
    }
}

#[tokio::test]
async fn archived_retry_fails_after_its_live_segment_expires() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.unwrap();
    let version = put_document(&node, "expired").await;
    let request = PutRequest {
        durability: ARCHIVED,
        ..put_request("expired")
    };
    assert_deduplicated(&node, request.clone(), &version).await;
    let segment = segment_containing(&node, &version).await;

    // A newer segment lands before retention removes the original slot.
    let mut rpc = client(&node).await;
    let newer = PutRequest {
        durability: ARCHIVED,
        ..put_request("retained")
    };
    let newer_version = rpc
        .put(newer.clone())
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    node.env().primary_store().delete(&segment).await.unwrap();

    let status = rpc.put(request).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_deduplicated(&node, newer, &newer_version).await;
    let owner = node.context().owner_store().await.unwrap();
    assert_eq!(
        owner.lock().await.applied_position(),
        LogPosition(newer_version.position)
    );
    node.shutdown().await.unwrap();
}

async fn segment_containing(node: &RunningNode, version: &DocumentVersion) -> ObjectPath {
    let env = node.env();
    let store = env.primary_store();
    let (head, _) = load_head(store, "p0").await.unwrap();
    let node_epoch = env.local_node_epoch("node-a").unwrap().get();
    let mut reader = ArchiveReader::open(store, "p0", head.retention_class, "node-a", node_epoch)
        .await
        .unwrap();
    loop {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("expected an acknowledged write in the archive");
        };
        let position = LogPosition(version.position);
        if segment
            .runs()
            .iter()
            .any(|run| (run.index().first_pos..=run.index().last_pos).contains(&position))
        {
            return ObjectPath::parse(format!(
                "gen-{}/segments/p0/standard/node-a/{node_epoch}/{:012}.stsg",
                head.generation, segment.header.sequence,
            ))
            .unwrap();
        }
    }
}

#[tokio::test]
async fn stopped_uploader_acknowledges_a_covered_retry_and_rejects_new_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.unwrap();
    let mut client = client(&node).await;
    let request = |key| PutRequest {
        durability: ARCHIVED,
        ..put_request(key)
    };
    let original = client
        .put(request("covered"))
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    let env = node.env();
    let store = env.primary_store();
    let (head, _) = load_head(store, "p0").await.unwrap();
    let node_epoch = env.local_node_epoch("node-a").unwrap().get();
    let mut reader = ArchiveReader::open(store, "p0", head.retention_class, "node-a", node_epoch)
        .await
        .unwrap();
    let sequence = loop {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("expected the acknowledged write in the archive");
        };
        if segment
            .runs()
            .iter()
            .any(|run| run.index().last_pos == LogPosition(original.position))
        {
            break segment.header.sequence;
        }
    };
    let conflict = ObjectPath::parse(format!(
        "gen-{}/segments/p0/standard/node-a/{node_epoch}/{:012}.stsg",
        head.generation,
        sequence + 1,
    ))
    .unwrap();
    store
        .put(
            &conflict,
            Bytes::from_static(b"conflicting segment"),
            PutMode::Create,
        )
        .await
        .unwrap();

    // The second write commits and encounters a fatal collision while archiving.
    let status = client.put(request("collision")).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert!(
        status
            .message()
            .contains("stopped after mutation committed")
    );
    assert_deduplicated(&node, request("covered"), &original).await;
    let owner = node.context().owner_store().await.unwrap();
    let committed = owner.lock().await.applied_position();
    let status = client.put(request("new")).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(owner.lock().await.applied_position(), committed);
    node.shutdown().await.unwrap();
}
