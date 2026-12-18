use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_node::coord::RetentionClass;
use strata_node::repl::{STLE_FLAG_STAGED_A5, degraded_segment_path};
use strata_proto::v1::Durability;
use strata_server::ProtectedArchiveConfig;
use strata_substrate::{PutMode, StoreError};

use super::*;

fn staged_config(root: &Path) -> ServerConfig {
    let mut cfg = dev_config("node-a".to_owned(), "zone-a".to_owned(), root, false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.staged_a5 = true;
    cfg.network.protected_archive = Some(ProtectedArchiveConfig {
        generation: NonZeroU64::MIN,
        retention_classes: BTreeSet::from([RetentionClass::Standard]),
        historical: Vec::new(),
    });
    cfg
}

async fn reader(node: &RunningNode) -> ArchiveReader<'_, impl ObjectStore> {
    let env = node.env();
    let ctx = node.context();
    ArchiveReader::open(
        env.primary_store(),
        &ctx.partition_id,
        RetentionClass::Standard,
        &ctx.node_id,
        env.local_node_epoch(&ctx.node_id).unwrap().get(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn live_staged_a5_publishes_each_mutation_after_its_shared_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let node = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let mut bootstrap = reader(&node).await;
    let ArchiveStep::Segment(first) = bootstrap.next().await.unwrap() else {
        panic!("the first barrier must land before startup returns")
    };
    let [run] = first.runs() else {
        panic!("one activation run")
    };
    let frame = decode_stle(&run.frames().next().unwrap()).unwrap();
    assert_eq!(frame.header.position, LogPosition(1));
    assert_eq!(frame.header.kind, StleKind::Barrier);
    assert_eq!(frame.header.flags, STLE_FLAG_STAGED_A5);
    drop(bootstrap);
    let replicated = put_document(&node, "replicated").await;
    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let mut archived = put_request("archived");
    archived.durability = Durability::Archived.into();
    let response = client.put(archived.clone()).await.unwrap().into_inner();
    assert_eq!(response.achieved_durability(), Durability::Archived);
    let latest = response.version.unwrap();
    assert_eq!(
        client.put(archived).await.unwrap().into_inner().version,
        Some(latest)
    );

    let (head, _) = load_head(node.env().primary_store(), &node.context().partition_id)
        .await
        .unwrap();
    assert_eq!(
        head.owner_history[&head.epoch.0].last_position,
        Some(LogPosition(latest.position))
    );
    let mut reader = reader(&node).await;
    let mut points = Vec::new();
    let mut staged = Vec::new();
    for _ in 0..latest.position {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("acknowledged archive is readable immediately")
        };
        for frame in segment.runs().iter().flat_map(SegmentRun::frames) {
            let decoded = decode_stle(&frame).unwrap();
            points.push(decoded.header.position.0);
            if decoded.header.flags & STLE_FLAG_STAGED_A5 != 0
                && decoded.header.kind == StleKind::Write
            {
                staged.push(decoded.header.position.0);
            }
        }
        if points.last().copied() == Some(latest.position) {
            break;
        }
    }
    assert_eq!(points, (1..=latest.position).collect::<Vec<_>>());
    assert_eq!(staged, [replicated.position, latest.position]);
    drop(reader);
    tokio::time::timeout(Duration::from_secs(5), node.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn staged_restart_preserves_the_verified_prefix_and_lands_its_new_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let first = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let first_boot = first.env().local_node_epoch("node-a").unwrap();
    let prior = put_document(&first, "prior").await;
    first.shutdown().await.unwrap();

    let restarted = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let env = restarted.env();
    assert!(env.local_node_epoch("node-a").unwrap() > first_boot);
    let (head, _) = load_head(env.primary_store(), "p0").await.unwrap();
    let barrier = LogPosition(prior.position + 1);
    assert_eq!(head.epoch, Epoch(prior.epoch + 1));
    assert_eq!(
        head.owner_history[&head.epoch.0].last_position,
        Some(barrier)
    );
    let mut restart_stream = reader(&restarted).await;
    let ArchiveStep::Segment(first_slot) = restart_stream.next().await.unwrap() else {
        panic!("restart must land its activation barrier before serving")
    };
    let [run] = first_slot.runs() else {
        panic!("verified old prefix should already be covered")
    };
    let frames = run.frames().collect::<Vec<_>>();
    let [frame] = frames.as_slice() else {
        panic!("only the new barrier requires upload")
    };
    let decoded = decode_stle(frame).unwrap();
    assert_eq!(decoded.header.position, barrier);
    assert_eq!(decoded.header.prev_epoch, Epoch(prior.epoch));
    assert_eq!(decoded.header.kind, StleKind::Barrier);
    assert_eq!(decoded.header.flags, STLE_FLAG_STAGED_A5);
    drop(restart_stream);

    let mut client = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    let retry = PutRequest {
        durability: Durability::Archived.into(),
        ..put_request("prior")
    };
    let old = client.put(retry).await.unwrap().into_inner();
    assert_eq!(old.achieved_durability(), Durability::Archived);
    assert!(old.deduplicated);
    assert_eq!(old.version, Some(prior));
    let new = put_document(&restarted, "after-restart").await;
    assert_eq!(new.position, barrier.0 + 1);
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_slot_collision_keeps_live_staged_a5_unpublished() {
    let dir = tempfile::tempdir().unwrap();
    let node = RunningNode::start(staged_config(dir.path())).await.unwrap();
    let ctx = node.context();
    let env = node.env();
    let (before, _) = load_head(env.primary_store(), &ctx.partition_id)
        .await
        .unwrap();
    let first = wait_for_first_segment(reader(&node).await).await;
    assert_eq!(first.header.sequence, 1);
    let boot = env.local_node_epoch(&ctx.node_id).unwrap().get();
    let occupied = ObjectPath::parse(format!(
        "gen-1/segments/p0/standard/node-a/{boot}/000000000002.stsg"
    ))
    .unwrap();
    env.primary_store()
        .put(&occupied, Bytes::from_static(b"occupied"), PutMode::Create)
        .await
        .unwrap();

    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let error = client.put(put_request("blocked")).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    let detail = strata_proto::decode_error_detail(error.details()).unwrap();
    assert_eq!(detail.info.unwrap().reason, "NO_QUORUM");
    let (after, _) = load_head(env.primary_store(), &ctx.partition_id)
        .await
        .unwrap();
    assert_eq!(after, before);
    let position = LogPosition(2);
    let legacy =
        degraded_segment_path(&ctx.partition_id, before.epoch, position, position).unwrap();
    assert!(matches!(
        env.primary_store().get(&legacy, None).await,
        Err(StoreError::NotFound(_))
    ));
    let failure = tokio::time::timeout(Duration::from_secs(5), node.shutdown())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        failure.downcast_ref::<strata_node::archive::UploadError>(),
        Some(strata_node::archive::UploadError::SlotOccupied(path)) if path == &occupied
    ));
}

#[tokio::test]
async fn staged_a5_requires_a_protected_archive_policy() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = staged_config(dir.path());
    config.network.protected_archive = None;
    let Err(error) = RunningNode::start(config).await else {
        panic!("staged A5 must require protection")
    };
    assert!(error.to_string().contains("network.protected_archive"));
}
