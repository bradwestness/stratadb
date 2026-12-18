use strata_node::archive::UploadError;
use strata_node::repl::STLE_FLAG_STAGED_A5;
use strata_substrate::StoreError;

use super::*;

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[test]
fn staged_standby_lands_the_barrier_before_serving_and_keeps_the_uploader() {
    recovery_runtime().block_on(check_standby_takeover(true));
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn occupied_successor_stream_leaves_the_claim_unactivated_and_stops_renewal() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let previous = put_document(&owner, "protected-prefix").await;
    let mut candidate = protected_config("node-b", dir.path());
    candidate.network.staged_a5 = true;
    let standby = RunningNode::start(candidate).await.unwrap();
    let env = standby.env();
    let boot = env.local_node_epoch("node-b").unwrap();
    let primary = env.primary_store();
    let occupied = ObjectPath::parse(format!(
        "gen-1/segments/p0/standard/node-b/{boot}/000000000001.stsg"
    ))
    .unwrap();
    primary
        .put(&occupied, Bytes::from_static(b"occupied"), PutMode::Create)
        .await
        .unwrap();
    owner.shutdown().await.unwrap();
    renew_other_boot(&standby, "node-a").await;

    let ctx = standby.context();
    let mut stopping = ctx.subscribe_shutdown();
    tokio::time::timeout(
        Duration::from_secs(10),
        stopping.wait_for(|stopping| *stopping),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!ctx.is_ready());
    assert!(ctx.owner_store().await.is_none());
    let (head, _) = load_head(primary, "p0").await.unwrap();
    assert_eq!(head.owner, "node-b");
    assert_eq!(head.owner_node_epoch, boot.get());
    assert!(head.sealed_recovery_required && !head.activated);
    let legacy = degraded_segment_path(
        "p0",
        head.epoch,
        LogPosition(1),
        LogPosition(previous.position + 1),
    )
    .unwrap();
    assert!(matches!(
        primary.get(&legacy, None).await,
        Err(StoreError::NotFound(_))
    ));
    let err = tokio::time::timeout(Duration::from_secs(5), standby.shutdown())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<UploadError>(),
        Some(UploadError::SlotOccupied(path)) if path == &occupied
    ));
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn occupied_live_slot_stops_the_recovered_owner() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    put_document(&owner, "protected-prefix").await;
    let mut candidate = protected_config("node-b", dir.path());
    candidate.network.staged_a5 = true;
    let standby = RunningNode::start(candidate).await.unwrap();
    owner.shutdown().await.unwrap();
    renew_other_boot(&standby, "node-a").await;
    wait_for_owner(&standby).await;
    assert_live_collision_stops_owner(standby).await;
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn protected_fallback_reuses_the_intact_restart_uploader() {
    let dir = tempfile::tempdir().unwrap();
    let config = || {
        let mut config = protected_config("node-a", dir.path());
        config.network.staged_a5 = true;
        config
    };
    let owner = RunningNode::start(config()).await.unwrap();
    let missing = put_document(&owner, "missing-legacy-copy").await;
    let prior = put_document(&owner, "retained-legacy-copy").await;
    let old_boot = owner.env().local_node_epoch("node-a").unwrap();
    let pos = LogPosition(missing.position);
    let path = degraded_segment_path("p0", Epoch(missing.epoch), pos, pos).unwrap();
    owner.env().primary_store().delete(&path).await.unwrap();
    owner.shutdown().await.unwrap();

    let recovered = RunningNode::start(config()).await.unwrap();
    wait_for_owner(&recovered).await;
    let (head, _) = load_head(recovered.env().primary_store(), "p0")
        .await
        .unwrap();
    assert_eq!(head.epoch, Epoch(prior.epoch + 1));
    assert!(head.owner_node_epoch > old_boot.get());
    assert!(head.activated);
    assert_staged_through(
        &recovered,
        &head,
        LogPosition(prior.position + 1),
        StleKind::Barrier,
    )
    .await;
    let mut client = StrataDataClient::connect(recovered.endpoint_uri())
        .await
        .unwrap();
    let retry = client
        .put(put_request("missing-legacy-copy"))
        .await
        .unwrap()
        .into_inner();
    assert!(retry.deduplicated);
    assert_eq!(retry.version, Some(missing));
    assert_live_collision_stops_owner(recovered).await;
}

async fn assert_live_collision_stops_owner(node: RunningNode) {
    let (before, _) = load_head(node.env().primary_store(), "p0").await.unwrap();
    let occupied = ObjectPath::parse(format!(
        "gen-1/segments/p0/standard/{}/{}/000000000002.stsg",
        before.owner, before.owner_node_epoch
    ))
    .unwrap();
    let primary = node.env().primary_store();
    primary
        .put(&occupied, Bytes::from_static(b"occupied"), PutMode::Create)
        .await
        .unwrap();
    let ctx = node.context();
    assert!(ctx.is_ready());
    let mut stopping = ctx.subscribe_shutdown();
    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let result = client.put(put_request("collides-after-activation")).await;
    assert!(result.is_err());
    tokio::time::timeout(
        Duration::from_secs(5),
        stopping.wait_for(|stopping| *stopping),
    )
    .await
    .expect("the fatal upload signals shutdown without an explicit stop")
    .unwrap();
    assert!(!ctx.is_ready());
    let (after, _) = load_head(primary, "p0").await.unwrap();
    assert_eq!(after, before);
    let err = tokio::time::timeout(Duration::from_secs(5), node.shutdown())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<UploadError>(),
        Some(UploadError::SlotOccupied(path)) if path == &occupied
    ));
}

pub(super) async fn assert_staged_through(
    node: &RunningNode,
    head: &PartitionHead,
    through: LogPosition,
    kind: StleKind,
) {
    let mut reader = ArchiveReader::open(
        node.env().primary_store(),
        &head.partition_id,
        head.retention_class,
        &head.owner,
        head.owner_node_epoch,
    )
    .await
    .unwrap();
    for _ in 0..through.0 {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("startup or acknowledgement returned before the staged frame landed");
        };
        for frame in segment.runs().iter().flat_map(SegmentRun::frames) {
            let entry = decode_stle(&frame).unwrap().header;
            if entry.position == through {
                assert_eq!(entry.epoch, head.epoch);
                assert_eq!(entry.kind, kind);
                assert_eq!(entry.flags, STLE_FLAG_STAGED_A5);
                return;
            }
        }
    }
    panic!("the staged position is missing from the successor stream");
}
