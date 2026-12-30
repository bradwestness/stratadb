use std::num::NonZeroU64;

use strata_node::archive::SegmentFence;
use strata_node::coord::{
    ArchiveFenceRef, HeadCasOutcome, LivenessRenewer, PartitionHead, RetentionClass,
    cas_update_head, place_archive_fence, reserve_boot_incarnation,
};
use strata_node::repl::degraded_segment_path;
use strata_proto::v1::{Durability, GetRequest, ReadConsistency};
use strata_server::ProtectedArchiveConfig;
use strata_substrate::{Clock, PutMode};

use super::*;

#[path = "protected_takeover/shared.rs"]
mod shared;
#[path = "protected_takeover/staged.rs"]
mod staged;

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[test]
fn standby_recovers_protected_archives_and_serves_the_partition() {
    recovery_runtime().block_on(check_standby_takeover(false));
}

fn recovery_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
}

async fn check_standby_takeover(staged: bool) {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let request = PutRequest {
        durability: Durability::Archived as i32,
        ..put_request("before-takeover")
    };
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let written = client.put(request.clone()).await.unwrap().into_inner();
    assert_eq!(written.achieved_durability(), Durability::Archived);
    let old_epoch = written.version.as_ref().unwrap().epoch;

    let mut config = protected_config("node-b", dir.path());
    config.network.staged_a5 = staged;
    let standby = RunningNode::start(config).await.unwrap();
    assert!(standby.context().owner_store().await.is_none());
    owner.shutdown().await.unwrap();

    let env = standby.env();
    let primary = env.primary_store();
    delete_legacy_a5_uploads(primary).await;
    renew_other_boot(&standby, "node-a").await;

    wait_for_owner(&standby).await;
    let (head, _) = load_head(primary, "p0").await.unwrap();
    assert_eq!(head.epoch, Epoch(old_epoch + 1));
    assert!(head.activated);
    if staged {
        let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
        staged::assert_staged_through(&standby, &head, barrier, StleKind::Barrier).await;
    }

    let mut client = StrataDataClient::connect(standby.endpoint_uri())
        .await
        .unwrap();
    assert_document(&mut client, &request).await;
    let replay = client.put(request).await.unwrap().into_inner();
    assert!(replay.deduplicated);
    assert_eq!(replay.version, written.version);
    let fresh = client
        .put(PutRequest {
            durability: Durability::Archived as i32,
            ..put_request("after-takeover")
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fresh.achieved_durability(), Durability::Archived);
    let version = fresh.version.unwrap();
    assert_eq!(version.epoch, head.epoch.0);
    if staged {
        staged::assert_staged_through(
            &standby,
            &head,
            LogPosition(version.position),
            StleKind::Write,
        )
        .await;
    }
    standby.shutdown().await.unwrap();
}

async fn assert_document(
    client: &mut StrataDataClient<tonic::transport::Channel>,
    request: &PutRequest,
) {
    let document = client
        .get(GetRequest {
            keyspace: request.keyspace.clone(),
            key: request.key.clone(),
            consistency: ReadConsistency::Linearizable as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner()
        .document
        .unwrap();
    assert_eq!(document.json.as_ref(), DOCUMENT);
}

async fn delete_legacy_a5_uploads(primary: &impl ObjectStore) {
    let prefix = ObjectPath::parse("partitions/p0/degraded").unwrap();
    let objects = primary.list(Some(&prefix), None).await.unwrap();
    assert_ne!(objects, []);
    for object in objects {
        primary.delete(&object.path).await.unwrap();
    }
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn owner_recovers_protected_archives_on_a_replacement_journal() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(protected_config("node-a", dir.path()))
        .await
        .unwrap();
    let request = PutRequest {
        durability: Durability::Archived as i32,
        ..put_request("before-journal-loss")
    };
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let written = client.put(request.clone()).await.unwrap().into_inner();
    assert_eq!(written.achieved_durability(), Durability::Archived);
    let version = written.version.unwrap();
    let old_boot = owner.env().local_node_epoch("node-a").unwrap();
    owner.shutdown().await.unwrap();

    let mut cfg = protected_config("node-a", dir.path());
    cfg.substrate.log.as_mut().unwrap().path = dir.path().join("replacement-journal");
    let restarted = RunningNode::start(cfg).await.unwrap();
    wait_for_owner(&restarted).await;
    let env = restarted.env();
    let (head, _) = load_head(env.primary_store(), "p0").await.unwrap();
    assert!(head.activated);
    assert_eq!(head.epoch, Epoch(version.epoch + 1));
    let boot = env.local_node_epoch("node-a").unwrap();
    assert!(boot > old_boot);
    assert_eq!(head.owner_node_epoch, boot.get());

    let mut client = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_document(&mut client, &request).await;
    let replay = client.put(request).await.unwrap().into_inner();
    assert!(replay.deduplicated);
    assert_eq!(replay.version, Some(version));
    restarted.shutdown().await.unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn protected_owner_with_an_intact_journal_activates_during_startup() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(protected_config("node-a", dir.path()))
        .await
        .unwrap();
    let request = put_request("intact-journal");
    put_document(&owner, &request.idempotency_key).await;
    owner.shutdown().await.unwrap();

    let restarted = RunningNode::start(protected_config("node-a", dir.path()))
        .await
        .unwrap();
    assert!(restarted.context().is_ready());
    assert!(restarted.context().owner_store().await.is_some());
    let mut client = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_document(&mut client, &request).await;
    restarted.shutdown().await.unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn owner_resumes_an_ordinary_claim_with_an_a5_only_tail() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config("node-a", dir.path());
    cfg.network.require_degraded_archive = false;
    let owner = RunningNode::start(cfg).await.unwrap();
    fence_shared_archive_after_barrier(&owner).await;
    let request = put_request("a5-only-tail");
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let written = client.put(request.clone()).await.unwrap().into_inner();
    assert_eq!(written.achieved_durability(), Durability::Replicated);
    let version = written.version.unwrap();
    let (head, _) = load_head(owner.env().primary_store(), "p0").await.unwrap();
    assert_eq!(
        head.owner_history[&version.epoch].last_position,
        Some(LogPosition(version.position))
    );
    owner.shutdown().await.unwrap();

    let standby = RunningNode::start(config("node-b", dir.path()))
        .await
        .unwrap();
    renew_other_boot(&standby, "node-a").await;
    let claimed = publish_pending_claim(&standby, version.position, false).await;
    standby.shutdown().await.unwrap();

    let restarted = RunningNode::start(protected_config("node-b", dir.path()))
        .await
        .unwrap();
    assert!(restarted.context().is_ready());
    let (head, _) = load_head(restarted.env().primary_store(), "p0")
        .await
        .unwrap();
    assert!(head.activated);
    assert_eq!(head.epoch, Epoch(claimed.epoch.0 + 1));
    assert_eq!(
        head.owner_node_epoch,
        restarted.env().local_node_epoch("node-b").unwrap().get()
    );
    let mut client = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_document(&mut client, &request).await;
    restarted.shutdown().await.unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn owner_recovers_an_ordinary_claim_from_protected_archives_after_a5_loss() {
    check_ordinary_claim_after_a5_loss(LostA5Uploads::All).await;
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn owner_recovers_an_ordinary_claim_with_a_gap_in_a5_uploads() {
    check_ordinary_claim_after_a5_loss(LostA5Uploads::Barrier).await;
}

enum LostA5Uploads {
    All,
    Barrier,
}

async fn check_ordinary_claim_after_a5_loss(lost: LostA5Uploads) {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let request = PutRequest {
        durability: Durability::Archived as i32,
        ..put_request("before-a5-loss")
    };
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let written = client.put(request.clone()).await.unwrap().into_inner();
    assert_eq!(written.achieved_durability(), Durability::Archived);
    let version = written.version.unwrap();
    owner.shutdown().await.unwrap();

    let standby = RunningNode::start(config("node-b", dir.path()))
        .await
        .unwrap();
    renew_other_boot(&standby, "node-a").await;
    let claimed = publish_pending_claim(&standby, version.position, false).await;
    let primary = standby.env().primary_store();
    match lost {
        LostA5Uploads::All => delete_legacy_a5_uploads(primary).await,
        LostA5Uploads::Barrier => {
            let epoch = Epoch(version.epoch);
            let barrier = LogPosition(1);
            let mutation = LogPosition(version.position);
            assert_eq!(mutation, LogPosition(2));
            let barrier_path = degraded_segment_path("p0", epoch, barrier, barrier).unwrap();
            let mutation_path = degraded_segment_path("p0", epoch, mutation, mutation).unwrap();
            primary.head(&barrier_path).await.unwrap();
            primary.delete(&barrier_path).await.unwrap();
            primary.head(&mutation_path).await.unwrap();
        }
    }
    standby.shutdown().await.unwrap();

    let restarted = RunningNode::start(protected_config("node-b", dir.path()))
        .await
        .unwrap();
    wait_for_owner(&restarted).await;
    let env = restarted.env();
    let (head, _) = load_head(env.primary_store(), "p0").await.unwrap();
    assert!(head.activated);
    assert_eq!(head.epoch, Epoch(claimed.epoch.0 + 1));
    assert_eq!(
        head.owner_node_epoch,
        env.local_node_epoch("node-b").unwrap().get()
    );
    assert!(head.owner_history[&claimed.epoch.0].is_abandoned());

    let mut client = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    assert_document(&mut client, &request).await;
    let replay = client.put(request).await.unwrap().into_inner();
    assert!(replay.deduplicated);
    assert_eq!(replay.achieved_durability(), Durability::Archived);
    assert_eq!(replay.version, Some(version));
    restarted.shutdown().await.unwrap();
}

async fn fence_shared_archive_after_barrier(owner: &RunningNode) {
    let env = owner.env();
    let primary = env.primary_store();
    let (head, _) = load_head(primary, "p0").await.unwrap();
    let boot = env.local_node_epoch("node-a").unwrap().get();
    let reader = ArchiveReader::open(primary, "p0", head.retention_class, "node-a", boot)
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), wait_for_first_segment(reader))
        .await
        .unwrap();
    let sequence = first.header.sequence + 1;
    let fence = SegmentFence {
        fenced_node_epoch: boot,
        sequence,
        fenced_by_epoch: head.epoch.0 + 1,
        created_at_ms: 0,
    };
    let path = ObjectPath::parse(format!(
        "gen-{}/segments/p0/standard/node-a/{boot}/{sequence:012}.stsg",
        head.generation
    ))
    .unwrap();
    primary
        .put(&path, fence.encode().unwrap(), PutMode::Create)
        .await
        .unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn server_restart_recovers_its_pending_sealed_claim() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let written = put_document(&owner, "before-interrupted-claim").await;
    owner.shutdown().await.unwrap();

    let standby = RunningNode::start(config("node-b", dir.path()))
        .await
        .unwrap();
    renew_other_boot(&standby, "node-a").await;
    let claimed = publish_pending_claim(&standby, written.position, true).await;
    standby.shutdown().await.unwrap();

    let restarted = RunningNode::start(protected_config("node-b", dir.path()))
        .await
        .unwrap();
    wait_for_owner(&restarted).await;
    let env = restarted.env();
    let (head, _) = load_head(env.primary_store(), "p0").await.unwrap();
    assert_eq!(head.epoch, Epoch(claimed.epoch.0 + 1));
    assert_eq!(
        head.owner_node_epoch,
        env.local_node_epoch("node-b").unwrap().get()
    );
    assert!(head.activated);
    assert!(head.owner_history[&claimed.epoch.0].is_abandoned());
    restarted.shutdown().await.unwrap();
}

async fn publish_pending_claim(
    standby: &RunningNode,
    position: u64,
    sealed: bool,
) -> PartitionHead {
    let env = standby.env();
    let primary = env.primary_store();
    let (head, token) = load_head(primary, "p0").await.unwrap();
    let boot = env.local_node_epoch("node-b").unwrap();
    let mut claimed = head
        .next_takeover_with_node_epoch(
            "node-b",
            boot.get(),
            head.revision + 1,
            Some(ArchiveFenceRef {
                survivor_node: head.owner.clone(),
                next_seq: position + 1,
            }),
        )
        .unwrap();
    claimed.sealed_recovery_required = sealed;
    assert!(matches!(
        cas_update_head(primary, &token, &claimed).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    place_archive_fence(
        primary,
        "p0",
        claimed.archive_fence.as_ref().unwrap(),
        "node-b",
        claimed.epoch,
    )
    .await
    .unwrap();
    claimed
}

async fn renew_other_boot(node: &RunningNode, previous_owner: &str) {
    let env = node.env();
    let boot = reserve_boot_incarnation(env.primary_store(), previous_owner, env.clock().wall())
        .await
        .unwrap();
    let mut renewer =
        LivenessRenewer::new(previous_owner, "a", "http://127.0.0.1:9000", boot.get()).unwrap();
    renewer.renew(env.as_ref()).await.unwrap();
}

fn config(node: &str, dir: &Path) -> ServerConfig {
    let mut cfg = dev_config(node.to_owned(), node.to_owned(), dir, false);
    cfg.substrate.log.as_mut().unwrap().path = dir.join(node);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.initial_owner = Some("node-a".to_owned());
    cfg.network.require_degraded_archive = true;
    cfg
}

fn protected_config(node: &str, dir: &Path) -> ServerConfig {
    let mut cfg = config(node, dir);
    cfg.network.protected_archive = Some(ProtectedArchiveConfig {
        generation: NonZeroU64::MIN,
        retention_classes: [RetentionClass::Standard].into(),
        historical: Vec::new(),
    });
    cfg
}

async fn wait_for_owner(node: &RunningNode) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !node.context().is_ready() || node.context().owner_store().await.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("node installs the recovered document store and becomes ready");
}
