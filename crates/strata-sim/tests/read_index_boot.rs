//! Owner read-index checks for boot retirement and durable A5 acknowledgements.

use std::{
    future::{Future, pending},
    num::{NonZeroU64, NonZeroUsize},
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use strata_keys::{KeyElement, encode_tuple};
use strata_node::{
    archive::{ArchivePartition, SegmentUploader, UploaderConfig},
    coord::{A5ArchiveMode, CoordError, LivenessRenewer, PartitionHead, create_head, load_head},
    doc::{DocError, DocStoreConfig, JournalUploadQueue, PartitionDocumentStore, PutRequest},
    repl::{PartitionOwner, ReconfigPolicy, ReplError, ReplicaState},
};
use strata_sim::{
    PeerHandler, PeerResponseFuture, SimCluster, SimEnv, SimLogDevice, SimObjectStore,
};
use strata_substrate::{DurabilityClass, Env, LogPoint, LogPosition, Redundancy};
use tokio::sync::Mutex;

#[path = "read_index_boot/paused_head.rs"]
mod paused_head;
use paused_head::PausedHeadEnv;

async fn publish_boot(env: &impl Env, incarnation: u64) {
    LivenessRenewer::new("owner", "zone-a", "http://127.0.0.1:7000", incarnation)
        .unwrap()
        .renew(env)
        .await
        .unwrap();
}

async fn open_owner(env: &impl Env, replicas: &[&str]) -> PartitionOwner {
    let initial = PartitionHead::initial(
        "p0",
        "owner",
        replicas.iter().map(ToString::to_string).collect(),
        1,
    )
    .unwrap();
    let token = create_head(env.primary_store(), &initial).await.unwrap();
    let replica = ReplicaState::open("p0", env.log_device().unwrap())
        .await
        .unwrap();
    publish_boot(env, 1).await;
    PartitionOwner::new("owner", initial, token, Arc::new(replica)).unwrap()
}

#[tokio::test]
async fn degraded_read_index_rejects_a_superseded_boot_with_an_unchanged_head() {
    let store = Arc::new(SimObjectStore::new(1, Redundancy::MultiZone));
    let env =
        SimEnv::for_node("owner", "zone-a", 2, &store, true).with_boot_incarnation(NonZeroU64::MIN);
    let mut owner = open_owner(&env, &["owner"]).await;
    owner.recover_and_activate(&env).await.unwrap();
    assert_eq!(owner.head().owner_node_epoch, 1);
    let before = load_head(env.primary_store(), "p0").await.unwrap();
    assert_eq!(owner.read_index(&env).await.unwrap(), owner.commit_index());

    publish_boot(&env, 2).await;
    assert_eq!(load_head(env.primary_store(), "p0").await.unwrap(), before);
    assert!(matches!(
        owner.read_index(&env).await,
        Err(ReplError::Coord(CoordError::SupersededBoot { boot: 1, .. }))
    ));
    assert!(matches!(
        owner.read_index(&env).await,
        Err(ReplError::SteppedDown)
    ));
}

struct Follower {
    replica: ReplicaState,
    log: Arc<SimLogDevice>,
}

impl PeerHandler for Follower {
    fn handle(&self, _from: &str, method: &str, payload: bytes::Bytes) -> PeerResponseFuture<'_> {
        let method = method.to_owned();
        Box::pin(async move {
            self.replica
                .dispatch_rpc(self.log.as_ref(), &method, &payload)
                .await
        })
    }
}

async fn open_rf2() -> (SimCluster, PausedHeadEnv, PartitionOwner) {
    let mut cluster = SimCluster::new(3, Redundancy::MultiZone);
    let node = cluster
        .add_node("owner", "zone-a", DurabilityClass::Node, None)
        .unwrap();
    let follower = cluster
        .add_node("peer", "zone-b", DurabilityClass::Node, None)
        .unwrap();
    let log = Arc::clone(follower.env().sim_log().unwrap());
    let replica = ReplicaState::open("p0", log.as_ref()).await.unwrap();
    cluster
        .network()
        .set_handler("peer", Arc::new(Follower { replica, log }));
    let env = PausedHeadEnv::new(node.into_parts().1.with_boot_incarnation(NonZeroU64::MIN));
    let mut owner = open_owner(&env, &["owner", "peer"]).await;
    owner.recover_and_activate(&env).await.unwrap();
    assert_eq!(owner.head().owner_node_epoch, 1);
    cluster.network().cut_zone("zone-b");
    (cluster, env, owner)
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

const PEER_TIMEOUT: Duration = Duration::from_millis(100);

fn shrink_policy() -> ReconfigPolicy {
    ReconfigPolicy {
        peer_ack_timeout: PEER_TIMEOUT,
        retry_backoff: PEER_TIMEOUT,
        ..ReconfigPolicy::default()
    }
}

#[tokio::test]
async fn read_timeout_does_not_publish_a_shrink_from_a_superseded_boot() {
    let (cluster, env, mut owner) = open_rf2().await;
    let before = load_head(env.primary_store(), "p0").await.unwrap();
    let policy = shrink_policy();
    let mut read = pin!(owner.read_index_with_shrink(&env, &policy));
    assert!(poll_once(read.as_mut()).is_pending());

    publish_boot(&env, 2).await;
    cluster.world_clock().advance(PEER_TIMEOUT);
    assert!(matches!(
        read.await,
        Err(ReplError::Coord(CoordError::SupersededBoot { boot: 1, .. }))
    ));
    assert_eq!(load_head(env.primary_store(), "p0").await.unwrap(), before);
}

#[tokio::test]
async fn read_timeout_rechecks_boot_after_legacy_shrink_publication() {
    let (cluster, env, mut owner) = open_rf2().await;
    let policy = shrink_policy();
    let mut read = pin!(owner.read_index_with_shrink(&env, &policy));
    assert!(poll_once(read.as_mut()).is_pending());
    env.primary_store().pause_next_update();
    cluster.world_clock().advance(PEER_TIMEOUT);
    assert!(poll_once(read.as_mut()).is_pending());

    let shrink = load_head(env.primary_store(), "p0").await.unwrap();
    assert!(shrink.0.degraded);
    assert!(!shrink.0.activated);
    assert_eq!(shrink.0.a5_archive_mode(), A5ArchiveMode::Legacy);
    publish_boot(&env, 2).await;
    env.primary_store().release_update();
    assert!(matches!(
        read.await,
        Err(ReplError::Coord(CoordError::SupersededBoot { boot: 1, .. }))
    ));
    assert_eq!(load_head(env.primary_store(), "p0").await.unwrap(), shrink);
}

#[tokio::test]
async fn legacy_shrink_rechecks_boot_before_publishing_activation() {
    let (cluster, env, mut owner) = open_rf2().await;
    let policy = shrink_policy();
    let mut read = pin!(owner.read_index_with_shrink(&env, &policy));
    assert!(poll_once(read.as_mut()).is_pending());
    env.primary_store().pause_next_upload();
    cluster.world_clock().advance(PEER_TIMEOUT);
    assert!(poll_once(read.as_mut()).is_pending());

    let shrink = load_head(env.primary_store(), "p0").await.unwrap();
    assert!(shrink.0.degraded && !shrink.0.activated);
    publish_boot(&env, 2).await;
    env.primary_store().release_update();
    assert!(matches!(
        read.await,
        Err(ReplError::Coord(CoordError::SupersededBoot { boot: 1, .. }))
    ));
    assert_eq!(load_head(env.primary_store(), "p0").await.unwrap(), shrink);
}

#[tokio::test]
async fn staged_shrink_rechecks_boot_before_publishing_activation() {
    let (cluster, env, owner) = open_rf2().await;
    let env = Arc::new(env);
    let partition = ArchivePartition::parse("p0").unwrap();
    let tick = Duration::from_millis(25);
    let config = UploaderConfig {
        generation: owner.head().generation,
        retention_class: owner.head().retention_class,
        node_id: "owner".into(),
        node_epoch: 1,
        flush_tick: tick,
        max_in_flight: 1,
    };
    let (handle, uploader) =
        SegmentUploader::new_for_partition(Arc::clone(&env), config, partition.clone()).unwrap();
    let (queue, mut receipts) = JournalUploadQueue::new(
        handle,
        partition,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let mut owner = owner
        .with_staged_archive(Arc::new(Mutex::new(queue)))
        .await
        .unwrap();
    let mut upload = pin!(uploader.run_until(pending()));
    let mut receipt = pin!(async { while receipts.next().await.unwrap().is_some() {} });
    let policy = shrink_policy();
    let mut read = pin!(owner.read_index_with_shrink(env.as_ref(), &policy));
    assert!(poll_once(read.as_mut()).is_pending());
    env.primary_store().pause_next_upload();
    cluster.world_clock().advance(PEER_TIMEOUT);
    for _ in 0..40 {
        assert!(poll_once(read.as_mut()).is_pending());
        if env.primary_store().upload_is_paused() {
            break;
        }
        assert!(poll_once(upload.as_mut()).is_pending());
        assert!(poll_once(receipt.as_mut()).is_pending());
        tokio::task::yield_now().await;
        cluster.world_clock().advance(tick);
    }
    assert!(env.primary_store().upload_is_paused());
    let shrink = load_head(env.primary_store(), "p0").await.unwrap();
    assert!(shrink.0.degraded && !shrink.0.activated);
    assert_eq!(
        shrink.0.owner_history[&shrink.0.epoch.0].last_position,
        None
    );
    publish_boot(env.as_ref(), 2).await;
    env.primary_store().release_update();
    assert!(matches!(
        read.await,
        Err(ReplError::Coord(CoordError::SupersededBoot { boot: 1, .. }))
    ));
    assert_eq!(load_head(env.primary_store(), "p0").await.unwrap(), shrink);
}

#[tokio::test]
async fn legacy_a5_read_rejects_the_unapplied_prefix_after_a_canceled_commit() {
    let store = Arc::new(SimObjectStore::new(4, Redundancy::MultiZone));
    let env = PausedHeadEnv::new(
        SimEnv::for_node("owner", "zone-a", 5, &store, true).with_boot_incarnation(NonZeroU64::MIN),
    );
    let owner = open_owner(&env, &["owner"]).await;
    let mut documents =
        PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let before = documents.applied_position();
    let durable = LogPosition(before.0 + 1);
    let key = encode_tuple(&[KeyElement::str("canceled")]).unwrap();
    env.primary_store().pause_next_update();
    {
        let mut put = pin!(documents.put(
            &env,
            PutRequest {
                key: key.clone(),
                json: bytes::Bytes::from_static(br#"{"v":1}"#),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            }
        ));
        assert!(poll_once(put.as_mut()).is_pending());
    }

    let (head, _) = load_head(env.primary_store(), "p0").await.unwrap();
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Legacy);
    assert_eq!(
        head.owner_history[&head.epoch.0].last_position,
        Some(durable)
    );
    assert_eq!(documents.owner().commit_index(), before);
    assert!(matches!(
        documents.confirm_gets(&env).await,
        Err(DocError::Repl(ReplError::EpochNotActivated { .. }))
    ));
    assert!(!documents.owner().is_ready());

    let view = documents.confirm_gets(&env).await.unwrap();
    let read = view.capture(&key).unwrap();
    assert_eq!(read.position(), durable);
    assert_eq!(
        read.resolve().await.unwrap().unwrap().version.position,
        durable
    );
}
