use strata_node::coord::{LivenessRenewer, reserve_boot_incarnation};
use strata_node::repl::{FailoverOutcome, ProtectedTakeoverError};

use crate::env::boot_node;
use crate::runtime::owner_startup::recovery_tests::trimmed::fixture::ServerEnvWithStore;
use crate::runtime::partition_startup::StartupPartition;

use super::super::super::super::activation_write::{
    ActivationFault, ActivationWriteStore, activation_env, attempt_staged_claim,
    interrupt_staged_claim,
};
use super::*;

#[path = "shared/inherited_claim.rs"]
mod inherited_claim;
#[path = "shared/quorum_restart.rs"]
mod quorum_restart;
#[path = "shared/quorum_takeover.rs"]
mod quorum_takeover;
#[path = "shared/quorum_worker.rs"]
mod quorum_worker;
#[path = "shared/unpublished_claim.rs"]
mod unpublished_claim;

#[tokio::test]
async fn shared_only_owner_restarts_after_reclaiming_an_earlier_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, written) = prepare_reclaimed_shared_owner(dir.path()).await;
    assert_restarts_shared_owner(dir.path(), &store, &before, cut, written).await;
}

#[tokio::test]
async fn reclaimed_shared_only_owner_restarts_after_an_interrupted_sealed_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, written) = prepare_reclaimed_shared_owner(dir.path()).await;
    let pending = interrupt_claim(dir.path(), &store, &before, cut).await;
    let recovered = assert_restarts_shared_owner(dir.path(), &store, &pending, cut, written).await;
    assert!(recovered.owner_history[&pending.epoch.0].is_abandoned());
}

async fn activate_peer(
    path: &Path,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    committed: LogPoint,
) -> (PartitionHead, LogPoint) {
    let (env, replica) = open_peer_replica(path).await;
    replica.advance_commit_index(committed.position).await;
    let env = reboot_for_claim(env, store, PEER, ActivationFault::None).await;
    store.delete(&liveness_path(OWNER).unwrap()).await.unwrap();
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = attempt_staged_claim(&replica, env, PEER, before, LogPoint::default())
        .await
        .unwrap()
    else {
        panic!("expected peer to publish a new activation barrier");
    };
    let barrier = LogPoint {
        position: barrier_pos,
        epoch: owner.head().epoch,
    };
    (owner.head().clone(), barrier)
}

async fn open_peer_replica(path: &Path) -> (crate::env::ServerEnv, Arc<ReplicaState>) {
    let mut settings = config(path, PEER);
    settings.network = shared_config(path).network;
    let (_, env) = boot_node(&settings).unwrap().into_parts();
    let replica = ReplicaState::open(PARTITION, env.log_device().unwrap())
        .await
        .unwrap();
    (env, Arc::new(replica))
}

#[tokio::test]
async fn reclaimed_shared_takeover_keeps_its_controller_after_losing_the_activation_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, _) = prepare_reclaimed_shared_owner(dir.path()).await;
    let (env, startup) = open_reclaimed_startup(&shared_config(dir.path())).await;
    let env = reboot_for_claim(
        env,
        &store,
        OWNER,
        ActivationFault::LostReceipt(Epoch(before.epoch.0 + 1)),
    )
    .await;
    let outcome = attempt_staged_claim(&startup.replica, Arc::clone(&env), OWNER, &before, cut)
        .await
        .unwrap();
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = outcome
    else {
        panic!("expected the same attempt to finish shared activation");
    };
    let (published, token) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(env.store.failed_reads(), 2);
    assert_eq!(owner.head(), &published);
    assert_eq!(owner.head_token(), &token);
    assert_eq!(published.a5_archive_mode(), A5ArchiveMode::Shared);
    assert_eq!(startup.replica.commit_index().await, barrier_pos);
}

#[tokio::test]
async fn reclaimed_shared_a5_rejects_a_promise_beyond_its_successor_before_boot() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, _, _) = prepare_reclaimed_shared_owner(dir.path()).await;
    let log = open_quorum_journal(&journal_path(dir.path(), OWNER));
    let mut meta = log.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = Epoch(before.epoch.0 + 2);
    log.save_meta(&meta).await.unwrap();
    drop(log);
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let boot = store.get(&boot_path, None).await.unwrap().token;

    let Err(error) = RunningNode::start(shared_config(dir.path())).await else {
        panic!("the promise exceeds the shared recovery epoch");
    };
    assert!(
        matches!(
            error.downcast_ref::<DocError>(),
            Some(DocError::Repl(ReplError::Fenced { promised_epoch }))
                if *promised_epoch == meta.promised_epoch
        ),
        "{error:#}"
    );
    assert_eq!(store.get(&boot_path, None).await.unwrap().token, boot);
    assert_eq!(load_head(&store, PARTITION).await.unwrap().0, before);
}

#[tokio::test]
async fn reclaimed_shared_a5_rejects_a_missing_archive_cut_before_boot() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, _) = prepare_reclaimed_shared_owner(dir.path()).await;
    assert_missing_archive_cut_blocks_boot(dir.path(), &store, &before, cut).await;
}

pub(super) async fn assert_missing_archive_cut_blocks_boot(
    dir: &Path,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    cut: LogPoint,
) {
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let boot = store.get(&boot_path, None).await.unwrap().token;
    let original = &before.owner_history[&cut.epoch.0];
    let slot = ObjectPath::parse(format!(
        "gen-{}/segments/p0/standard/{OWNER}/{}/000000000001.stsg",
        before.generation, original.node_epoch
    ))
    .unwrap();
    let archived = store.get(&slot, None).await.unwrap();
    store.delete(&slot).await.unwrap();

    let Err(error) = RunningNode::start(shared_config(dir)).await else {
        panic!("reclaimed shared recovery requires the protected archive cut");
    };
    assert!(
        matches!(
            error.downcast_ref::<DocError>(),
            Some(DocError::ReclaimedReplay(
                ReclaimedReplayError::StartupSealedCheckpoint(_)
            ))
        ),
        "{error:#}"
    );
    assert_eq!(store.get(&boot_path, None).await.unwrap().token, boot);
    assert_eq!(&load_head(store, PARTITION).await.unwrap().0, before);
    store
        .put(&slot, archived.bytes, PutMode::Create)
        .await
        .unwrap();
}

#[tokio::test]
async fn reclaimed_shared_a5_standby_retires_expired_uploader_and_takes_over() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, written) = prepare_reclaimed_shared_owner(dir.path()).await;
    let (mut env, startup) = open_reclaimed_startup(&shared_config(dir.path())).await;
    let boot = reserve_boot_incarnation(&store, PEER, env.clock().wall())
        .await
        .unwrap();
    env.set_local_identity(PEER.into(), boot);
    let liveness = liveness_path(OWNER).unwrap();
    let env = Arc::new(activation_env(Arc::new(env), ActivationFault::None));

    // A live heartbeat on the current uploader still blocks retirement and sealing.
    LivenessRenewer::new(
        OWNER,
        "local",
        "http://127.0.0.1:9000",
        before.owner_node_epoch,
    )
    .unwrap()
    .renew(env.as_ref())
    .await
    .unwrap();
    let live_err = attempt_staged_claim(&startup.replica, Arc::clone(&env), PEER, &before, cut)
        .await
        .err()
        .expect("live uploader must not be retired");
    assert!(
        matches!(
            live_err,
            ProtectedTakeoverError::Restore(strata_node::repl::FencedRestoreError::Replica(
                ReplError::Coord(strata_node::coord::CoordError::OwnerStillLive { ref owner })
            )) if owner == OWNER
        ),
        "{live_err}"
    );

    // Once the uploader expires, the reclaimed standby retires it, seals the gap,
    // and activates cleanly without waiting for external supersession.
    store.delete(&liveness).await.unwrap();
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = attempt_staged_claim(&startup.replica, Arc::clone(&env), PEER, &before, cut)
        .await
        .unwrap()
    else {
        panic!("expected reclaimed standby to retire expired uploader and become owner");
    };
    let (published, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(published.owner, PEER);
    assert!(published.activated && published.uses_shared_a5());
    assert_eq!(owner.head(), &published);
    assert!(barrier_pos > written.position);
    let retired = store.get(&liveness, None).await.unwrap();
    let retired_json: serde_json::Value = serde_json::from_slice(&retired.bytes).unwrap();
    assert!(retired_json["retired_through"].as_u64().unwrap_or(0) >= before.owner_node_epoch);
}

async fn supersede_uploader(store: &FilesystemObjectStore, env: &impl Env, node_id: &str) {
    let boot = reserve_boot_incarnation(store, node_id, env.clock().wall())
        .await
        .unwrap();
    LivenessRenewer::new(node_id, "local", "http://127.0.0.1:9000", boot.get())
        .unwrap()
        .renew(env)
        .await
        .unwrap();
}

async fn prepare_reclaimed_shared_owner(
    dir: &Path,
) -> (FilesystemObjectStore, PartitionHead, LogPoint, LogPoint) {
    prepare_shared_owner(dir, None).await
}

async fn prepare_shared_owner(
    dir: &Path,
    full_replica: Option<&str>,
) -> (FilesystemObjectStore, PartitionHead, LogPoint, LogPoint) {
    let seeded = seed_shared_owner(dir, full_replica).await;
    let log = open_quorum_journal(&journal_path(dir, OWNER));
    reclaim_first_cut(&log, &seeded.context, seeded.expiration).await;
    (seeded.store, seeded.head, seeded.cut, seeded.written)
}

struct SharedOwnerJournal {
    store: FilesystemObjectStore,
    head: PartitionHead,
    context: DocumentReplayContext,
    cut: LogPoint,
    expiration: LogPoint,
    written: LogPoint,
}

async fn seed_shared_owner(dir: &Path, full_replica: Option<&str>) -> SharedOwnerJournal {
    let journal = journal_path(dir, OWNER);
    let (env, documents, context, cut, expiration) = legacy_cut(&journal).await;
    publish_fold(&documents, &env).await;
    let context = context
        .capture_archived_recovery_prefix(documents.owner(), &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(documents.owner().head_token(), &live_anchor(&env.env.log))
        .unwrap();
    let store = copy_fixture_store(&env, dir).await;
    drop((documents, env));

    let node = RunningNode::start(shared_config(dir)).await.unwrap();
    wait_for_owner(&node).await;
    let written = put_shared_document(&node, "shared-before-restart").await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.uses_shared_a5());
    assert!(written.epoch > cut.epoch);
    node.shutdown().await.unwrap();

    let log = open_quorum_journal(&journal);
    if let Some(node_id) = full_replica {
        let copy = open_quorum_journal(&journal_path(dir, node_id));
        let entries = log.read(LogPosition(1), 16).await.unwrap();
        assert_eq!(entries.last().unwrap().position, written.position);
        let meta = log.load_meta().await.unwrap().unwrap();
        copy.save_meta(&ReplicaMeta {
            promised_epoch: meta.promised_epoch,
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
        for entry in &entries {
            copy.append(None, std::slice::from_ref(entry))
                .await
                .unwrap();
        }
        copy.save_meta(&meta).await.unwrap();
    }
    SharedOwnerJournal {
        store,
        head,
        context,
        cut,
        expiration,
        written,
    }
}

pub(super) async fn interrupt_claim(
    dir: &Path,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    cut: LogPoint,
) -> PartitionHead {
    let (env, startup) = open_reclaimed_startup(&shared_config(dir)).await;
    let env = reboot_for_claim(env, store, OWNER, ActivationFault::AfterClaim).await;
    let boot = env.local_node_epoch(OWNER).unwrap();
    interrupt_staged_claim(&startup.replica, env, OWNER, before, cut).await;
    let (pending, _) = load_head(store, PARTITION).await.unwrap();
    assert!(!pending.activated && pending.sealed_recovery_required && pending.uses_shared_a5());
    assert_eq!(pending.owner_node_epoch, boot.get());
    pending
}

pub(super) async fn reboot_for_claim(
    mut env: crate::env::ServerEnv,
    store: &FilesystemObjectStore,
    node_id: &str,
    fault: ActivationFault,
) -> Arc<ServerEnvWithStore<ActivationWriteStore>> {
    let boot = reserve_boot_incarnation(store, node_id, env.clock().wall())
        .await
        .unwrap();
    env.set_local_identity(node_id.into(), boot);
    LivenessRenewer::new(node_id, "local", "http://127.0.0.1:9000", boot.get())
        .unwrap()
        .renew(&env)
        .await
        .unwrap();
    Arc::new(activation_env(Arc::new(env), fault))
}

async fn open_reclaimed_startup(
    settings: &ServerConfig,
) -> (crate::env::ServerEnv, StartupPartition) {
    let policy = crate::runtime::TakeoverPolicy::configured(settings)
        .unwrap()
        .unwrap();
    let (_, env) = boot_node(settings).unwrap().into_parts();
    let startup = StartupPartition::open(
        &env,
        OWNER,
        &settings.network,
        settings.dr.generation,
        Some(policy.streams()),
    )
    .await
    .unwrap()
    .unwrap();
    (env, startup)
}

async fn assert_restarts_shared_owner(
    dir: &Path,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    cut: LogPoint,
    written: LogPoint,
) -> PartitionHead {
    let node = RunningNode::start(shared_config(dir)).await.unwrap();
    wait_for_owner(&node).await;
    let ctx = node.context();
    assert!(ctx.bootstrap_archive.is_none());
    assert_eq!(ctx.replica.as_ref().unwrap().replay_base().await, cut);
    let documents = ctx.owner_store().await.unwrap();
    let recovered = documents
        .lock()
        .await
        .get(ctx.env.as_ref(), &put_request("shared-before-restart").key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(recovered.version), written);
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    assert_eq!(head.epoch, Epoch(before.epoch.0 + 1));
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Shared);
    assert_eq!(head.shared_a5_since_epoch, before.shared_a5_since_epoch);
    assert_eq!(
        put_shared_document(&node, "shared-after-restart")
            .await
            .epoch,
        head.epoch
    );
    node.shutdown().await.unwrap();
    head
}

fn shared_config(dir: &Path) -> ServerConfig {
    let mut settings = staged_config(dir);
    settings.network.shared_only_a5 = true;
    settings
}

async fn put_shared_document(node: &RunningNode, name: &str) -> LogPoint {
    put_point(
        node.context()
            .owner_store()
            .await
            .unwrap()
            .lock()
            .await
            .put(node.env().as_ref(), put_request(name))
            .await
            .unwrap()
            .version,
    )
}
