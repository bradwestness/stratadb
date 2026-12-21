use strata_node::coord::RetentionClass;
use strata_node::doc::ReclaimedReplayError;
use strata_node::repl::ReconfigPolicy;

use crate::config::HistoricalArchiveConfig;

use super::*;

#[tokio::test]
async fn shared_a5_regrown_owner_restarts_with_an_earlier_reclaimed_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (store, initial, cut, written) = prepare_shared_owner(dir.path(), Some(PEER)).await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let peer_endpoint = peer.endpoint_uri();
    let settings = || {
        let mut config = shared_config(dir.path());
        config
            .network
            .peers
            .insert(PEER.into(), peer_endpoint.clone());
        config
    };

    let owner = RunningNode::start(settings()).await.unwrap();
    wait_for_owner(&owner).await;
    regrow_shared_owner(&owner, PEER).await;
    let quorum = load_head(&store, PARTITION).await.unwrap().0;
    assert!(quorum.activated && !quorum.degraded);
    assert_eq!(quorum.shared_a5_since_epoch, initial.shared_a5_since_epoch);
    assert_recovered_shared_document(&owner, cut, written).await;
    owner.shutdown().await.unwrap();

    assert_excluded_history_rejects_quorum_boot(&store, settings(), [cut.epoch]).await;
    let restarted = RunningNode::start(settings()).await.unwrap();
    let head = load_head(&store, PARTITION).await.unwrap().0;
    assert!(head.activated && !head.degraded && head.epoch > quorum.epoch);
    assert_eq!(head.shared_a5_since_epoch, initial.shared_a5_since_epoch);
    assert_recovered_shared_document(&restarted, cut, written).await;
    restarted.shutdown().await.unwrap();

    let pending = publish_interrupted_transition(&store, false).await;
    assert_excluded_history_rejects_quorum_boot(&store, settings(), [cut.epoch]).await;
    let resumed = RunningNode::start(settings()).await.unwrap();
    let head = load_head(&store, PARTITION).await.unwrap().0;
    assert!(head.activated && !head.degraded && head.epoch > pending);
    assert_recovered_shared_document(&resumed, cut, written).await;
    resumed.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();

    let pending = publish_interrupted_transition(&store, true).await;
    assert_excluded_history_rejects_quorum_boot(&store, settings(), [cut.epoch]).await;
    assert_missing_prior_barrier_rejects_shrink_boot(&store, settings(), dir.path()).await;
    let resumed = RunningNode::start(settings()).await.unwrap();
    wait_for_owner(&resumed).await;
    let shrunk = load_head(&store, PARTITION).await.unwrap().0;
    assert!(shrunk.activated && shrunk.uses_shared_a5() && shrunk.epoch > pending);
    assert!(resumed.context().bootstrap_archive.is_some());
    assert_recovered_shared_document(&resumed, cut, written).await;
    let new = put_shared_document(&resumed, "after-quorum-restart").await;
    assert_eq!(new.epoch, shrunk.epoch);
    resumed.shutdown().await.unwrap();
}

async fn publish_interrupted_transition(store: &FilesystemObjectStore, degraded: bool) -> Epoch {
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let mut pending = head
        .next_shrink_degraded(OWNER, head.write_nonce.wrapping_add(1))
        .unwrap();
    if !degraded {
        pending.degraded = false;
        pending.replicas = head.replicas;
        pending.standby = head.standby;
    }
    assert!(pending.prev_quorum.is_some());
    assert!(matches!(
        cas_update_head(store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    pending.epoch
}

async fn assert_excluded_history_rejects_quorum_boot(
    store: &FilesystemObjectStore,
    mut settings: ServerConfig,
    excluded_upload_epochs: impl IntoIterator<Item = Epoch>,
) {
    let before = load_head(store, PARTITION).await.unwrap();
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let boot = store.head(&boot_path).await.unwrap().token;
    assert_ne!(before.0.retention_class, RetentionClass::Hot);
    let protection = settings.network.protected_archive.as_mut().unwrap();
    protection.retention_classes.insert(RetentionClass::Hot);
    protection
        .historical
        .extend(
            excluded_upload_epochs
                .into_iter()
                .map(|epoch| HistoricalArchiveConfig {
                    epoch: NonZeroU64::new(epoch.0).unwrap(),
                    retention_classes: [RetentionClass::Hot].into(),
                }),
        );
    let Err(error) = RunningNode::start(settings).await else {
        panic!("shared quorum startup used an excluded historical archive class");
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
    assert_eq!(store.head(&boot_path).await.unwrap().token, boot);
    assert_eq!(load_head(store, PARTITION).await.unwrap(), before);
}

async fn assert_missing_prior_barrier_rejects_shrink_boot(
    store: &FilesystemObjectStore,
    settings: ServerConfig,
    path: &Path,
) {
    let pending = load_head(store, PARTITION).await.unwrap();
    let prior = pending.0.prev_quorum.as_ref().unwrap();
    let position = pending.0.owner_history[&prior.epoch.0]
        .first_position
        .unwrap();
    let preceding = LogPosition(position.0 - 1);
    let journal = journal_path(path, OWNER);
    let log = open_quorum_journal(&journal);
    let barrier = log.read(position, 2).await.unwrap();
    assert_eq!(barrier.len(), 1);
    log.append(Some(preceding), &[]).await.unwrap();
    drop(log);

    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let boot = store.head(&boot_path).await.unwrap().token;
    let Err(error) = RunningNode::start(settings).await else {
        panic!("shrink startup admitted a missing prior-quorum barrier");
    };
    assert!(
        matches!(
            error.downcast_ref::<DocError>(),
            Some(DocError::ReclaimedReplay(ReclaimedReplayError::Invalid(
                "reclaimed shared quorum startup requires its retained activation barrier"
            )))
        ),
        "{error:#}"
    );
    assert_eq!(store.head(&boot_path).await.unwrap().token, boot);
    assert_eq!(load_head(store, PARTITION).await.unwrap(), pending);
    open_quorum_journal(&journal)
        .append(None, &barrier)
        .await
        .unwrap();
}

#[tokio::test]
async fn shared_a5_regrown_replica_restarts_with_an_earlier_reclaimed_cut() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let (store, before, cut, written) = prepare_shared_owner(path, Some(PEER)).await;
    activate_peer(path, &store, &before, written).await;

    let passive_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let passive_addr = passive_listener.local_addr().unwrap();
    let mut peer_config = config(path, PEER);
    peer_config.network = shared_config(path).network;
    peer_config
        .network
        .peers
        .insert(OWNER.into(), format!("http://{passive_addr}"));
    let passive = RunningNode::start_with_listener(shared_config(path), passive_listener)
        .await
        .unwrap();
    let peer = RunningNode::start(peer_config).await.unwrap();
    wait_for_owner(&peer).await;
    regrow_shared_owner(&peer, OWNER).await;
    let quorum = load_head(&store, PARTITION).await.unwrap();
    assert!(quorum.0.activated && !quorum.0.degraded);
    assert!(quorum.0.replicas.contains(OWNER));
    passive.shutdown().await.unwrap();

    // A later uploader can hold another protected copy of the earlier cut.
    assert_excluded_history_rejects_quorum_boot(
        &store,
        shared_config(path),
        quorum.0.owner_history.keys().copied().map(Epoch),
    )
    .await;
    let restarted = RunningNode::start_with_listener(
        shared_config(path),
        tokio::net::TcpListener::bind(passive_addr).await.unwrap(),
    )
    .await
    .unwrap();
    let ctx = restarted.context();
    let replica = ctx.replica.as_ref().unwrap();
    assert_eq!(replica.replay_base().await, cut);
    let barrier = quorum.0.owner_history[&quorum.0.epoch.0]
        .first_position
        .unwrap();
    assert!(replica.commit_index().await >= barrier);
    assert!(
        !replica
            .confirms_reclaimed_owner_barrier(
                ctx.env.log_device().unwrap(),
                quorum.0.generation,
                LogPoint {
                    epoch: quorum.0.epoch,
                    position: barrier
                },
            )
            .await
            .unwrap()
    );
    assert!(ctx.bootstrap_archive.is_none());
    assert!(ctx.owner_store().await.is_none());
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), quorum);
    let new = put_shared_document(&peer, "after-replica-restart").await;
    assert_eq!(new.epoch, quorum.0.epoch);
    assert_eq!(replica.last_point().await, new);
    restarted.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
}

pub(super) async fn regrow_shared_owner(owner: &RunningNode, learner: &str) {
    let docs = owner.context().owner_store().await.unwrap();
    let mut docs = docs.lock().await;
    let controller = docs.owner_mut();
    let env = owner.env().as_ref();
    assert!(controller.add_learner(env, learner).await.unwrap());
    let progress = controller
        .catch_up_learner(env, learner, &ReconfigPolicy::default())
        .await
        .unwrap();
    assert!(progress.ready_to_promote);
    controller.promote_learner(env, learner).await.unwrap();
}

async fn assert_recovered_shared_document(owner: &RunningNode, cut: LogPoint, written: LogPoint) {
    let ctx = owner.context();
    assert_eq!(ctx.replica.as_ref().unwrap().replay_base().await, cut);
    let docs = ctx.owner_store().await.unwrap();
    let recovered = docs
        .lock()
        .await
        .get(ctx.env.as_ref(), &put_request("shared-before-restart").key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(recovered.version), written);
}
