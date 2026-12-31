use strata_node::coord::reserve_boot_incarnation;
use strata_substrate::VersionToken;

use crate::env::boot_node;
use crate::runtime::partition_startup::StartupPartition;

use super::activation_write::{
    ActivationFault, activation_env, attempt_takeover, interrupt_staged_claim,
};
use super::*;

#[tokio::test]
async fn reclaimed_legacy_owner_restarts_from_an_interrupted_sealed_claim() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, (pending, _)) = interrupt_activation(&fixture, dir.path()).await;

    let mut settings = config(dir.path(), PEER);
    settings.network.protected_archive = Some(protected_config(&pending));
    let restarted = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&restarted).await;

    let (activated, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(activated.activated && activated.degraded);
    assert_eq!(activated.owner, PEER);
    assert_eq!(activated.epoch, Epoch(pending.epoch.0 + 1));
    assert!(activated.owner_node_epoch > pending.owner_node_epoch);
    assert!(activated.owner_history[&pending.epoch.0].is_abandoned());
    assert_eq!(
        activated.owner_history[&activated.epoch.0].first_position,
        Some(LogPosition(fixture.expiration.position.0 + 1))
    );
    read_recovered_documents(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_staged_owner_restarts_from_an_interrupted_sealed_claim() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, before) = prepare_protected_takeover(&fixture, dir.path()).await;
    let candidate = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let ctx = candidate.context();
    let replica = ctx.replica.as_ref().unwrap();
    let env = activation_env(Arc::clone(&ctx.env), ActivationFault::AfterClaim);
    interrupt_staged_claim(replica, Arc::new(env), PEER, &before, fixture.cut).await;
    let (pending, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(!pending.activated && pending.sealed_recovery_required);
    assert_eq!(pending.owner, PEER);
    assert!(pending.shared_a5_since_epoch.is_none());
    candidate.shutdown().await.unwrap();

    let mut settings = config(dir.path(), PEER);
    settings.network.staged_a5 = true;
    settings.network.protected_archive = Some(protected_config(&pending));
    settings.network.shared_only_a5 = true;
    let Err(err) = RunningNode::start(settings).await else {
        panic!("shared-only recovery requires a complete journal");
    };
    assert!(format!("{err:#}").contains("requires a complete local journal prefix"));
    let mut settings = config(dir.path(), PEER);
    settings.network.staged_a5 = true;
    settings.network.protected_archive = Some(protected_config(&pending));
    let restarted = RunningNode::start(settings).await.unwrap();
    assert!(restarted.context().bootstrap_archive.is_none());
    wait_for_owner(&restarted).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(
        head.a5_archive_mode(),
        strata_node::coord::A5ArchiveMode::Staged
    );
    assert_eq!(head.epoch, Epoch(pending.epoch.0 + 1));
    assert!(head.owner_node_epoch > pending.owner_node_epoch);
    assert!(head.owner_history[&pending.epoch.0].is_abandoned());
    read_recovered_documents(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_pending_claim_restarts_with_current_ahead_of_the_local_tip() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let journal = journal_path(dir.path(), PEER);
    fixture.write_bound_journal(&journal).await;
    let (before, _) = reclaim_sealed_journal(&fixture, &journal).await;
    let store = copy_store(&fixture, dir.path()).await;
    let candidate = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let replica = candidate.context().replica.as_ref().unwrap();
    assert_eq!(replica.last_point().await, fixture.expiration);
    assert_eq!(replica.commit_index().await, fixture.expiration.position);

    let folded = advance_owner_fold(&fixture, &store).await;
    // Use a successful claim write followed by an interruption before sealed replay.
    let env = activation_env(
        Arc::clone(&candidate.context().env),
        ActivationFault::AfterClaim,
    );
    let err = attempt_takeover(replica, &env, &before)
        .await
        .err()
        .unwrap();
    assert!(format!("{err:#}").contains("claim receipt interrupted"));
    let pending = load_head(&store, PARTITION).await.unwrap().0;
    assert!(!pending.activated && pending.sealed_recovery_required);
    assert_eq!(
        pending.sealed_recovery_anchor.as_ref().unwrap().point,
        fixture.expiration
    );
    assert_eq!(replica.last_point().await, fixture.expiration);
    assert!(folded.position > fixture.expiration.position);
    drop(env);
    candidate.shutdown().await.unwrap();

    let restarted = restart_pending(dir.path(), &pending).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.owner_history[&pending.epoch.0].is_abandoned());
    assert_eq!(
        head.owner_history[&head.epoch.0].first_position,
        Some(LogPosition(folded.position.0 + 1))
    );
    let documents = restarted.context().owner_store().await.unwrap();
    let recovered = documents
        .lock()
        .await
        .get(
            restarted.context().env.as_ref(),
            &put_request("folded-after-peer-boot").key,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(recovered.version), folded);
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_pending_claim_restarts_after_the_successor_promise_is_saved() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, pending) = interrupt_activation(&fixture, dir.path()).await;
    interrupt_replacement_claim(dir.path(), &store, &pending).await;

    let restarted = restart_pending(dir.path(), &pending.0).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(head.epoch, Epoch(pending.0.epoch.0 + 1));
    assert!(head.owner_history[&pending.0.epoch.0].is_abandoned());
    read_recovered_documents(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
}

async fn advance_owner_fold(fixture: &Fixture, store: &FilesystemObjectStore) -> LogPoint {
    let env = &fixture.env;
    let owner = activate(env).await;
    let mut documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, env, DocStoreConfig::default())
            .await
            .unwrap();
    let written = documents
        .put(env, put_request("folded-after-peer-boot"))
        .await
        .unwrap();
    let fold = documents
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap();
    let point = put_point(written.version);
    assert_eq!(fold.current.applied_position, point.position);
    let (head, _) = load_head(env.primary_store(), PARTITION).await.unwrap();
    publish_sealed_prefix(fixture, &head).await;
    for meta in env.primary_store().list(None, None).await.unwrap() {
        let object = env.primary_store().get(&meta.path, None).await.unwrap();
        let mode = match store.get(&meta.path, None).await {
            Ok(existing) if existing.bytes == object.bytes => continue,
            Ok(existing) => PutMode::Update(existing.token),
            Err(StoreError::NotFound(_)) => PutMode::Create,
            Err(error) => panic!("{error}"),
        };
        store.put(&meta.path, object.bytes, mode).await.unwrap();
    }
    point
}

async fn restart_pending(dir: &Path, head: &PartitionHead) -> RunningNode {
    let mut settings = config(dir, PEER);
    settings.network.protected_archive = Some(protected_config(head));
    let node = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&node).await;
    node
}

async fn interrupt_replacement_claim(
    dir: &Path,
    store: &FilesystemObjectStore,
    pending: &(PartitionHead, VersionToken),
) {
    let mut settings = config(dir, PEER);
    settings.network.protected_archive = Some(protected_config(&pending.0));
    let policy = TakeoverPolicy::configured(&settings).unwrap().unwrap();
    let (_, mut env) = boot_node(&settings).unwrap().into_parts();
    let startup = StartupPartition::open(
        &env,
        PEER,
        &settings.network,
        settings.dr.generation,
        Some(policy.streams()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(&startup.head, pending);
    let boot = reserve_boot_incarnation(store, PEER, env.clock().wall())
        .await
        .unwrap();
    env.set_local_identity(PEER.into(), boot);
    store.delete(&liveness_path(PEER).unwrap()).await.unwrap();
    let env = activation_env(Arc::new(env), ActivationFault::RejectClaim);
    let err = attempt_takeover(&startup.replica, &env, &pending.0)
        .await
        .err()
        .unwrap();
    assert!(format!("{err:#}").contains("claim write interrupted"));
    assert_eq!(load_head(store, PARTITION).await.unwrap(), *pending);
    let meta = env
        .log_device()
        .unwrap()
        .load_meta()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(meta.promised_epoch, Epoch(pending.0.epoch.0 + 1));
}

#[tokio::test]
async fn reclaimed_pending_sealed_owner_requires_a_checkpoint_before_boot() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, pending) = interrupt_activation(&fixture, dir.path()).await;
    let journal = journal_path(dir.path(), PEER);
    std::fs::rename(&journal, dir.path().join("sealed-journal")).unwrap();
    fixture.reclaim_bound_journal(&journal).await;

    assert_pending_boot_rejected(
        dir.path(),
        &store,
        &pending,
        "pending sealed owner requires a reclaimed journal checkpoint",
    )
    .await;
}

#[tokio::test]
async fn reclaimed_pending_claim_rejects_a_checkpoint_that_disagrees_with_the_journal() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, (mut head, token)) = interrupt_activation(&fixture, dir.path()).await;
    let pin = head.sealed_recovery_anchor.as_mut().unwrap();
    pin.digest[0] ^= 1;
    store
        .put(
            &head_path(PARTITION).unwrap(),
            head.to_json_bytes().unwrap(),
            PutMode::Update(token),
        )
        .await
        .unwrap();
    let pending = load_head(&store, PARTITION).await.unwrap();
    assert_pending_boot_rejected(
        dir.path(),
        &store,
        &pending,
        "disagrees with the local committed prefix",
    )
    .await;
}

#[tokio::test]
async fn reclaimed_pending_claim_rejects_a_promise_beyond_its_successor() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, pending) = interrupt_activation(&fixture, dir.path()).await;
    let env = fixture
        .open_trimmed_log(&journal_path(dir.path(), PEER))
        .await;
    let mut meta = env.log.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = Epoch(pending.0.epoch.0 + 2);
    env.log.save_meta(&meta).await.unwrap();
    drop(env);
    assert_pending_boot_rejected(
        dir.path(),
        &store,
        &pending,
        "owner fenced by higher promised epoch",
    )
    .await;
}

async fn assert_pending_boot_rejected(
    dir: &Path,
    store: &FilesystemObjectStore,
    pending: &(PartitionHead, VersionToken),
    reason: &str,
) {
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{PEER}")).unwrap();
    let liveness = liveness_path(PEER).unwrap();
    let boot = store.get(&boot_path, None).await.unwrap();
    let live = store.get(&liveness, None).await.unwrap();
    let mut settings = config(dir, PEER);
    settings.network.protected_archive = Some(protected_config(&pending.0));
    let Err(err) = RunningNode::start(settings).await else {
        panic!("the pending sealed claim should fail startup admission");
    };
    assert!(format!("{err:#}").contains(reason), "{err:#}");
    assert_eq!(load_head(store, PARTITION).await.unwrap(), *pending);
    assert_eq!(store.get(&boot_path, None).await.unwrap().bytes, boot.bytes);
    assert_eq!(store.get(&liveness, None).await.unwrap().bytes, live.bytes);
}

async fn interrupt_activation(
    fixture: &Fixture,
    dir: &Path,
) -> (FilesystemObjectStore, (PartitionHead, VersionToken)) {
    let (store, before) = prepare_protected_takeover(fixture, dir).await;
    let candidate = RunningNode::start(config(dir, PEER)).await.unwrap();
    let ctx = candidate.context();
    let env = activation_env(Arc::clone(&ctx.env), ActivationFault::Reject);
    let result = attempt_takeover(ctx.replica.as_ref().unwrap(), &env, &before).await;
    let Err(err) = result else {
        panic!("the activation write should have been interrupted");
    };
    assert!(format!("{err:#}").contains("activation write interrupted"));
    let pending = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(pending.0.epoch, Epoch(before.epoch.0 + 1));
    assert_eq!(pending.0.owner, PEER);
    assert!(!pending.0.activated);
    assert!(pending.0.sealed_recovery_required);
    assert!(pending.0.sealed_recovery_anchor.is_some());
    assert!(candidate.context().owner_store().await.is_none());
    drop(env);
    candidate.shutdown().await.unwrap();
    (store, pending)
}
