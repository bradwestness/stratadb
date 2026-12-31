use strata_node::coord::RetentionClass;

use crate::env::boot_node;
use crate::runtime::{TakeoverPolicy, partition_startup::StartupPartition};

use super::super::super::super::super::staged_a5::start_reclaimed_archive;
use super::super::super::super::activation_write::ActivationFault;
use super::shared::{assert_missing_archive_cut_blocks_boot, reboot_for_claim};
use super::*;

#[tokio::test]
async fn staged_owner_switches_to_shared_a5_after_reclamation_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let (store, old, cut) = prepare_reclaimed_staged_owner(dir.path()).await;
    let node = RunningNode::start(cutover_config(dir.path()))
        .await
        .unwrap();
    wait_for_owner(&node).await;
    let (shared, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(shared.uses_shared_a5() && shared.epoch > old.epoch);
    assert_eq!(
        node.context().replica.as_ref().unwrap().replay_base().await,
        cut
    );
    let written = write_after_cutover(&node).await;
    let legacy =
        degraded_segment_path(PARTITION, shared.epoch, written.position, written.position).unwrap();
    assert!(matches!(
        store.get(&legacy, None).await,
        Err(StoreError::NotFound(_))
    ));
    node.shutdown().await.unwrap();

    let restarted = RunningNode::start(cutover_config(dir.path()))
        .await
        .unwrap();
    wait_for_owner(&restarted).await;
    assert_recovers_shared_document(&restarted, &store, &shared, cut, written).await;
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_cutover_requires_the_protected_archive_before_reserving_boot() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut) = prepare_reclaimed_staged_owner(dir.path()).await;
    assert_missing_archive_cut_blocks_boot(dir.path(), &store, &before, cut).await;
}

#[tokio::test]
async fn reclaimed_cutover_rejects_a_byte_identical_unprotected_copy_before_boot() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut) = prepare_reclaimed_staged_owner(dir.path()).await;
    move_cut_to_hot(&store, &before, cut).await;
    assert_unprotected_cut_blocks_boot(dir.path(), &store, &before).await;
}

#[tokio::test]
async fn reclaimed_cutover_restart_rejects_an_unprotected_copy_after_publication() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut) = prepare_reclaimed_staged_owner(dir.path()).await;
    {
        let (ctx, mut owner, worker) = start_reclaimed_archive(&cutover_config(dir.path())).await;
        Box::pin(owner.recover_and_activate(ctx.env.as_ref()))
            .await
            .unwrap();
        assert!(ctx.owner_store().await.is_none());
        ctx.trigger_shutdown();
        worker.await.unwrap().unwrap();
    }

    let (shared, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(shared.activated && shared.uses_shared_a5() && shared.epoch > before.epoch);
    move_cut_to_hot(&store, &shared, cut).await;
    assert_unprotected_cut_blocks_boot(dir.path(), &store, &shared).await;
}

async fn assert_unprotected_cut_blocks_boot(
    dir: &Path,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
) {
    let boot_path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let boot = store.get(&boot_path, None).await.unwrap().token;

    let Err(err) = RunningNode::start(cutover_config(dir)).await else {
        panic!("an exact copy in hot cannot prove the cut under standard-only protection");
    };
    assert!(
        matches!(
            err.downcast_ref::<DocError>(),
            Some(DocError::ReclaimedReplay(
                ReclaimedReplayError::StartupSealedCheckpoint(_)
            ))
        ),
        "{err:#}"
    );
    assert_eq!(store.get(&boot_path, None).await.unwrap().token, boot);
    assert_eq!(&load_head(store, PARTITION).await.unwrap().0, before);
}

#[tokio::test]
async fn reclaimed_cutover_rechecks_protected_retention_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut) = prepare_reclaimed_staged_owner(dir.path()).await;
    let (ctx, mut owner, worker) = start_reclaimed_archive(&cutover_config(dir.path())).await;
    move_cut_to_hot(&store, &before, cut).await;

    let result = Box::pin(owner.recover_and_activate(ctx.env.as_ref())).await;
    ctx.trigger_shutdown();
    worker.await.unwrap().unwrap();
    assert!(
        matches!(result, Err(ReplError::SharedCutoverArchive(_))),
        "{result:?}"
    );
    let (active, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(active.activated && active.epoch > before.epoch);
    assert_eq!(active.a5_archive_mode(), A5ArchiveMode::Staged);
}

async fn move_cut_to_hot(store: &FilesystemObjectStore, head: &PartitionHead, cut: LogPoint) {
    let incarnation = head.owner_history[&cut.epoch.0].node_epoch;
    let prefix = format!("gen-{}/segments/p0", head.generation);
    let standard = ObjectPath::parse(format!(
        "{prefix}/standard/{OWNER}/{incarnation}/000000000001.stsg"
    ))
    .unwrap();
    let hot = ObjectPath::parse(format!(
        "{prefix}/hot/{OWNER}/{incarnation}/000000000001.stsg"
    ))
    .unwrap();
    let original = store.get(&standard, None).await.unwrap();
    store
        .put(&hot, original.bytes, PutMode::Create)
        .await
        .unwrap();
    let mut reader = ArchiveReader::open(store, PARTITION, RetentionClass::Hot, OWNER, incarnation)
        .await
        .unwrap();
    let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
        panic!("expected the copied archive segment");
    };
    let mut catalog = CatalogBuilder::new(head.generation, OWNER, incarnation, 60_000).unwrap();
    catalog.record_verified(&segment).unwrap();
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(store, head.generation, &draft)
        .await
        .unwrap();
    store.delete(&standard).await.unwrap();
}

#[tokio::test]
async fn reclaimed_cutover_recovers_after_publishing_an_unactivated_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut) = prepare_reclaimed_staged_owner(dir.path()).await;
    interrupt_ordinary_activation(dir.path(), &store).await;
    let (pending, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(pending.epoch, Epoch(before.epoch.0 + 1));
    assert!(!pending.activated && !pending.sealed_recovery_required);

    let node = RunningNode::start(cutover_config(dir.path()))
        .await
        .unwrap();
    wait_for_owner(&node).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(head.epoch, Epoch(pending.epoch.0 + 1));
    assert!(head.uses_shared_a5());
    assert_eq!(
        node.context().replica.as_ref().unwrap().replay_base().await,
        cut
    );
    node.shutdown().await.unwrap();
}

async fn interrupt_ordinary_activation(dir: &Path, store: &FilesystemObjectStore) {
    let settings = cutover_config(dir);
    let policy = TakeoverPolicy::configured(&settings).unwrap().unwrap();
    let (_, env) = boot_node(&settings).unwrap().into_parts();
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
    let env = reboot_for_claim(env, store, OWNER, ActivationFault::Reject).await;
    let (head, token) = startup.head;
    let mut owner = PartitionOwner::new(OWNER, head, token, startup.replica).unwrap();
    let err = Box::pin(owner.recover_and_activate(env.as_ref()))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("activation write interrupted"),
        "{err:#}"
    );
}

async fn prepare_reclaimed_staged_owner(
    dir: &Path,
) -> (FilesystemObjectStore, PartitionHead, LogPoint) {
    let (store, cut, _) = prepare_staged_reclaim(dir).await;
    let mut settings = staged_config(dir);
    settings.network.staged_a5_journal_reclaim = JournalReclaim::Enabled;
    let node = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&node).await;
    wait_for_reclaimed_base(node.env().log_device().unwrap(), cut).await;
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Staged);
    node.shutdown().await.unwrap();
    (store, head, cut)
}

fn cutover_config(dir: &Path) -> ServerConfig {
    let mut settings = staged_config(dir);
    settings.network.shared_only_a5 = true;
    settings
}

async fn write_after_cutover(node: &RunningNode) -> LogPoint {
    let ctx = node.context();
    let documents = ctx.owner_store().await.unwrap();
    let written = documents
        .lock()
        .await
        .put(ctx.env.as_ref(), put_request("after-reclaimed-cutover"))
        .await
        .unwrap();
    put_point(written.version)
}

async fn assert_recovers_shared_document(
    node: &RunningNode,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    cut: LogPoint,
    written: LogPoint,
) {
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    assert!(head.uses_shared_a5() && head.epoch > before.epoch);
    assert_eq!(head.shared_a5_since_epoch, before.shared_a5_since_epoch);
    let ctx = node.context();
    assert_eq!(ctx.replica.as_ref().unwrap().replay_base().await, cut);
    let documents = ctx.owner_store().await.unwrap();
    let recovered = documents
        .lock()
        .await
        .get(
            ctx.env.as_ref(),
            &put_request("after-reclaimed-cutover").key,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(put_point(recovered.version), written);
}
