use std::collections::BTreeMap;

use strata_host::journal::shared_segment::seal_active_segment;
use strata_node::doc::SealedRecoveryCut;
use strata_node::repl::{DegradedSegment, decode_rpc, encode_rpc};
use strata_node::sst::manifest::{ManifestSnapshot, ManifestStore};

use crate::ConfiguredLogDevice;

use super::*;

#[path = "archived_trim/quorum.rs"]
mod quorum;

#[tokio::test]
async fn first_archived_cut_matches_the_digest_from_the_full_journal() {
    let (_dir, fixture, node) = start_full_legacy_owner().await;
    let env = node.context().env.as_ref();
    let owner = node.context().owner_store().await.unwrap();
    let documents = owner.lock().await;
    let anchor = live_anchor(shared_log(env));
    assert_eq!(anchor.base.point, LogPoint::default());
    let token = documents.owner().head_token();
    let from_journal = fixture
        .context
        .clone()
        .capture_sealed_recovery_prefix(documents.owner(), env)
        .await
        .unwrap()
        .into_context(token, &anchor)
        .unwrap();
    let from_archive = capture_cut(&fixture.context, documents.owner(), env)
        .await
        .unwrap()
        .into_context(token, &anchor)
        .unwrap();
    assert_eq!(from_archive, from_journal);
    corrupt_legacy_prefix(&fixture, env.primary_store()).await;
    assert!(matches!(
        capture_cut(&from_archive, documents.owner(), env).await,
        Err(DocError::Repl(ReplError::InvalidRequest(message)))
            if message.contains("legacy A5 archive disagrees with the verified journal digest")
    ));
    assert_eq!(live_anchor(shared_log(env)), anchor);
    drop(documents);
    drop(owner);
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn first_archived_trim_installs_a_checkpoint_on_the_open_replica() {
    let (_dir, fixture, node) = start_full_legacy_owner().await;
    let env = node.context().env.as_ref();
    let store = node.context().owner_store().await.unwrap();
    let documents = store.lock().await;
    let owner = documents.owner();
    let log = shared_log(env);
    let context = capture_cut(&fixture.context, owner, env)
        .await
        .unwrap()
        .into_context(owner.head_token(), &live_anchor(log))
        .unwrap();
    let head = owner.head();
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    reclaim_cut(
        log,
        &context,
        LogPoint {
            position: barrier,
            epoch: head.epoch,
        },
        NonZeroU64::MIN,
    )
    .await;
    assert_live_checkpoint(owner, log, &context).await;
    drop(documents);
    drop(store);
    node.shutdown().await.unwrap();
}

async fn start_full_legacy_owner() -> (tempfile::TempDir, Fixture, RunningNode) {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    fixture
        .write_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let (head, _) = load_head(fixture.env.primary_store(), PARTITION)
        .await
        .unwrap();
    publish_sealed_prefix(&fixture, &head).await;
    copy_store(&fixture, dir.path()).await;
    let node = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
    (dir, fixture, node)
}

#[tokio::test]
async fn shared_a5_owner_cannot_capture_an_archived_cut() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    fixture
        .write_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let (head, _) = load_head(fixture.env.primary_store(), PARTITION)
        .await
        .unwrap();
    publish_sealed_prefix(&fixture, &head).await;
    copy_store(&fixture, dir.path()).await;

    let mut settings = config(dir.path(), OWNER);
    settings.network.protected_archive = Some(protected_config(&head));
    settings.network.shared_only_a5 = true;
    settings.network.require_degraded_archive = false;
    let node = RunningNode::start(settings).await.unwrap();
    wait_for_owner(&node).await;
    let env = node.context().env.as_ref();
    let store = node.context().owner_store().await.unwrap();
    let documents = store.lock().await;
    let owner = documents.owner();
    assert!(owner.is_ready() && owner.head().uses_shared_a5());
    let anchor = live_anchor(shared_log(env));

    assert!(matches!(
        capture_cut(&fixture.context, owner, env).await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::Invalid(
            "sealed or shared-only owner startup requires a complete local journal prefix"
        )))
    ));
    assert_eq!(live_anchor(shared_log(env)), anchor);
    drop(documents);
    drop(store);
    node.shutdown().await.unwrap();
}

async fn publish_fold(documents: &PartitionDocumentStore, env: &impl Env) -> ManifestSnapshot {
    documents
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn trims_again_using_the_published_archive_and_restarts_at_the_new_cut() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let fold = prepare_archive(&fixture, dir.path(), ArchiveHistory::Matching).await;
    let (node, context, witness) = restart_after_expiration(dir.path(), &fixture, &fold).await;
    let env = node.context().env.as_ref();
    let owner = node.context().owner_store().await.unwrap();
    let documents = owner.lock().await;
    let capture = capture_cut(&context, documents.owner(), env).await.unwrap();
    let log = shared_log(env);
    let old_anchor = live_anchor(log);
    assert_eq!(old_anchor.base.point, fixture.cut);
    let (_, token) = load_head(env.primary_store(), PARTITION).await.unwrap();
    let context = capture.into_context(&token, &old_anchor).unwrap();
    let checkpoint = context.sealed_recovery_anchor().unwrap();
    assert_eq!(checkpoint.point, fixture.expiration);

    reclaim_cut(log, &context, witness, NonZeroU64::new(2).unwrap()).await;
    assert_live_checkpoint(documents.owner(), log, &context).await;
    drop(documents);
    drop(owner);
    node.shutdown().await.unwrap();

    let restarted = RunningNode::start(config(dir.path(), OWNER)).await.unwrap();
    assert_eq!(
        live_anchor(shared_log(restarted.context().env.as_ref()))
            .base
            .point,
        checkpoint.point
    );
    read_recovered_documents(&restarted, &fixture).await;
    restarted.shutdown().await.unwrap();
}

async fn reclaim_cut(
    log: &PartitionJournal,
    context: &DocumentReplayContext,
    witness: LogPoint,
    slot: NonZeroU64,
) {
    let checkpoint = context.sealed_recovery_anchor().unwrap();
    let trimmer = log.trimmer().for_live_maintenance();
    let frontiers = BTreeMap::from([(0, witness)]);
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(0, checkpoint.point, &context.encode())
        .unwrap();
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(slot)
    );
    assert_eq!(live_anchor(log).base.point, checkpoint.point);
}

async fn assert_live_checkpoint(
    owner: &PartitionOwner,
    log: &PartitionJournal,
    context: &DocumentReplayContext,
) {
    let cut = context.sealed_recovery_anchor().unwrap();
    let local = owner.local_replica();
    local.sync_promised_epoch(log).await.unwrap();
    assert_eq!(
        local
            .verified_reclaimed_checkpoint(log, owner.head(), cut.point)
            .await
            .unwrap(),
        Some(cut)
    );
}

#[tokio::test]
async fn successor_trim_requires_matching_archive_bytes_and_legacy_coverage() {
    for history in [
        ArchiveHistory::Short,
        ArchiveHistory::ReclaimedMismatch,
        ArchiveHistory::RetainedMismatch,
        ArchiveHistory::MissingLegacy,
        ArchiveHistory::LegacyMismatch,
    ] {
        let fixture = Fixture::legacy_a5_with_fold(true).await;
        let dir = tempfile::tempdir().unwrap();
        let fold = prepare_archive(&fixture, dir.path(), history).await;
        let (node, context, _) = restart_after_expiration(dir.path(), &fixture, &fold).await;
        let env = node.context().env.as_ref();
        let owner = node.context().owner_store().await.unwrap();
        let documents = owner.lock().await;
        let log = shared_log(env);
        let old_anchor = live_anchor(log);
        let missing_legacy = matches!(history, ArchiveHistory::MissingLegacy);
        if missing_legacy {
            let prefix = ObjectPath::parse(format!("partitions/{PARTITION}/degraded")).unwrap();
            let uploads = env.primary_store().list(Some(&prefix), None).await.unwrap();
            assert_ne!(uploads, []);
            for upload in uploads {
                env.primary_store().delete(&upload.path).await.unwrap();
            }
        }
        if matches!(history, ArchiveHistory::LegacyMismatch) {
            corrupt_legacy_prefix(&fixture, env.primary_store()).await;
        }
        let error = capture_cut(&context, documents.owner(), env)
            .await
            .unwrap_err();
        match history {
            ArchiveHistory::MissingLegacy => assert!(
                matches!(
                    error,
                    DocError::Repl(ReplError::InvalidRequest(ref message))
                        if message.contains("legacy A5 archive has no published coverage")
                ),
                "{error:?}"
            ),
            ArchiveHistory::LegacyMismatch => assert!(
                matches!(
                    error,
                    DocError::Repl(ReplError::InvalidRequest(ref message))
                        if message.contains("legacy A5 archive disagrees with the verified journal digest")
                ),
                "{error:?}"
            ),
            _ => assert!(
                matches!(
                    error,
                    DocError::ReclaimedReplay(ReclaimedReplayError::TrimArchive(_))
                ),
                "{error:?}"
            ),
        }
        assert_eq!(live_anchor(log), old_anchor);
        assert_eq!(
            log.read(fixture.expiration.position, 1)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(documents);
        drop(owner);
        node.shutdown().await.unwrap();
    }
}

#[derive(Clone, Copy)]
enum ArchiveHistory {
    Matching,
    Short,
    ReclaimedMismatch,
    RetainedMismatch,
    MissingLegacy,
    LegacyMismatch,
}

async fn prepare_archive(
    fixture: &Fixture,
    dir: &Path,
    history: ArchiveHistory,
) -> ManifestSnapshot {
    let journal = journal_path(dir, OWNER);
    fixture.write_bound_journal(&journal).await;
    let (head, _) = reclaim_sealed_journal(fixture, &journal).await;
    seal_active_segment(&journal, NonZeroU64::new(2).unwrap(), SEGMENT_LIMIT).unwrap();
    let mut entries = fixture.env.log.read(LogPosition(1), 3).await.unwrap();
    match history {
        ArchiveHistory::Matching
        | ArchiveHistory::MissingLegacy
        | ArchiveHistory::LegacyMismatch => {}
        ArchiveHistory::Short => entries.truncate(2),
        ArchiveHistory::ReclaimedMismatch => entries[1].payload = entries[2].payload.clone(),
        ArchiveHistory::RetainedMismatch => entries[2].payload = entries[1].payload.clone(),
    }
    publish_sealed_entries(&fixture.env, &head, &entries).await;
    copy_store(fixture, dir).await;
    let scope = ManifestScope::new(NonZeroU64::new(head.generation).unwrap(), PARTITION).unwrap();
    ManifestStore::new(&fixture.env, scope)
        .unwrap()
        .load()
        .await
        .unwrap()
        .unwrap()
}

async fn restart_after_expiration(
    dir: &Path,
    fixture: &Fixture,
    fold: &ManifestSnapshot,
) -> (RunningNode, DocumentReplayContext, LogPoint) {
    let node = RunningNode::start(config(dir, OWNER)).await.unwrap();
    let owner = node.context().owner_store().await.unwrap();
    let mut documents = owner.lock().await;
    let (context, witness) =
        next_cut(&mut documents, node.context().env.as_ref(), fixture, fold).await;
    drop(documents);
    drop(owner);
    node.shutdown().await.unwrap();

    let restarted = RunningNode::start(config(dir, OWNER)).await.unwrap();
    let head = load_head(restarted.context().env.primary_store(), PARTITION)
        .await
        .unwrap()
        .0;
    assert!(head.owner_history[&head.epoch.0].first_position.unwrap() > witness.position);
    (restarted, context, witness)
}

async fn corrupt_legacy_prefix(fixture: &Fixture, store: &impl ObjectStore) {
    let payload = fixture
        .env
        .log
        .read(fixture.expiration.position, 1)
        .await
        .unwrap()
        .remove(0)
        .payload;
    let prefix = ObjectPath::parse(format!("partitions/{PARTITION}/degraded")).unwrap();
    let mut changed = false;
    for upload in store.list(Some(&prefix), None).await.unwrap() {
        let object = store.get(&upload.path, None).await.unwrap();
        let mut segment: DegradedSegment = decode_rpc(&object.bytes).unwrap();
        if let Some(entry) = segment
            .entries
            .iter_mut()
            .find(|entry| entry.position == fixture.cut.position)
        {
            entry.payload = payload.clone();
            store
                .put(
                    &upload.path,
                    encode_rpc(&segment).unwrap(),
                    PutMode::Update(object.token),
                )
                .await
                .unwrap();
            changed = true;
        }
    }
    assert!(changed);
}

async fn next_cut(
    documents: &mut PartitionDocumentStore,
    env: &crate::ServerEnv,
    fixture: &Fixture,
    fold: &ManifestSnapshot,
) -> (DocumentReplayContext, LogPoint) {
    let written = documents
        .put(env, put_request("next-cut-expiration"))
        .await
        .unwrap();
    let witness = put_point(written.version);
    publish_fold(documents, env).await;
    let head = documents.owner().head();
    let scope = ManifestScope::new(NonZeroU64::new(head.generation).unwrap(), PARTITION).unwrap();
    (
        DocumentReplayContext::new(scope, fixture.expiration, witness, fold).unwrap(),
        witness,
    )
}

fn shared_log(env: &crate::ServerEnv) -> &PartitionJournal {
    let ConfiguredLogDevice::Shared(log) = env.log_device().unwrap() else {
        panic!("expected a bound shared journal");
    };
    log
}

fn live_anchor(log: &PartitionJournal) -> LogReplayAnchor {
    log.with_replay_anchor(std::convert::identity)
        .unwrap()
        .flatten()
        .unwrap()
}

async fn capture_cut(
    context: &DocumentReplayContext,
    owner: &PartitionOwner,
    env: &crate::ServerEnv,
) -> Result<SealedRecoveryCut, DocError> {
    let log = shared_log(env);
    let observed = live_anchor(log);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let result = context
                .clone()
                .capture_archived_recovery_prefix(owner, env, BTreeMap::new())
                .await;
            let stable_anchor = || {
                log.with_replay_anchor(|anchor| anchor.as_ref() == Some(&observed))
                    .is_ok_and(|same| same != Some(false))
            };
            if !result.as_ref().is_err_and(|error| {
                is_busy_readback(error)
                    || matches!(error, DocError::Repl(ReplError::ReplayAnchorChanged))
                        && stable_anchor()
            }) {
                return result;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("trim must finish after concurrent runtime readback")
}

fn is_busy_readback(error: &DocError) -> bool {
    // Archive wrappers can transparently forward the diagnostic while omitting
    // the underlying StoreError from the source chain.
    error
        .to_string()
        .contains("filesystem advisory read already in progress")
}
