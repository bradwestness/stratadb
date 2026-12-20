use strata_node::doc::{ArchivedJournalCut, ArchivedJournalCutRef, ReclaimedJournalStartup};
use strata_node::repl::{DegradedSegment, decode_rpc, degraded_segment_path, encode_rpc};
use strata_node::sst::manifest::ManifestScope;
use strata_substrate::LogError;
use strata_substrate::memory::MemoryObjectStore;

use crate::config::CloudJournalReclaim;
use crate::env::ConfiguredObjectStore;

use super::*;

#[path = "cloud/default_segment.rs"]
mod default_segment;
#[cfg(any(feature = "s3-compatible", feature = "all-clouds"))]
#[path = "cloud/staged.rs"]
mod staged;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn delayed_cloud_reads_allow_successive_pins_and_restart() {
    use crate::env::test_store::PausedMemoryStore;

    let dir = tempfile::tempdir().unwrap();
    let fixture = quorum_env(dir.path()).await;
    let documents = open_legacy_documents(&fixture).await;
    let (mut documents, _, first, second) = write_cut(&fixture, documents).await;
    publish_fold(&documents, &fixture).await;
    fixture.clock().advance(Duration::from_secs(301));
    let mut request = put_request("second-cut-expiration");
    request.json = Bytes::from(format!(r#"{{"value":"{}"}}"#, "a".repeat(9_000)));
    let expiration = put_point(documents.put(&fixture, request).await.unwrap().version);
    publish_fold(&documents, &fixture).await;
    let log = &fixture.env.log;
    let entries = log.read(LogPosition(1), 3).await.unwrap();
    publish_sealed_entries(&fixture.env, documents.owner().head(), &entries).await;
    let primary = ConfiguredObjectStore::PausedMemory(PausedMemoryStore::default());
    copy_fixture_objects(&fixture, &primary).await;
    let ctx = reclaim_context(primary, log, &documents).await;
    let uploader = tokio::spawn({
        let ctx = Arc::clone(&ctx);
        async move { crate::archive_runtime::run(&ctx).await }
    });
    wait_for_archive(&ctx, expiration.position).await;

    let store = ctx.env.primary_store();
    let ConfiguredObjectStore::PausedMemory(latency) = store else {
        unreachable!();
    };
    // Each read completes promptly, but the serial reads in pin publication
    // exceed the old two-second budget, including when a boot grant exists.
    latency.set_read_delay_ms(400);
    let mut shutdown = ctx.subscribe_shutdown();
    let mut previous = None;
    for cut in [first, second] {
        if previous.is_some() {
            interrupt_pin_receipt(&ctx, log, latency).await;
        }
        assert!(
            reclaim_current_owner(&ctx, log, &ReclaimMode::Pinned, None, &mut shutdown)
                .await
                .unwrap()
                .is_some()
        );
        let (reference, record) = assert_pinned_cut(&ctx, log, cut).await;
        assert_eq!(record.previous(), previous);
        previous = Some(reference);
    }

    latency.set_read_delay_ms(0);
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
    let replica = ReplicaState::open(PARTITION, log).await.unwrap();
    let restarted = ReclaimedJournalStartup::prepare(ctx.env.as_ref(), &replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restarted.replay_anchor().base, live_anchor(log).base);
}

#[cfg(target_os = "linux")]
async fn interrupt_pin_receipt(
    ctx: &Arc<crate::grpc::ServerContext>,
    log: &PartitionJournal,
    store: &crate::env::test_store::PausedMemoryStore,
) {
    use crate::env::test_store::Operation;
    use strata_node::coord::head_path;

    let owner = ctx.owner_store().await.unwrap();
    let before = owner.lock().await.owner().head_token().clone();
    let base = live_anchor(log).base;
    let (paused, _release) =
        store.pause_next(head_path(PARTITION).unwrap(), Operation::WriteReceipt);
    let (cancel, mut shutdown) = tokio::sync::watch::channel(false);
    let mut reclaim = std::pin::pin!(reclaim_current_owner(
        ctx,
        log,
        &ReclaimMode::Pinned,
        None,
        &mut shutdown
    ));
    tokio::select! {
        biased;
        result = &mut reclaim => panic!("reclamation finished before the durable pin receipt was withheld: {result:?}"),
        result = paused => result.unwrap(),
    }
    cancel.send(true).unwrap();
    assert_eq!(reclaim.await.unwrap(), None);
    assert_eq!(owner.lock().await.owner().head_token(), &before);
    assert_ne!(
        load_head(ctx.env.primary_store(), PARTITION)
            .await
            .unwrap()
            .1,
        before
    );
    assert_eq!(live_anchor(log).base, base);
}

#[tokio::test]
async fn pinned_runtime_reclamation_publishes_the_exact_cut_before_removal() {
    let primary = ConfiguredObjectStore::Memory(MemoryObjectStore::default());
    assert_pinned_runtime_reclamation(primary).await;
}

#[cfg(any(feature = "s3-compatible", feature = "all-clouds"))]
#[tokio::test]
#[ignore = "requires an isolated S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn pinned_runtime_reclamation_on_s3_compatible() {
    use strata_cloud::{CloudObjectStore, CloudStoreConfig};

    let url = std::env::var("STRATA_TEST_S3_URL").unwrap();
    let config = CloudStoreConfig::from_url(&url).unwrap();
    let primary = ConfiguredObjectStore::Cloud(CloudObjectStore::from_config(&config).unwrap());
    assert_pinned_runtime_reclamation(primary).await;
}

async fn assert_pinned_runtime_reclamation(primary: ConfiguredObjectStore) {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, documents, _, cut, _) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &fixture).await;
    copy_fixture_objects(&fixture, &primary).await;
    let log = &fixture.env.log;
    let cloud_primary = matches!(primary, ConfiguredObjectStore::Cloud(_));
    let mut ctx = reclaim_context(primary, log, &documents).await;
    let mode = if cloud_primary {
        assert!(ReclaimMode::for_context(&ctx).is_none());
        Arc::get_mut(&mut ctx).unwrap().cloud_journal_reclaim = CloudJournalReclaim::Enabled;
        ReclaimMode::for_context(&ctx).unwrap()
    } else {
        ReclaimMode::Pinned
    };
    let mut shutdown = ctx.subscribe_shutdown();
    assert_eq!(
        reclaim_current_owner(&ctx, log, &mode, None, &mut shutdown)
            .await
            .unwrap(),
        None
    );
    let store = ctx.env.primary_store();
    assert!(
        load_head(store, PARTITION)
            .await
            .unwrap()
            .0
            .archived_journal_cut()
            .is_none()
    );
    assert_eq!(live_anchor(log).base.point, LogPoint::default());

    let mut uploader = tokio::spawn({
        let ctx = Arc::clone(&ctx);
        async move { crate::archive_runtime::run(&ctx).await }
    });
    tokio::select! {
        result = &mut uploader => panic!("archive uploader exited before confirming the cut: {result:?}"),
        () = wait_for_archive(&ctx, cut.position) => {}
    }
    assert!(
        reclaim_current_owner(&ctx, log, &mode, None, &mut shutdown)
            .await
            .unwrap()
            .is_some()
    );
    let (reference, _) = assert_pinned_cut(&ctx, log, cut).await;
    let base = live_anchor(log).base;
    let owner = ctx.owner_store().await.unwrap();
    let mut documents = owner.lock().await;
    documents
        .put(ctx.env.as_ref(), put_request("after-durable-cloud-cut"))
        .await
        .unwrap();
    assert_eq!(
        documents.owner().head().archived_journal_cut(),
        Some(reference)
    );
    drop(documents);
    let restarted =
        ReclaimedJournalStartup::prepare(ctx.env.as_ref(), ctx.replica.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(restarted.replay_anchor().base, base);
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
}

async fn assert_pinned_cut(
    ctx: &crate::grpc::ServerContext,
    log: &PartitionJournal,
    cut: LogPoint,
) -> (ArchivedJournalCutRef, ArchivedJournalCut) {
    let store = ctx.env.primary_store();
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let reference = head.archived_journal_cut().unwrap();
    let scope = ManifestScope::new(NonZeroU64::new(head.generation).unwrap(), PARTITION).unwrap();
    let record = ArchivedJournalCut::load(store, &scope, reference)
        .await
        .unwrap();
    let base = live_anchor(log).base;
    assert_eq!(base.point, cut);
    assert_eq!(
        base.context,
        Some(record.replay_context(&scope).unwrap().encode())
    );
    let owner = ctx.owner_store().await.unwrap();
    assert_eq!(owner.lock().await.owner().head_token(), &token);
    (reference, record)
}

#[tokio::test]
async fn pinned_owner_restart_rejects_a_replaced_legacy_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (mut env, mut documents, _, cut, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let captured = documents.owner().capture_live_journal_cut_owner();
    let fold = documents.capture_fold().unwrap();
    let log = &env.env.log;
    let (_shutdown, cancel) = tokio::sync::watch::channel(false);
    let result = reclaim_one(&env, log, &captured, &fold, None, cancel, |_, replay| {
        let documents = &mut documents;
        let env = &env;
        let captured = &captured;
        Box::pin(async move {
            documents
                .owner_mut()
                .pin_live_journal_cut(env, captured, &replay)
                .await
                .map(|pinned| pinned.then_some(()))
                .map_err(|error| LogError::Io(error.to_string()))
        })
    })
    .await
    .unwrap();
    assert!(result.is_some());
    assert_eq!(live_anchor(log).base.point, cut);
    assert!(documents.owner().head().archived_journal_cut().is_some());
    drop(documents);

    // Install against the original archive before testing replacement during activation.
    let replica = Arc::new(ReplicaState::open(PARTITION, log).await.unwrap());
    let (head, token) = prepare_pinned_restart(&env, &replica)
        .await
        .install_for_owner(&env, &replica)
        .await
        .unwrap();
    let payload = log
        .read(expiration.position, 1)
        .await
        .unwrap()
        .remove(0)
        .payload;
    let path = degraded_segment_path(PARTITION, cut.epoch, cut.position, cut.position).unwrap();
    let original = env.primary_store().get(&path, None).await.unwrap();
    let replacement = replace_legacy_cut_entry(&original.bytes, payload);
    let replaced = env
        .primary_store()
        .put(&path, replacement, PutMode::Update(original.token))
        .await
        .unwrap();

    let fresh = ReplicaState::open(PARTITION, log).await.unwrap();
    let admission = prepare_pinned_restart(&env, &fresh)
        .await
        .install_for_owner(&env, &fresh)
        .await;
    assert!(
        matches!(
            admission,
            Err(DocError::Repl(ReplError::InvalidRequest(ref message)))
                if message.contains("legacy A5 archive disagrees with the verified journal digest")
        ),
        "{admission:?}"
    );
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        (head.clone(), token.clone())
    );

    env.env.boot = env.env.boot.saturating_add(1);
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let activation = owner.recover_and_activate(&env).await;
    assert!(
        matches!(
            activation,
            Err(ReplError::InvalidRequest(ref message))
                if message.contains("legacy A5 archive disagrees with the verified journal digest")
        ),
        "{activation:?}"
    );
    assert!(!owner.is_ready());

    env.primary_store()
        .put(&path, original.bytes, PutMode::Update(replaced.token))
        .await
        .unwrap();
    assert!(owner.recover_and_activate(&env).await.unwrap() > expiration.position);
    assert!(owner.is_ready());
    assert!(owner.head().archived_journal_cut().is_some());
}

async fn prepare_pinned_restart(
    env: &ScopedJournalEnv,
    replica: &ReplicaState,
) -> ReclaimedJournalStartup {
    ReclaimedJournalStartup::prepare_for_node(env, replica, OWNER)
        .await
        .unwrap()
        .unwrap()
}

fn replace_legacy_cut_entry(bytes: &Bytes, payload: Bytes) -> Bytes {
    let mut segment: DegradedSegment = decode_rpc(bytes).unwrap();
    assert_ne!(segment.entries[0].payload, payload);
    segment.entries[0].payload = payload;
    encode_rpc(&segment).unwrap()
}

#[tokio::test]
async fn reclamation_reuses_a_pinned_expiration_fold_after_the_serving_fold_advances() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, _, cut, _) = legacy_cut(dir.path()).await;
    let first = publish_fold(&documents, &env).await;
    let owner = documents.owner().capture_live_journal_cut_owner();
    let fold = documents.capture_fold().unwrap();
    let log = &env.env.log;
    let (_shutdown, cancel) = tokio::sync::watch::channel(false);
    assert_eq!(
        reclaim_one(
            &env,
            log,
            &owner,
            &fold,
            None,
            cancel.clone(),
            |_, replay| {
                let documents = &mut documents;
                let env = &env;
                let owner = &owner;
                Box::pin(async move {
                    assert!(
                        documents
                            .owner_mut()
                            .pin_live_journal_cut(env, owner, &replay)
                            .await
                            .unwrap()
                    );
                    Ok(None::<()>)
                })
            }
        )
        .await
        .unwrap(),
        None
    );
    assert_eq!(live_anchor(log).base.point, LogPoint::default());
    let reference = documents.owner().head().archived_journal_cut().unwrap();
    let scope = fold.scope().unwrap();
    let pinned = ArchivedJournalCut::load(env.primary_store(), &scope, reference)
        .await
        .unwrap();
    let context = pinned.replay_context(&scope).unwrap();
    assert_eq!(&context.encode()[..8], b"STNJDOC3");

    documents
        .put(&env, put_request("later-serving-fold"))
        .await
        .unwrap();
    let later = publish_fold(&documents, &env).await;
    assert!(later.current.manifest_version > first.current.manifest_version);
    let owner = documents.owner().capture_live_journal_cut_owner();
    let fold = documents.capture_fold().unwrap();
    let result = reclaim_one(&env, log, &owner, &fold, None, cancel, |_, replay| {
        let documents = &mut documents;
        let env = &env;
        let owner = &owner;
        let context = &context;
        Box::pin(async move {
            assert_eq!(&replay, context);
            documents
                .owner_mut()
                .pin_live_journal_cut(env, owner, &replay)
                .await
                .map(|pinned| pinned.then_some(()))
                .map_err(|error| LogError::Io(error.to_string()))
        })
    })
    .await
    .unwrap();
    assert!(result.is_some());
    let base = live_anchor(log).base;
    assert_eq!(base.point, cut);
    assert_eq!(base.context, Some(context.encode()));
}
