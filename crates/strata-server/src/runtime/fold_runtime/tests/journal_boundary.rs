use strata_host::journal::shared_segment::SealedSegment;
use strata_host::{PartitionJournal, PartitionJournals};
use strata_node::coord::{ArchiveFenceRef, HeadCasOutcome, cas_update_head, load_head};
use strata_node::repl::LogRecord;
use strata_substrate::{LogDevice, LogEntry, LogPoint, ReplicaMeta};

use super::*;

mod preflight;

fn small_segments() -> JournalConfig {
    JournalConfig {
        max_segment_bytes: 1024,
        ..JournalConfig::default()
    }
}

async fn append_documents(ctx: &ServerContext) -> CommittedFold {
    for number in 0..8 {
        let key = encode_tuple(&[KeyElement::str(format!("boundary-{number}"))]).unwrap();
        let document = Bytes::from(format!(r#"{{"value":"{}"}}"#, "x".repeat(230)));
        put_document(ctx, key, document).await;
    }
    ctx.owner_store()
        .await
        .unwrap()
        .lock()
        .await
        .capture_fold()
        .unwrap()
}

fn immediate() -> Limits {
    Limits {
        bytes: 1,
        ..Limits::default()
    }
}

#[tokio::test]
async fn the_fold_worker_checkpoints_each_sealed_boundary_while_the_oldest_is_retained() {
    let dir = tempfile::tempdir().unwrap();
    let log = PartitionJournal::open_bound(dir.path(), small_segments(), 0, "p0").unwrap();
    let ctx = owner_with_log(ConfiguredLogDevice::Shared(log)).await;
    let fold = append_documents(&ctx).await;
    let applied = fold.applied_point(ctx.env.as_ref()).await.unwrap();
    let cuts: Vec<_> = (1..=8)
        .map(|sequence| NonZeroU64::new(sequence).unwrap())
        .take_while(|&sequence| dir.path().join(format!("seg-{sequence:012}.log")).exists())
        .map(|sequence| {
            let segment = SealedSegment::open(dir.path(), sequence).unwrap();
            let position = segment
                .index()
                .extents()
                .iter()
                .map(|extent| extent.max_position)
                .max()
                .unwrap();
            LogPoint {
                position,
                epoch: applied.epoch,
            }
        })
        .collect();
    assert!(cuts.len() >= 2);
    assert!(cuts.last().unwrap().position < applied.position);
    let metadata = ManifestStore::new(ctx.env.as_ref(), fold.scope().unwrap()).unwrap();
    let publication = Mutex::new(());

    let mut manifests = Vec::new();
    for &cut in &cuts {
        // Recover the scheduling frontier from CURRENT even when the worker
        // has no in-memory state from the preceding fold.
        Worker::default()
            .tick(&ctx, &publication, immediate())
            .await
            .unwrap();
        let visible = metadata.load().await.unwrap().unwrap();
        assert_eq!(visible.current.applied_position, cut.position);
        let manifest = visible.manifest.unwrap();
        assert_eq!(manifest.folded_replay.unwrap().applied_epoch, cut.epoch);
        manifests.push(manifest);
    }
    Worker::default()
        .tick(&ctx, &publication, immediate())
        .await
        .unwrap();
    let current = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(current.applied_position, applied.position);
    assert!(SealedSegment::open(dir.path(), NonZeroU64::MIN).is_ok());
    for (cut, manifest) in cuts.into_iter().zip(manifests) {
        let checkpoint = metadata.load_cut_checkpoint(cut).await.unwrap().unwrap();
        assert_eq!(checkpoint.manifest(), &manifest);
    }
}

#[tokio::test]
async fn a_boundary_that_cannot_be_scheduled_does_not_block_ordinary_folds() {
    let dir = tempfile::tempdir().unwrap();
    let journals = PartitionJournals::open(dir.path(), small_segments()).unwrap();
    let other = journals.partition(1).await.unwrap();
    other
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(1),
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    other
        .append(
            None,
            &[LogEntry {
                position: LogPosition(1),
                epoch: Epoch(1),
                payload: LogRecord::Barrier { epoch: Epoch(1) }.encode().unwrap(),
            }],
        )
        .await
        .unwrap();
    let log = journals.partition(0).await.unwrap();
    let ctx = owner_with_log(ConfiguredLogDevice::Shared(log)).await;
    let fold = append_documents(&ctx).await;
    let metadata = ManifestStore::new(ctx.env.as_ref(), fold.scope().unwrap()).unwrap();
    let mut worker = Worker::default();
    let publication = Mutex::new(());

    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    assert!(worker.boundary_retry == BoundaryRetry::ObserveAgain);
    assert!(metadata.load_current().await.unwrap().is_none());
    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    assert!(worker.boundary_retry == BoundaryRetry::None);
    assert_eq!(
        metadata
            .load_current()
            .await
            .unwrap()
            .unwrap()
            .applied_position,
        fold.through()
    );
}

#[tokio::test]
async fn filesystem_boundary_timeouts_fall_back_to_publishing_an_ordinary_fold() {
    verify_fold_while_maintenance_is_busy(true).await;
}

#[tokio::test]
async fn non_filesystem_folds_keep_the_nonblocking_maintenance_probe() {
    verify_fold_while_maintenance_is_busy(false).await;
}

async fn verify_fold_while_maintenance_is_busy(filesystem: bool) {
    use std::collections::BTreeMap;
    use tokio::{sync::oneshot, time::Instant};

    use super::super::journal_boundary::OBSERVATION_BUDGET;

    let dir = tempfile::tempdir().unwrap();
    let log = PartitionJournal::open_bound(dir.path().join("journal"), small_segments(), 0, "p0")
        .unwrap();
    let objects = if filesystem {
        ConfiguredObjectStore::Filesystem(
            FilesystemObjectStore::open(dir.path().join("primary")).unwrap(),
        )
    } else {
        ConfiguredObjectStore::Memory(MemoryObjectStore::default())
    };
    let ctx = owner_with_storage(objects, ConfiguredLogDevice::Shared(log.clone())).await;
    let fold = append_documents(&ctx).await;
    let scope = fold.scope().unwrap();
    let applied = fold.applied_point(ctx.env.as_ref()).await.unwrap();
    let guard = log.capture_trim_guard(applied.epoch).unwrap().unwrap();
    let slot = log.partition_id();
    let mut plan = log
        .trimmer()
        .plan_oldest_trim(BTreeMap::from([(slot, applied)]))
        .await
        .unwrap()
        .unwrap();
    let cut = plan.bases().partitions()[&slot].point;
    plan.set_replay_context(slot, cut, b"unused test context")
        .unwrap();
    let (entered, waiting) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let reclaim = log.reclaim_oldest_guarded_if(applied, plan, &guard, async {
        entered.send(()).unwrap();
        resume.await.unwrap();
        Ok(false)
    });
    let folding = async {
        waiting.await.unwrap();
        tokio::time::pause();
        let start = Instant::now();
        let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
        let mut worker = Worker::default();
        let publication = Mutex::new(());
        worker.tick(&ctx, &publication, immediate()).await.unwrap();
        assert_eq!(start.elapsed() >= OBSERVATION_BUDGET, filesystem);
        assert!(worker.boundary_retry == BoundaryRetry::ObserveAgain);
        assert!(metadata.load_current().await.unwrap().is_none());
        worker.tick(&ctx, &publication, immediate()).await.unwrap();
        assert_eq!(
            metadata
                .load_current()
                .await
                .unwrap()
                .unwrap()
                .applied_position,
            applied.position
        );
        tokio::time::resume();
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(reclaim, folding);
    assert_eq!(result.unwrap(), None);
    if filesystem {
        let metadata = ManifestStore::new(ctx.env.as_ref(), scope).unwrap();
        assert!(metadata.load_cut_checkpoint(cut).await.unwrap().is_none());
        assert!(
            fold.rebuild_cut_checkpoint(ctx.env.as_ref(), cut, guard.replay_anchor())
                .await
                .unwrap()
        );
        assert!(metadata.load_cut_checkpoint(cut).await.unwrap().is_some());
        assert_eq!(
            metadata
                .load_current()
                .await
                .unwrap()
                .unwrap()
                .applied_position,
            applied.position
        );
    }
}

#[tokio::test]
async fn an_oversized_capped_fold_retries_with_a_fresh_unrestricted_capture() {
    let dir = tempfile::tempdir().unwrap();
    let config = JournalConfig {
        max_segment_bytes: 1600,
        ..JournalConfig::default()
    };
    let journal = PartitionJournal::open_bound(dir.path(), config, 0, "p0").unwrap();
    let ctx = owner_with_log(ConfiguredLogDevice::Shared(journal)).await;
    let owner = ctx.owner_store().await.unwrap();
    let initial = owner.lock().await.capture_fold().unwrap();
    let scope = initial.scope().unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let writer = metadata.fence(initial.head()).await.unwrap();
    // Leave room for another table with short bounds. Even the largest possible
    // remainder after loading the filler tables is too small for the long bounds.
    let seed_key = encode_tuple(&[KeyElement::str("f".repeat(600))]).unwrap();
    let filled = fill_manifest(&ctx, scope.clone(), &writer, seed_key, 512).await;

    let long = encode_tuple(&[KeyElement::str("m".repeat(MAX_ENCODED_KEY_BYTES - 4))]).unwrap();
    let left = encode_tuple(&[KeyElement::str("a")]).unwrap();
    let right = encode_tuple(&[KeyElement::str("z")]).unwrap();
    let small = Bytes::from_static(b"{}");
    put_document(&ctx, long.clone(), small.clone()).await;
    let cut = owner
        .lock()
        .await
        .capture_fold()
        .unwrap()
        .applied_point(ctx.env.as_ref())
        .await
        .unwrap();
    let large = Bytes::from(format!(r#"{{"value":"{}"}}"#, "x".repeat(760)));
    put_document(&ctx, left.clone(), large.clone()).await;
    put_document(&ctx, right.clone(), small.clone()).await;
    let fold = owner.lock().await.capture_fold().unwrap();
    assert!(matches!(
        oldest_fold_boundary(&ctx, &fold, filled.applied).await.unwrap(),
        FoldBoundary::Cut(point) if point == cut
    ));

    let mut worker = Worker::default();
    let publication = Mutex::new(());
    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    let current = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(current.manifest_version, filled.version);
    assert_eq!(current.reserved_through, filled.version + 1);

    let latest = Bytes::from_static(br#"{"value":2}"#);
    put_document(&ctx, right.clone(), latest.clone()).await;
    let through = owner.lock().await.applied_position();
    assert!(through > fold.through());
    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    let current = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(current.manifest_version, filled.version + 2);
    assert_eq!(current.applied_position, through);
    assert_eq!(
        owner.lock().await.base_manifest_version(),
        current.manifest_version
    );
    let base = BaseSnapshot::load(ctx.env.as_ref(), scope).await.unwrap();
    for (key, value) in [(left, large), (long, small), (right, latest)] {
        assert_eq!(base.get(&key).await.unwrap().unwrap().value, Some(value));
    }
}

async fn publish_legacy_base(ctx: &ServerContext, key: &Bytes) -> ManifestScope {
    let owner = ctx.owner_store().await.unwrap();
    let mut documents = owner.lock().await;
    let stored = documents.get(ctx.env.as_ref(), key).await.unwrap().unwrap();
    let scope = documents.capture_fold().unwrap().scope().unwrap();
    let mut builder = SstBuilder::new();
    builder
        .add(&SstRecord {
            key: key.clone(),
            version: stored.version,
            updated_at_micros: stored.updated_at_micros,
            value: Some(stored.json),
            expiry: strata_node::doc::DocumentExpiry::default(),
        })
        .unwrap();
    let tables = SstStore::new(ctx.env.as_ref(), scope.clone());
    let table = tables
        .upload(&tables.prepare(builder.finish().unwrap()).unwrap())
        .await
        .unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let writer = metadata.fence(documents.owner().head()).await.unwrap();
    let legacy = writer
        .reserve()
        .await
        .unwrap()
        .publish(
            stored.version.position,
            u64::try_from(stored.updated_at_micros).unwrap(),
            vec![vec![table]],
        )
        .await
        .unwrap()
        .manifest
        .unwrap();
    assert!(legacy.folded_replay.is_none());
    assert!(legacy.levels[0][0].content_sha256.is_some());
    scope
}

async fn activate_successor(ctx: &ServerContext, next_seq: u64) -> LogPoint {
    let env = ctx.env.as_ref();
    let store = env.primary_store();
    let (head, token) = load_head(store, &ctx.partition_id).await.unwrap();
    let successor = head
        .next_takeover(
            &head.owner,
            head.write_nonce.wrapping_add(1),
            Some(ArchiveFenceRef {
                survivor_node: head.owner.clone(),
                next_seq,
            }),
        )
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, &token, &successor).await.unwrap()
    else {
        panic!("expected the successor claim to commit");
    };
    let replica = Arc::clone(
        ctx.owner_store()
            .await
            .unwrap()
            .lock()
            .await
            .owner()
            .local_replica(),
    );
    let epoch = head.epoch;
    let mut owner = PartitionOwner::new(&ctx.node_id, head, token, replica).unwrap();
    let position = owner.recover_and_activate(env).await.unwrap();
    let documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, env, DocStoreConfig::default())
            .await
            .unwrap();
    ctx.set_owner_store(documents).await;
    LogPoint { epoch, position }
}

#[tokio::test]
async fn a_sealed_barrier_after_a_legacy_manifest_falls_back_to_an_ordinary_fold() {
    let dir = tempfile::tempdir().unwrap();
    let log = PartitionJournal::open_bound(dir.path(), small_segments(), 0, "p0").unwrap();
    let ctx = owner_with_log(ConfiguredLogDevice::Shared(log)).await;
    let old_key = encode_tuple(&[KeyElement::str("old")]).unwrap();
    let old_doc = Bytes::from(format!(r#"{{"value":"{}"}}"#, "x".repeat(230)));
    put_document(&ctx, old_key.clone(), old_doc.clone()).await;
    let scope = publish_legacy_base(&ctx, &old_key).await;
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let legacy = metadata.load_current().await.unwrap().unwrap();
    let barrier = activate_successor(&ctx, legacy.applied_position.0 + 1).await;
    assert_eq!(barrier.position, LogPosition(legacy.applied_position.0 + 1));

    let new_key = encode_tuple(&[KeyElement::str("new")]).unwrap();
    let new_doc = Bytes::from(format!(r#"{{"value":"{}"}}"#, "x".repeat(760)));
    put_document(&ctx, new_key.clone(), new_doc.clone()).await;
    let owner = ctx.owner_store().await.unwrap();
    let fold = owner.lock().await.capture_fold().unwrap();
    assert!(matches!(
        oldest_fold_boundary(&ctx, &fold, legacy.applied_position).await.unwrap(),
        FoldBoundary::Cut(point) if point == barrier
    ));
    let wrong_cut = LogPoint {
        epoch: Epoch(1),
        ..barrier
    };
    let wrong_fold = owner
        .lock()
        .await
        .capture_fold()
        .unwrap()
        .limit_to_cut(wrong_cut)
        .unwrap();
    assert!(matches!(
        wrong_fold.publish(ctx.env.as_ref()).await,
        Err(FoldError::CutChanged(point)) if point == wrong_cut
    ));

    let mut worker = Worker::default();
    let publication = Mutex::new(());
    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    let current = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(current.manifest_version, legacy.manifest_version);
    assert_eq!(current.applied_position, legacy.applied_position);

    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    let published = metadata.load().await.unwrap().unwrap();
    assert_eq!(published.current.applied_position, fold.through());
    let replay = published.manifest.unwrap().folded_replay.unwrap();
    assert_eq!(replay.applied_epoch, barrier.epoch);
    assert_eq!(replay.last_mutation_position, fold.through());
    let base = BaseSnapshot::load(ctx.env.as_ref(), scope).await.unwrap();
    assert_eq!(
        base.get(&old_key).await.unwrap().unwrap().value,
        Some(old_doc)
    );
    assert_eq!(
        base.get(&new_key).await.unwrap().unwrap().value,
        Some(new_doc)
    );
    assert_eq!(owner.lock().await.doc_count(), 0);
}
