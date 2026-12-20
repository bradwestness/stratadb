use strata_node::doc::DeleteRequest;
use strata_node::repl::crc32c;
use strata_node::sst::manifest::CurrentManifest;
use strata_substrate::{ObjectMeta, ObjectPath, ObjectStore, PutMode};

use crate::env::test_store::{Operation, PausedMemoryStore};

use super::*;

#[tokio::test]
async fn a_cut_cannot_publish_if_legacy_hlc_normalization_removes_its_replay_metadata() {
    let ctx = owner_with_log(ConfiguredLogDevice::Memory(MemoryLogDevice::new())).await;
    let key = encode_tuple(&[KeyElement::str("old")]).unwrap();
    put_document(&ctx, key.clone(), Bytes::from_static(b"{}")).await;
    let scope = publish_legacy_base(&ctx, &key).await;
    put_document(&ctx, key, Bytes::from_static(br#"{"new":true}"#)).await;
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let mut legacy = metadata.load().await.unwrap().unwrap();
    let manifest = legacy.manifest.as_mut().unwrap();
    manifest.levels[0][0].content_sha256 = None;
    manifest.applied_hlc_us = u64::MAX / 4;
    let bytes = Bytes::from(serde_json::to_vec(&manifest).unwrap());
    legacy.current.manifest_crc32c = Some(crc32c(&bytes));
    let objects = ctx.env.primary_store();
    replace_object(
        objects,
        &scope.manifest_path(manifest.manifest_version).unwrap(),
        bytes,
    )
    .await;
    replace_object(
        objects,
        &scope.current_path().unwrap(),
        Bytes::from(serde_json::to_vec(&legacy.current).unwrap()),
    )
    .await;

    let owner = ctx.owner_store().await.unwrap();
    let capture = owner.lock().await.capture_fold().unwrap();
    let point = capture.applied_point(ctx.env.as_ref()).await.unwrap();
    let cut = capture.limit_to_cut(point).unwrap();
    let tables = list_tables(&ctx, &scope).await;
    assert!(matches!(
        cut.publish(ctx.env.as_ref()).await,
        Err(FoldError::CutMissingReplay(found)) if found == point
    ));
    assert_eq!(list_tables(&ctx, &scope).await, tables);
    assert_eq!(
        metadata
            .load_current()
            .await
            .unwrap()
            .unwrap()
            .applied_position,
        legacy.current.applied_position
    );

    let ordinary = owner.lock().await.capture_fold().unwrap();
    let published = ordinary.publish(ctx.env.as_ref()).await.unwrap().unwrap();
    let manifest = published.manifest.unwrap();
    assert_eq!(manifest.applied_position, point.position);
    assert!(manifest.folded_replay.is_none());
}

async fn replace_object(store: &impl ObjectStore, path: &ObjectPath, body: Bytes) {
    let token = store.head(path).await.unwrap().token;
    store.put(path, body, PutMode::Update(token)).await.unwrap();
}

async fn list_tables(ctx: &ServerContext, scope: &ManifestScope) -> Vec<ObjectMeta> {
    let prefix = ObjectPath::parse(format!(
        "gen-{}/partitions/{}/sst",
        scope.generation(),
        scope.partition_id()
    ))
    .unwrap();
    ctx.env
        .primary_store()
        .list(Some(&prefix), None)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_queued_boundary_fold_preflights_the_latest_applied_suffix() {
    Box::pin(boundary_preflights_latest_suffix(false)).await;
}

#[tokio::test]
async fn a_boundary_fold_rechecks_the_applied_suffix_after_reservation_io() {
    Box::pin(boundary_preflights_latest_suffix(true)).await;
}

#[tokio::test]
async fn continuing_writes_during_preflight_yield_to_an_ordinary_fold() {
    Box::pin(verify_preflight_yields_to_ordinary_fold()).await;
}

async fn verify_preflight_yields_to_ordinary_fold() {
    let dir = tempfile::tempdir().unwrap();
    let journal = PartitionJournal::open_bound(dir.path(), small_segments(), 0, "p0").unwrap();
    let ctx = owner_with_paused_store(journal).await;
    let scope = append_documents(&ctx).await.scope().unwrap();
    let mut worker = Worker::default();
    let (active, through) = queue_fold(&mut worker, &ctx, &scope).await;
    assert!(worker.pending.as_ref().unwrap().is_cut_limited());

    let publication = Mutex::new(());
    let path = scope.current_path().unwrap();
    let tables = list_tables(&ctx, &scope).await;
    {
        let (entered, mut resume) =
            paused_store(&ctx).pause_next(path.clone(), Operation::AdmittedWrite);
        let mut turn = Box::pin(worker.publish_turn(&ctx, &publication, &active, through));
        tokio::select! {
            biased;
            reached = entered => reached.unwrap(),
            result = &mut turn => panic!("expected a paused reservation, got {result:?}"),
        }
        for key in ["during-first-check", "during-second-check"] {
            let (entered, next_resume) =
                paused_store(&ctx).pause_next(path.clone(), Operation::Read);
            resume.send(()).unwrap();
            tokio::select! {
                biased;
                reached = entered => reached.unwrap(),
                result = &mut turn => panic!("expected a paused preflight read, got {result:?}"),
            }
            let key = encode_tuple(&[KeyElement::str(key)]).unwrap();
            put_document(&ctx, key, Bytes::from_static(b"{}")).await;
            resume = next_resume;
        }
        resume.send(()).unwrap();
        assert!(!turn.await.unwrap());
    }
    assert!(worker.boundary_retry == BoundaryRetry::Unrestricted);
    assert_eq!(list_tables(&ctx, &scope).await, tables);

    let latest = active.lock().await.applied_position();
    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope).unwrap();
    assert_eq!(
        metadata
            .load_current()
            .await
            .unwrap()
            .unwrap()
            .applied_position,
        latest
    );
}

async fn boundary_preflights_latest_suffix(pause_reservation: bool) {
    let dir = tempfile::tempdir().unwrap();
    let journal = PartitionJournal::open_bound(dir.path(), small_segments(), 0, "p0").unwrap();
    let ctx = owner_with_paused_store(journal).await;
    let owner = ctx.owner_store().await.unwrap();
    let (scope, filled) = fill_nearly_full_base(&ctx, &owner).await;
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();

    let key = encode_tuple(&[KeyElement::str("m".repeat(230))]).unwrap();
    let (boundary, noop) = append_with_logged_noop(&ctx, &key).await;
    let mut worker = Worker::default();
    let (active, through) = queue_fold(&mut worker, &ctx, &scope).await;
    assert_eq!(through, noop);
    let pending = worker.pending.as_ref().unwrap();
    assert!(pending.is_cut_limited());
    assert_eq!(pending.through(), boundary.position);

    let publication = Mutex::new(());
    let tables = list_tables(&ctx, &scope).await;
    let updated = Bytes::from_static(br#"{"updated":true}"#);
    let pause =
        pause_reservation.then(|| (scope.current_path().unwrap(), Operation::AdmittedWrite));
    let published = Box::pin(publish_with_intervening_writes(
        &mut worker,
        &ctx,
        &publication,
        &active,
        through,
        pause,
        put_document(&ctx, key.clone(), updated.clone()),
    ))
    .await;
    assert!(!published);
    let latest = owner.lock().await.applied_position();
    assert!(latest > through);
    let current = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(current.manifest_version, filled.version);
    assert_eq!(current.applied_position, filled.applied);
    assert_eq!(current.reserved_through, filled.version + 1);
    assert!(worker.boundary_retry == BoundaryRetry::Unrestricted);
    assert_eq!(list_tables(&ctx, &scope).await, tables);

    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    assert_eq!(
        metadata
            .load_current()
            .await
            .unwrap()
            .unwrap()
            .applied_position,
        latest
    );
    let snapshot = BaseSnapshot::load(ctx.env.as_ref(), scope).await.unwrap();
    assert_eq!(
        snapshot.get(&key).await.unwrap().unwrap().value,
        Some(updated)
    );
}

async fn append_with_logged_noop(ctx: &ServerContext, key: &Bytes) -> (LogPoint, LogPosition) {
    let first = Bytes::from(format!(r#"{{"value":"{}"}}"#, "x".repeat(440)));
    put_document(ctx, key.clone(), first).await;
    let owner = ctx.owner_store().await.unwrap();
    let first_fold = owner.lock().await.capture_fold().unwrap();
    let boundary = first_fold.applied_point(ctx.env.as_ref()).await.unwrap();
    // Seal the first write with a logged no-op that adds no table to the successor.
    let noop = owner
        .lock()
        .await
        .delete(
            ctx.env.as_ref(),
            DeleteRequest {
                key: encode_tuple(&[KeyElement::str("n".repeat(400))]).unwrap(),
                if_version: None,
                idempotency_key: Some("roll-with-noop".to_owned()),
            },
        )
        .await
        .unwrap();
    assert!(!noop.deleted);

    (boundary, noop.commit_version.unwrap().position)
}

async fn queue_fold(
    worker: &mut Worker,
    ctx: &ServerContext,
    scope: &ManifestScope,
) -> (OwnerStore, LogPosition) {
    let (owner, fold) = worker.observe(ctx).await.unwrap().unwrap();
    let through = fold.through();
    worker
        .capture_if_due(ctx, scope, fold, immediate())
        .await
        .unwrap();
    (owner, through)
}

#[tokio::test]
async fn a_queued_unrestricted_fallback_uses_new_keys_that_shorten_the_table_bounds() {
    Box::pin(fallback_uses_shortened_bounds(false)).await;
}

#[tokio::test]
async fn a_failed_unrestricted_fallback_retries_after_its_applied_endpoint_advances() {
    Box::pin(fallback_uses_shortened_bounds(true)).await;
}

async fn fallback_uses_shortened_bounds(pause_current_read: bool) {
    let dir = tempfile::tempdir().unwrap();
    let config = JournalConfig {
        max_segment_bytes: 1600,
        ..JournalConfig::default()
    };
    let journal = PartitionJournal::open_bound(dir.path(), config, 0, "p0").unwrap();
    let ctx = owner_with_paused_store(journal).await;
    let owner = ctx.owner_store().await.unwrap();
    let (scope, filled) = fill_nearly_full_base(&ctx, &owner).await;
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let medium = encode_tuple(&[KeyElement::str("m".repeat(120))]).unwrap();
    let long = encode_tuple(&[KeyElement::str("n".repeat(MAX_ENCODED_KEY_BYTES - 4))]).unwrap();
    let large = Bytes::from(format!(r#"{{"value":"{}"}}"#, "x".repeat(700)));
    let small = Bytes::from_static(b"{}");
    append_across_boundary(
        &ctx,
        filled.applied,
        (medium.clone(), large.clone()),
        (long.clone(), small.clone()),
    )
    .await;

    let mut worker = Worker::default();
    let publication = Mutex::new(());
    let tables = list_tables(&ctx, &scope).await;
    worker.tick(&ctx, &publication, immediate()).await.unwrap();
    let reserved = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(reserved.manifest_version, filled.version);
    assert_eq!(reserved.reserved_through, filled.version + 1);
    assert!(worker.boundary_retry == BoundaryRetry::Unrestricted);
    assert_eq!(list_tables(&ctx, &scope).await, tables);

    let left = encode_tuple(&[KeyElement::str("a")]).unwrap();
    let right = encode_tuple(&[KeyElement::str("z")]).unwrap();
    let (active, through) = queue_fold(&mut worker, &ctx, &scope).await;
    assert!(!worker.pending.as_ref().unwrap().is_cut_limited());
    let pause = pause_current_read.then(|| (scope.current_path().unwrap(), Operation::Read));
    let published = Box::pin(publish_with_intervening_writes(
        &mut worker,
        &ctx,
        &publication,
        &active,
        through,
        pause,
        async {
            put_document(&ctx, left.clone(), small.clone()).await;
            put_document(&ctx, right.clone(), small.clone()).await;
            assert_eq!(metadata.load_current().await.unwrap().unwrap(), reserved);
        },
    ))
    .await;
    assert_eq!(published, !pause_current_read);
    let latest = owner.lock().await.applied_position();
    assert!(latest > through);
    if pause_current_read {
        assert_blocked_fallback(&ctx, &mut worker, &scope, &reserved, through, &tables).await;
        worker.tick(&ctx, &publication, immediate()).await.unwrap();
    }
    assert!(worker.blocked_base.is_none());
    let current = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(current.applied_position, latest);
    assert_eq!(
        current.manifest_version,
        reserved.reserved_through + 1 + u64::from(pause_current_read)
    );
    let base = BaseSnapshot::load(ctx.env.as_ref(), scope).await.unwrap();
    for (key, value) in [
        (left, small.clone()),
        (medium, large),
        (long, small.clone()),
        (right, small),
    ] {
        assert_eq!(base.get(&key).await.unwrap().unwrap().value, Some(value));
    }
}

async fn append_across_boundary(
    ctx: &ServerContext,
    folded: LogPosition,
    first: (Bytes, Bytes),
    second: (Bytes, Bytes),
) {
    let owner = ctx.owner_store().await.unwrap();
    put_document(ctx, first.0, first.1).await;
    let capture = owner.lock().await.capture_fold().unwrap();
    let cut = capture.applied_point(ctx.env.as_ref()).await.unwrap();
    put_document(ctx, second.0, second.1).await;
    let capture = owner.lock().await.capture_fold().unwrap();
    assert!(matches!(
        oldest_fold_boundary(ctx, &capture, folded).await.unwrap(),
        FoldBoundary::Cut(point) if point == cut
    ));
}

async fn fill_nearly_full_base(
    ctx: &ServerContext,
    owner: &OwnerStore,
) -> (ManifestScope, FoldBase) {
    let initial = owner.lock().await.capture_fold().unwrap();
    let scope = initial.scope().unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let writer = metadata.fence(initial.head()).await.unwrap();
    // Leave space for one table with the update key as its bounds. Two such tables cannot fit.
    let seed_key = encode_tuple(&[KeyElement::str("seed")]).unwrap();
    let filled = fill_manifest(ctx, scope.clone(), &writer, seed_key, 1450).await;
    (scope, filled)
}

async fn owner_with_paused_store(journal: PartitionJournal) -> Arc<ServerContext> {
    owner_with_storage(
        ConfiguredObjectStore::PausedMemory(PausedMemoryStore::default()),
        ConfiguredLogDevice::Shared(journal),
    )
    .await
}

fn paused_store(ctx: &ServerContext) -> &PausedMemoryStore {
    let ConfiguredObjectStore::PausedMemory(store) = ctx.env.primary_store() else {
        panic!("expected the pausable memory store");
    };
    store
}

async fn assert_blocked_fallback(
    ctx: &ServerContext,
    worker: &mut Worker,
    scope: &ManifestScope,
    reserved: &CurrentManifest,
    failed_through: LogPosition,
    tables: &[ObjectMeta],
) {
    let metadata = ManifestStore::new(ctx.env.as_ref(), scope.clone()).unwrap();
    let blocked = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(blocked.manifest_version, reserved.manifest_version);
    assert_eq!(blocked.reserved_through, reserved.reserved_through + 1);
    assert_eq!(list_tables(ctx, scope).await, tables);
    assert_eq!(
        worker.blocked_base,
        Some(BlockedFold {
            base_version: reserved.manifest_version,
            fallback_through: Some(failed_through),
        })
    );
    assert!(
        !worker
            .refresh_schedule(ctx.env.as_ref(), scope, failed_through)
            .await
            .unwrap()
    );
    assert_eq!(metadata.load_current().await.unwrap().unwrap(), blocked);
}

async fn publish_with_intervening_writes(
    worker: &mut Worker,
    ctx: &ServerContext,
    publication: &Mutex<()>,
    owner: &OwnerStore,
    through: LogPosition,
    pause: Option<(ObjectPath, Operation)>,
    writes: impl Future<Output = ()>,
) -> bool {
    let mut turn = Box::pin(worker.publish_turn(ctx, publication, owner, through));
    if let Some((path, operation)) = pause {
        let (entered, resume) = paused_store(ctx).pause_next(path, operation);
        tokio::select! {
            biased;
            reached = entered => reached.unwrap(),
            result = &mut turn => panic!("expected to pause publication, got {result:?}"),
        }
        writes.await;
        resume.send(()).unwrap();
    } else {
        let permit = publication.lock().await;
        assert!(poll!(&mut turn).is_pending());
        writes.await;
        drop(permit);
    }
    turn.await.unwrap()
}
