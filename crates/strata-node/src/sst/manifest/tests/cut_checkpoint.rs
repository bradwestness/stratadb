use bytes::{BufMut, BytesMut};
use strata_substrate::{LogDevice, LogPoint, ReplicaMeta};

use crate::doc::DocumentReplayContext;
use crate::repl::crc32c;

use super::*;

const CUT: LogPoint = point(3);
const LATER: LogPoint = point(8);

const fn point(position: u64) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch: Epoch(1),
    }
}

const fn folded(point: LogPoint) -> ManifestPrefix {
    ManifestPrefix {
        applied_position: point.position,
        applied_hlc_us: 0,
        folded_replay: Some(FoldedReplay {
            applied_epoch: point.epoch,
            last_mutation_position: LogPosition(0),
        }),
    }
}

async fn folding_owner() -> (TestEnv, ManifestScope, PartitionHead) {
    let (mut env, scope, head) = fixture().await;
    let log = MemoryLogDevice::default();
    log.save_meta(&ReplicaMeta {
        promised_epoch: head.epoch,
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    env.log = Some(log);
    (env, scope, head)
}

async fn fold_at(writer: &ManifestWriter<'_, '_, TestEnv>, point: LogPoint) -> ManifestSnapshot {
    writer
        .reserve()
        .await
        .unwrap()
        .publish_fold(folded(point), vec![])
        .await
        .unwrap()
}

#[tokio::test]
async fn preserves_the_exact_cut_before_the_next_prefix_becomes_visible() {
    let (env, scope, head) = folding_owner().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = store.fence(&head).await.unwrap();
    let first = fold_at(&writer, CUT).await;
    assert!(store.load_cut_checkpoint(CUT).await.unwrap().is_none());
    let next = writer.reserve().await.unwrap();
    env.objects
        .hold_current_write
        .store(true, Ordering::Release);
    let publishing = std::pin::pin!(next.publish_fold(folded(LATER), vec![]));
    let mut publishing = publishing;
    tokio::select! {
        biased;
        () = env.objects.current_paused.notified() => {}
        result = &mut publishing => panic!("expected a paused CURRENT write, got {result:?}"),
    }
    let before = store.load_current().await.unwrap().unwrap();
    assert_eq!(before.applied_position, CUT.position);
    let checkpoint = store.load_cut_checkpoint(CUT).await.unwrap().unwrap();
    assert_eq!(Some(checkpoint.manifest()), first.manifest.as_ref());
    env.objects.continue_current.notify_one();
    let current = publishing.await.unwrap().current;
    assert_eq!(current.applied_position, LATER.position);

    let reopened = TestManifestStore::new(&env, scope.clone()).unwrap();
    let checkpoint = reopened.load_cut_checkpoint(CUT).await.unwrap().unwrap();
    let live = DocumentReplayContext::new(scope.clone(), CUT, LATER, &first).unwrap();
    let retained = DocumentReplayContext::from_published_cut(scope, LATER, &checkpoint).unwrap();
    assert_eq!(retained, live);
    assert!(reopened.load_cut_checkpoint(LATER).await.unwrap().is_none());
}

#[tokio::test]
async fn a_missing_cut_receipt_keeps_current_at_the_old_prefix_until_retry() {
    let (env, scope, head) = folding_owner().await;
    let store = TestManifestStore::new(&env, scope).unwrap();
    let writer = store.fence(&head).await.unwrap();
    let original = fold_at(&writer, CUT).await;
    let next = writer.reserve().await.unwrap();
    env.objects
        .reject_cut_checkpoint
        .store(true, Ordering::Release);
    assert!(matches!(
        next.publish_fold(folded(LATER), vec![]).await,
        Err(ManifestError::Store(StoreError::Unavailable(_)))
    ));
    let current = store.load_current().await.unwrap().unwrap();
    assert_eq!(current.manifest_version, original.current.manifest_version);
    assert!(store.load_cut_checkpoint(CUT).await.unwrap().is_none());

    env.objects
        .lose_cut_checkpoint_reply
        .store(true, Ordering::Release);
    next.publish_fold(folded(LATER), vec![]).await.unwrap();
    let checkpoint = store.load_cut_checkpoint(CUT).await.unwrap().unwrap();
    assert_eq!(
        checkpoint.manifest().manifest_version.get(),
        current.manifest_version
    );
}

#[tokio::test]
async fn preserves_an_equivalent_older_cut_across_same_prefix_publication() {
    let (env, scope, head) = folding_owner().await;
    let store = TestManifestStore::new(&env, scope).unwrap();
    let writer = store.fence(&head).await.unwrap();
    let first = fold_at(&writer, CUT).await;
    let unused = writer.reserve().await.unwrap();
    env.objects
        .reject_current_write
        .store(true, Ordering::Release);
    assert!(unused.publish_fold(folded(LATER), vec![]).await.is_err());
    assert!(store.load_cut_checkpoint(LATER).await.unwrap().is_none());

    let rewritten = fold_at(&writer, CUT).await;
    assert_ne!(
        rewritten.current.manifest_version,
        first.current.manifest_version
    );
    fold_at(&writer, LATER).await;
    let checkpoint = store.load_cut_checkpoint(CUT).await.unwrap().unwrap();
    assert_eq!(Some(checkpoint.manifest()), first.manifest.as_ref());
}

#[tokio::test]
async fn stale_publication_conflicts_after_a_newer_equivalent_cut_is_preserved() {
    let (env, scope, head) = folding_owner().await;
    let store = TestManifestStore::new(&env, scope).unwrap();
    let writer = store.fence(&head).await.unwrap();
    fold_at(&writer, CUT).await;
    let stale = writer.reserve().await.unwrap();
    env.objects
        .hold_cut_checkpoint_write
        .store(true, Ordering::Release);
    let mut publication = std::pin::pin!(stale.publish_fold(folded(point(9)), vec![]));
    tokio::select! {
        biased;
        () = env.objects.cut_checkpoint_paused.notified() => {}
        result = &mut publication => panic!("expected a paused checkpoint write, got {result:?}"),
    }

    let rewritten = fold_at(&writer, CUT).await;
    let advanced = fold_at(&writer, LATER).await;
    env.objects.continue_cut_checkpoint.notify_one();
    let result = publication.await;
    assert!(matches!(result, Err(ManifestError::Conflict)), "{result:?}");
    let current = store.load_current().await.unwrap().unwrap();
    assert_eq!(current.manifest_version, advanced.current.manifest_version);
    let checkpoint = store.load_cut_checkpoint(CUT).await.unwrap().unwrap();
    assert_eq!(Some(checkpoint.manifest()), rewritten.manifest.as_ref());
}

#[tokio::test]
async fn newer_equivalent_cut_is_an_immutable_conflict_while_the_base_is_current() {
    let (env, scope, head) = folding_owner().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = store.fence(&head).await.unwrap();
    let original = fold_at(&writer, CUT).await;
    let unpublished = writer.reserve().await.unwrap();
    env.objects
        .reject_current_write
        .store(true, Ordering::Release);
    assert!(matches!(
        unpublished.publish_fold(folded(CUT), vec![]).await,
        Err(ManifestError::Store(StoreError::Unavailable(_)))
    ));

    // Simulate a bad reference to an equivalent manifest that never became visible.
    let objects = env.primary_store();
    let version = unpublished.version();
    let manifest = objects
        .get(&scope.manifest_path(version).unwrap(), None)
        .await
        .unwrap();
    let mut reference = BytesMut::new();
    reference.put_u64_le(version.get());
    reference.put_u32_le(crc32c(&manifest.bytes));
    let path = scope.cut_checkpoint_path(CUT).unwrap();
    objects
        .put(&path, reference.freeze(), PutMode::Create)
        .await
        .unwrap();

    assert!(matches!(
        writer.reserve().await.unwrap().publish_fold(folded(LATER), vec![]).await,
        Err(ManifestError::ImmutableConflict(found)) if found == path
    ));
    let current = store.load_current().await.unwrap().unwrap();
    assert_eq!(current.manifest_version, original.current.manifest_version);
}

#[tokio::test]
async fn same_position_replacement_without_replay_metadata_keeps_the_cut() {
    let (env, scope, head) = folding_owner().await;
    let store = TestManifestStore::new(&env, scope).unwrap();
    let writer = store.fence(&head).await.unwrap();
    let first = fold_at(&writer, CUT).await;
    let replaced = writer
        .reserve()
        .await
        .unwrap()
        .publish(CUT.position, 0, vec![])
        .await
        .unwrap();
    assert!(replaced.manifest.unwrap().folded_replay.is_none());
    fold_at(&writer, LATER).await;

    let checkpoint = store.load_cut_checkpoint(CUT).await.unwrap().unwrap();
    assert_eq!(Some(checkpoint.manifest()), first.manifest.as_ref());
}

#[tokio::test]
async fn checkpoint_reads_reject_a_reference_at_the_wrong_cut() {
    let (env, scope, head) = folding_owner().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = store.fence(&head).await.unwrap();
    fold_at(&writer, CUT).await;
    fold_at(&writer, LATER).await;
    let path = scope.cut_checkpoint_path(CUT).unwrap();
    let reference = env.primary_store().get(&path, None).await.unwrap().bytes;
    let later_path = scope.cut_checkpoint_path(LATER).unwrap();
    env.primary_store()
        .put(&later_path, reference, PutMode::Create)
        .await
        .unwrap();
    assert!(matches!(
        store.load_cut_checkpoint(LATER).await,
        Err(ManifestError::Invalid("fold checkpoint point mismatch"))
    ));
    assert!(matches!(
        writer
            .reserve()
            .await
            .unwrap()
            .publish_fold(folded(point(9)), vec![])
            .await,
        Err(ManifestError::Invalid("fold checkpoint point mismatch"))
    ));
    assert_eq!(
        store
            .load_current()
            .await
            .unwrap()
            .unwrap()
            .applied_position,
        LATER.position
    );
}
