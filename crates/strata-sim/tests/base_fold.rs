//! Verifies committed document folds through the real journal and object-store APIs.

#[path = "base_fold/adoption.rs"]
mod adoption;
#[path = "base_fold/overlay.rs"]
mod overlay;
#[path = "base_fold/paused_store.rs"]
mod paused_store;
#[path = "base_fold/recovery.rs"]
mod recovery;
#[path = "base_fold/replica_view.rs"]
mod replica_view;

use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{
    HeadCasOutcome, PartitionHead, cas_update_head, create_head, fence_local_promised_epoch,
};
use strata_node::doc::{
    CommittedFold, DeleteRequest, DocStoreConfig, FoldError, PartitionDocumentStore, PutRequest,
};
use strata_node::repl::{PartitionOwner, ReplError, ReplicaState, crc32c};
use strata_node::sst::{
    BaseSnapshot,
    manifest::{ManifestError, ManifestScope, ManifestSnapshot, ManifestStore},
};
use strata_sim::{SimEnv, SimObjectStore};
use strata_substrate::{Env, Epoch, LogDevice, LogPosition, ObjectPath, ObjectStore, Redundancy};

use paused_store::{Pause, PausedEnv, is_sst};

const PARTITION: &str = "p0";
const OWNER: &str = "owner";

async fn open() -> (PausedEnv, PartitionDocumentStore, ManifestScope) {
    let primary = Arc::new(SimObjectStore::new(53, Redundancy::MultiZone));
    let env = PausedEnv::new(
        SimEnv::for_node(OWNER, "a", 91, &primary, true).with_boot_incarnation(NonZeroU64::MIN),
    );
    let head = PartitionHead::initial(PARTITION, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(PARTITION, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let documents =
        PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    (env, documents, scope)
}

async fn replace_manifest(env: &PausedEnv, scope: &ManifestScope, mut snapshot: ManifestSnapshot) {
    let manifest = snapshot.manifest.as_ref().unwrap();
    let encoded = serde_json::to_vec(manifest).unwrap();
    snapshot.current.manifest_crc32c = Some(crc32c(&encoded));
    let manifest_path = scope.manifest_path(manifest.manifest_version).unwrap();
    let current_path = scope.current_path().unwrap();
    for (path, contents) in [
        (manifest_path, encoded),
        (current_path, serde_json::to_vec(&snapshot.current).unwrap()),
    ] {
        let token = env.store.head(&path).await.unwrap().token;
        env.store
            .put(
                &path,
                contents.into(),
                strata_substrate::PutMode::Update(token),
            )
            .await
            .unwrap();
    }
}

fn key(name: &str) -> Bytes {
    encode_tuple(&[KeyElement::str(name)]).unwrap()
}

fn put(key: &Bytes, json: &'static [u8]) -> PutRequest {
    PutRequest {
        key: key.clone(),
        json: Bytes::from_static(json),
        if_version: None,
        if_not_exists: false,
        idempotency_key: None,
    }
}

#[tokio::test]
async fn folds_only_the_captured_prefix_then_carries_older_documents_and_new_tombstones() {
    let (env, mut documents, scope) = open().await;
    let first_key = key("first");
    let kept_key = key("kept");
    let late_key = key("late");
    let first = documents
        .put(&env, put(&first_key, br#"{"value":42}"#))
        .await
        .unwrap();
    let kept = documents
        .put(&env, put(&kept_key, br#"{"value":43}"#))
        .await
        .unwrap();
    let captured = documents.capture_fold().unwrap();

    let deletion = documents
        .delete(
            &env,
            DeleteRequest {
                key: first_key.clone(),
                if_version: Some(first.version),
                idempotency_key: Some("deletion".into()),
            },
        )
        .await
        .unwrap()
        .version
        .unwrap();
    let late = documents
        .put(&env, put(&late_key, br#"{"value":44}"#))
        .await
        .unwrap();

    let folded = captured.publish(&env).await.unwrap().unwrap();
    assert_eq!(folded.current.applied_position, kept.version.position);
    let first_fold = BaseSnapshot::load(&env, scope.clone()).await.unwrap();
    let found = first_fold.get(&first_key).await.unwrap().unwrap();
    assert_eq!(found.version, first.version);
    assert_eq!(found.value, Some(Bytes::from_static(br#"{"value":42}"#)));
    assert!(first_fold.get(&late_key).await.unwrap().is_none());

    let next_fold = documents.capture_fold().unwrap();
    let folded = next_fold.publish(&env).await.unwrap().unwrap();
    assert_eq!(folded.current.applied_position, late.version.position);
    let latest = BaseSnapshot::load(&env, scope).await.unwrap();
    let tombstone = latest.get(&first_key).await.unwrap().unwrap();
    assert_eq!(tombstone.version, deletion);
    assert_eq!(tombstone.value, None);
    assert_eq!(
        latest.get(&kept_key).await.unwrap().unwrap().version,
        kept.version
    );
    assert_eq!(
        latest.get(&late_key).await.unwrap().unwrap().version,
        late.version
    );
    assert_eq!(
        first_fold.get(&first_key).await.unwrap().unwrap().version,
        first.version
    );
    assert!(next_fold.publish(&env).await.unwrap().is_none());
    assert!(captured.publish(&env).await.unwrap().is_none());
}

#[tokio::test]
async fn durable_replica_fence_prevents_a_captured_fold_from_advancing_visibility() {
    let (env, mut documents, scope) = open().await;
    let active = documents.capture_fold().unwrap();
    assert_eq!(
        active
            .publish(&env)
            .await
            .unwrap()
            .unwrap()
            .current
            .applied_position,
        LogPosition(1),
    );

    documents
        .put(&env, put(&key("unfolded"), br#"{"value":42}"#))
        .await
        .unwrap();
    let captured = documents.capture_fold().unwrap();
    let log = env.log_device().unwrap();
    let mut meta = log.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = Epoch(2);
    log.save_meta(&meta).await.unwrap();
    assert!(matches!(
        captured.publish(&env).await,
        Err(FoldError::Replica(ReplError::Fenced {
            promised_epoch: Epoch(2)
        }))
    ));
    let visible = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(visible.applied_position(), LogPosition(1));
    assert!(visible.get(&key("unfolded")).await.unwrap().is_none());
}

async fn pause_fold<'a>(
    env: &'a PausedEnv,
    fold: &'a CommittedFold,
    pause: Pause,
) -> impl Future<Output = Result<Option<ManifestSnapshot>, FoldError>> + 'a {
    env.store.pause(pause);
    let mut publish = Box::pin(fold.publish(env));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut publish => panic!("fold finished before reaching pause: {result:?}"),
    }
    publish
}

async fn sst_paths(env: &PausedEnv) -> Vec<ObjectPath> {
    env.store
        .list(None, None)
        .await
        .unwrap()
        .into_iter()
        .map(|meta| meta.path)
        .filter(is_sst)
        .collect()
}

async fn write_document(env: &PausedEnv, documents: &mut PartitionDocumentStore, name: &str) {
    documents
        .put(env, put(&key(name), br#"{"value":42}"#))
        .await
        .unwrap();
}

#[tokio::test]
async fn local_fence_during_upload_prevents_visibility() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "fenced").await;
    let fold = documents.capture_fold().unwrap();
    let publish = pause_fold(&env, &fold, Pause::TableCreated).await;
    assert_eq!(sst_paths(&env).await.len(), 1);

    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    env.store.release.notify_one();
    assert!(matches!(
        publish.await,
        Err(FoldError::Replica(ReplError::Fenced {
            promised_epoch: Epoch(2)
        }))
    ));
    let visible = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(visible.applied_position(), LogPosition(0));
    assert_eq!(sst_paths(&env).await.len(), 1);
}

#[tokio::test]
async fn stale_reservations_cannot_supersede_an_admitted_fold_after_a_replica_promise() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "admitted").await;
    let admitted = documents.capture_fold().unwrap();
    let stale = documents.capture_fold().unwrap();
    let publish = pause_fold(&env, &admitted, Pause::BeforeVisibility).await;
    let metadata = ManifestStore::new(&env, scope.clone()).unwrap();
    let writer = metadata.fence(documents.owner().head()).await.unwrap();
    let reserved = metadata.load().await.unwrap().unwrap().current;

    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    assert!(matches!(
        stale.publish(&env).await,
        Err(FoldError::Replica(ReplError::Fenced {
            promised_epoch: Epoch(2)
        }))
    ));
    assert!(matches!(
        writer.reserve().await,
        Err(ManifestError::ReplicaPromise(Epoch(2)))
    ));
    assert_eq!(metadata.load().await.unwrap().unwrap().current, reserved);

    env.store.release.notify_one();
    let published = publish.await.unwrap().unwrap();
    assert_eq!(
        published.current.manifest_version,
        reserved.reserved_through
    );
    let visible = BaseSnapshot::load(&env, scope).await.unwrap();
    assert!(visible.get(&key("admitted")).await.unwrap().is_some());
}

#[tokio::test]
async fn public_reservation_cannot_submit_visibility_after_a_replica_promise() {
    let (env, documents, scope) = open().await;
    let metadata = ManifestStore::new(&env, scope).unwrap();
    let writer = metadata.fence(documents.owner().head()).await.unwrap();
    let reservation = writer.reserve().await.unwrap();
    let reserved = metadata.load().await.unwrap().unwrap().current;

    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    assert!(matches!(
        reservation.publish(LogPosition(1), 0, vec![]).await,
        Err(ManifestError::ReplicaPromise(Epoch(2)))
    ));
    assert_eq!(metadata.load().await.unwrap().unwrap().current, reserved);
}

#[tokio::test]
async fn concurrent_admitted_reservation_preserves_visibility_when_it_wins_the_token() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "admitted").await;
    let fold = documents.capture_fold().unwrap();
    let publish = pause_fold(&env, &fold, Pause::BeforeVisibility).await;
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    let writer = store.fence(documents.owner().head()).await.unwrap();

    env.store.pause(Pause::BeforeReservation);
    let mut competing = std::pin::pin!(writer.reserve());
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut competing => panic!("reservation ended before its CAS: {}", result.is_ok()),
    }
    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    env.store.release_reservation.notify_one();
    assert_eq!(competing.await.unwrap().version().get(), 2);
    env.store.release.notify_one();
    assert!(matches!(
        publish.await,
        Err(FoldError::Manifest(ManifestError::Conflict))
    ));

    let snapshot = store.load().await.unwrap().unwrap();
    assert_eq!(snapshot.current.reserved_through, 2);
    assert_eq!(snapshot.current.applied_position, LogPosition(0));
    assert!(snapshot.manifest.is_none());
}

#[tokio::test]
async fn successor_manifest_fence_rejects_a_fold_already_admitted_to_publish() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "admitted").await;
    let fold = documents.capture_fold().unwrap();
    let publish = pause_fold(&env, &fold, Pause::BeforeVisibility).await;

    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    let owner = documents.owner();
    let claim = owner.head().next_shrink_degraded(OWNER, 3).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(env.primary_store(), owner.head_token(), &claim)
            .await
            .unwrap()
    else {
        panic!("expected the successor claim");
    };
    let successor = head.next_activate_at(4, Some(LogPosition(3))).unwrap();
    assert!(matches!(
        cas_update_head(env.primary_store(), &token, &successor)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    ManifestStore::new(&env, scope.clone())
        .unwrap()
        .fence(&successor)
        .await
        .unwrap();

    env.store.release.notify_one();
    assert!(matches!(
        publish.await,
        Err(FoldError::Manifest(ManifestError::Conflict))
    ));
    let visible = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(visible.applied_position(), LogPosition(0));
}

#[tokio::test]
async fn cancellation_after_table_create_reuses_the_original_path() {
    let (env, mut documents, _) = open().await;
    write_document(&env, &mut documents, "reused").await;
    let fold = documents.capture_fold().unwrap();
    let publish = pause_fold(&env, &fold, Pause::TableCreated).await;
    let original = sst_paths(&env).await;
    assert_eq!(original.len(), 1);
    drop(publish);
    env.store.release.notify_one();

    let published = fold.publish(&env).await.unwrap().unwrap();
    assert_eq!(published.current.manifest_version, 1);
    assert_eq!(published.manifest.unwrap().levels[0][0].path, original[0]);
    assert_eq!(sst_paths(&env).await, original);
}

#[tokio::test]
async fn superseded_reservation_preserves_the_winners_visible_prefix() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "prior").await;
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let carried = sst_paths(&env).await;
    write_document(&env, &mut documents, "shared").await;
    let loser = documents.capture_fold().unwrap();
    let publish = pause_fold(&env, &loser, Pause::TableCreated).await;
    let before_winner = sst_paths(&env).await;
    assert_eq!(before_winner.len(), 2);
    let losing_path = before_winner
        .iter()
        .find(|path| !carried.contains(path))
        .unwrap();

    write_document(&env, &mut documents, "winner").await;
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    env.store.release.notify_one();
    assert!(matches!(
        publish.await,
        Err(FoldError::Manifest(ManifestError::Conflict))
    ));

    let remaining = sst_paths(&env).await;
    assert_eq!(remaining.len(), 3);
    assert!(remaining.contains(&carried[0]));
    assert!(remaining.contains(losing_path));
    let visible = BaseSnapshot::load(&env, scope).await.unwrap();
    for name in ["prior", "shared", "winner"] {
        assert!(visible.get(&key(name)).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn canceled_visibility_retains_tables_carried_by_a_later_publication() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "first").await;
    let first = documents.capture_fold().unwrap();
    let publish = pause_fold(&env, &first, Pause::AfterVisibility).await;
    drop(publish);
    env.store.release.notify_one();
    assert!(!first.reservation_superseded(&env).await.unwrap());

    write_document(&env, &mut documents, "second").await;
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        first.publish(&env).await,
        Err(FoldError::Manifest(ManifestError::Ambiguous(_)))
    ));
    assert!(first.reservation_superseded(&env).await.unwrap());
    assert_eq!(sst_paths(&env).await.len(), 2);
    let visible = BaseSnapshot::load(&env, scope).await.unwrap();
    for name in ["first", "second"] {
        assert!(visible.get(&key(name)).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn ambiguous_fold_reuses_the_reservation_made_after_a_concurrent_publication() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "prior").await;
    let concurrent = documents.capture_fold().unwrap();
    write_document(&env, &mut documents, "pending").await;
    let fold = documents.capture_fold().unwrap();
    let metadata = ManifestStore::new(&env, scope).unwrap();
    assert!(metadata.load().await.unwrap().is_none());

    let base = concurrent.publish(&env).await.unwrap().unwrap().current;
    env.store.pause(Pause::LoseVisibilityReply);
    assert!(matches!(
        fold.publish(&env).await,
        Err(FoldError::Manifest(ManifestError::Ambiguous(_)))
    ));
    let reserved = metadata.load().await.unwrap().unwrap().current;
    assert_eq!(reserved.manifest_version, base.manifest_version);
    assert_eq!(reserved.reserved_through, base.manifest_version + 1);
    assert!(!fold.reservation_superseded(&env).await.unwrap());
    let paths = sst_paths(&env).await;

    let published = fold.publish(&env).await.unwrap().unwrap().current;
    assert_eq!(published.manifest_version, reserved.reserved_through);
    assert_eq!(published.applied_position, fold.through());
    assert_eq!(sst_paths(&env).await, paths);
}
