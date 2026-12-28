#[cfg(target_os = "linux")]
mod filesystem;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::doc::{PointRead, PutRequest};
use strata_node::sst::manifest::{ManifestStore, SstManifest};

use crate::config::dev_config;
use crate::runtime::RunningNode;

use super::*;

#[tokio::test]
async fn active_owner_compacts_and_adopts_without_losing_overlay_or_pinned_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let ctx = node.context();
    let owner = ctx.owner_store().await.unwrap();
    let key = encode_tuple(&[KeyElement::str("compacted")]).unwrap();
    put_value(ctx, &mut *owner.lock().await, &key, br#"{"value":1}"#).await;

    let capture = owner.lock().await.capture_fold().unwrap();
    let metadata = ManifestStore::new(ctx.env.as_ref(), capture.scope().unwrap()).unwrap();
    let folded = capture
        .publish_for_adoption(ctx.env.as_ref())
        .await
        .unwrap()
        .unwrap();
    let before = visible_manifest(&metadata).await;
    assert_eq!(before.levels[0].len(), 1);
    let pinned = install_fold_and_update(ctx, &owner, &folded, &key).await;

    let after = wait_for_replacement(&metadata, &owner, folded.version()).await;
    assert_eq!(after.levels, vec![Vec::new(), before.levels[0].clone()]);
    assert_eq!(after.applied_position, before.applied_position);
    assert_eq!(after.applied_hlc_us, before.applied_hlc_us);
    assert_eq!(after.folded_replay, before.folded_replay);
    assert_eq!(
        pinned.resolve().await.unwrap().unwrap().json,
        r#"{"value":1}"#
    );
    let updated = owner.lock().await.capture_eventual(&key).unwrap();
    assert!(updated.position() > after.applied_position);
    assert_eq!(
        updated.resolve().await.unwrap().unwrap().json,
        r#"{"value":2}"#
    );
    assert_overlapping_fold_is_compacted_and_adopted(ctx, &owner, &metadata, &key).await;
    node.shutdown().await.unwrap();
}

async fn assert_overlapping_fold_is_compacted_and_adopted(
    ctx: &ServerContext,
    owner: &OwnerStore,
    metadata: &ManifestStore<'_, ServerEnv>,
    key: &Bytes,
) {
    let pinned = owner.lock().await.capture_eventual(key).unwrap();
    let capture = owner.lock().await.capture_fold().unwrap();
    let folded = capture
        .publish_for_adoption(ctx.env.as_ref())
        .await
        .unwrap()
        .unwrap();
    let compacted = wait_for_replacement(metadata, owner, folded.version()).await;
    assert_eq!(
        compacted.levels.iter().map(Vec::len).collect::<Vec<_>>(),
        [0, 1]
    );
    let current = owner.lock().await.capture_eventual(key).unwrap();
    assert_eq!(
        current.resolve().await.unwrap().unwrap().json,
        r#"{"value":2}"#
    );
    // Pinned reads on superseded tables stay valid while GC grace protects them.
    assert_eq!(
        pinned.resolve().await.unwrap().unwrap().json,
        r#"{"value":2}"#
    );
}

#[tokio::test(start_paused = true)]
async fn stalled_compaction_turn_releases_a_waiting_fold_at_the_deadline() {
    let publication = Mutex::new(());
    let started = tokio::sync::Notify::new();
    let mut compaction = std::pin::pin!(bounded_publication_turn(&publication, async {
        started.notify_one();
        std::future::pending::<()>().await;
    }));
    tokio::select! {
        biased;
        () = started.notified() => {}
        result = &mut compaction => panic!("compaction ended before the stall: {result:?}"),
    }
    let mut fold = std::pin::pin!(publication.lock());
    assert!(futures::poll!(&mut fold).is_pending());
    tokio::time::advance(PUBLICATION_TIMEOUT).await;
    assert!(compaction.await.is_err());
    assert!(futures::poll!(&mut fold).is_ready());
}

async fn install_fold_and_update(
    ctx: &ServerContext,
    owner: &OwnerStore,
    folded: &PublishedBase,
    key: &Bytes,
) -> PointRead {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut store = owner.lock().await;
            match folded.try_adopt(ctx.env.as_ref(), &mut store).unwrap() {
                FoldAdoption::Installed => {
                    let pinned = store.capture_eventual(key).unwrap();
                    put_value(ctx, &mut store, key, br#"{"value":2}"#).await;
                    return pinned;
                }
                FoldAdoption::Retry => {
                    drop(store);
                    tokio::task::yield_now().await;
                }
                outcome => panic!("unexpected fold adoption outcome {outcome:?}"),
            }
        }
    })
    .await
    .unwrap()
}

async fn put_value(
    ctx: &ServerContext,
    store: &mut PartitionDocumentStore,
    key: &Bytes,
    value: &'static [u8],
) {
    store
        .put(
            ctx.env.as_ref(),
            PutRequest {
                key: key.clone(),
                json: Bytes::from_static(value),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
}

async fn visible_manifest(metadata: &ManifestStore<'_, ServerEnv>) -> SstManifest {
    metadata.load().await.unwrap().unwrap().manifest.unwrap()
}

async fn wait_for_replacement(
    metadata: &ManifestStore<'_, ServerEnv>,
    owner: &OwnerStore,
    folded_version: u64,
) -> SstManifest {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let installed = owner.lock().await.base_manifest_version();
            if installed > folded_version {
                let manifest = visible_manifest(metadata).await;
                assert_eq!(manifest.manifest_version.get(), installed);
                return manifest;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
