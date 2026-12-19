use std::{pin::pin, time::Duration};

use strata_node::doc::{ColdMutationRead, MutationReads};

use super::*;

async fn require_cold_read(
    env: &PausedEnv,
    store: &mut PartitionDocumentStore,
    request: &PutRequest,
    reads: &MutationReads,
) -> ColdMutationRead {
    match store
        .put_with_reads(env, request, Some(reads), |_| true)
        .await
    {
        Err(DocError::MutationReadRequired(read)) => read,
        other => panic!("expected a detached before-image lookup, got {other:?}"),
    }
}

#[tokio::test]
async fn live_fold_mutation_can_resolve_overlapping_cold_tables_past_the_staging_deadline() {
    let (env, mut store) = overlay().await;
    let doc = key("overlap");
    store.put(&env, put(&doc, OLD)).await.unwrap();
    publish(&env, &store).await;
    let latest = store.put(&env, put(&doc, NEW)).await.unwrap().version;
    assert!(adopt(&publish(&env, &store).await, &env, &mut store));
    let unrelated = key("resident");
    store.put(&env, put(&unrelated, OLD)).await.unwrap();
    let store = tokio::sync::Mutex::new(store);

    let mut request = put(&doc, OLD);
    request.if_version = Some(latest);
    let mut reads = MutationReads::default();
    let read = {
        let mut documents = store.lock().await;
        require_cold_read(&env, &mut documents, &request, &reads).await
    };
    env.store.pause(Pause::BeforeTableRead);
    let release_reads = async {
        for index in 0..2 {
            env.store.reached.notified().await;
            // The owner can still serve an overlay read during a cold fill.
            assert!(
                store
                    .try_lock()
                    .unwrap()
                    .get(&env, &unrelated)
                    .await
                    .unwrap()
                    .is_some()
            );
            env.clock().world().advance(Duration::from_millis(2_500));
            if index == 0 {
                env.store.pause(Pause::BeforeTableRead);
            }
            env.store.release.notify_one();
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(reads.resolve(read), release_reads)
    })
    .await
    .unwrap();
    result.unwrap();

    let result = store
        .lock()
        .await
        .put_with_reads(&env, &request, Some(&reads), |_| true)
        .await
        .unwrap();
    let previous = result.previous.unwrap();
    assert_eq!(previous.version, latest);
    assert_eq!(previous.json.as_ref(), NEW);
}

#[tokio::test]
async fn mutation_before_images_are_revalidated_against_overlay_and_replacement_base() {
    let (env, mut store) = overlay().await;
    let doc = key("changed");
    let original = store.put(&env, put(&doc, OLD)).await.unwrap().version;
    assert!(adopt(&publish(&env, &store).await, &env, &mut store));
    let mut request = put(&doc, OLD);
    request.if_version = Some(original);
    let mut reads = MutationReads::default();
    let read = require_cold_read(&env, &mut store, &request, &reads).await;
    reads.resolve(read).await.unwrap();

    let newer = store.put(&env, put(&doc, NEW)).await.unwrap().version;
    assert!(matches!(
        store.put_with_reads(&env, &request, Some(&reads), |_| true).await,
        Err(DocError::VersionMismatch { actual: Some(actual), .. }) if actual == newer
    ));
    assert!(adopt(&publish(&env, &store).await, &env, &mut store));
    reads.retain_current(&store);
    let read = require_cold_read(&env, &mut store, &request, &reads).await;
    reads.resolve(read).await.unwrap();
    assert!(matches!(
        store.put_with_reads(&env, &request, Some(&reads), |_| true).await,
        Err(DocError::VersionMismatch { actual: Some(actual), .. }) if actual == newer
    ));
}

#[tokio::test]
async fn a_paused_before_image_survives_compaction_but_not_owner_replacement() {
    let (env, mut store) = overlay().await;
    let doc = key("compacted");
    let original = store.put(&env, put(&doc, OLD)).await.unwrap().version;
    let folded = publish(&env, &store).await;
    assert!(adopt(&folded, &env, &mut store));
    let mut compaction = store
        .capture_fold()
        .unwrap()
        .prepare_compaction_promotion(&env)
        .await
        .unwrap()
        .unwrap()
        .reserve()
        .await
        .unwrap();
    let mut request = put(&doc, NEW);
    request.if_version = Some(original);
    let mut reads = MutationReads::default();
    let read = require_cold_read(&env, &mut store, &request, &reads).await;
    env.store.pause(Pause::HoldTableReadback);
    {
        let mut lookup = pin!(reads.resolve(read));
        tokio::select! {
            biased;
            () = env.store.reached.notified() => {}
            result = &mut lookup => panic!("before-image completed before the pause: {result:?}"),
        }
        let promoted = compaction.publish().await.unwrap();
        assert_eq!(promoted.applied(), folded.applied());
        assert!(adopt(&promoted, &env, &mut store));
        env.store.release.notify_one();
        lookup.await.unwrap();
    }
    reads.retain_current(&store);
    // Validate staging against the retained before-image without appending a write.
    assert!(matches!(
        store
            .put_with_reads(&env, &request, Some(&reads), |_| false)
            .await,
        Err(DocError::WriteAdmissionClosed)
    ));
    let mut replacement = PartitionDocumentStore::open_recovered_with_overlay(
        store.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    reads.retain_current(&replacement);
    require_cold_read(&env, &mut replacement, &request, &reads).await;
}
