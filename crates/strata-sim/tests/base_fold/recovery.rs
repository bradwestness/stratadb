use strata_node::doc::{
    BatchMutation, BatchRequest, CommittedMutation, DocError, DocLogRecord, DocRecordKind,
    MAX_BATCH_OPS,
};
use strata_node::sst::SstStoreError;
use strata_node::sst::manifest::SstManifest;
use strata_substrate::StoreError;

use super::*;

#[tokio::test]
async fn recovery_checks_the_folded_hlc_and_last_document_position() {
    for change_hlc in [true, false] {
        let (env, mut documents, scope) = open().await;
        write_document(&env, &mut documents, "present").await;
        let last_value = documents.last_mutation_position();
        documents
            .delete(
                &env,
                DeleteRequest {
                    key: key("missing"),
                    if_version: None,
                    idempotency_key: Some("logged-noop".to_owned()),
                },
            )
            .await
            .unwrap();
        assert!(documents.last_mutation_position() > last_value);
        assert_folded_replay_mismatch(&env, documents, &scope, |manifest| {
            if change_hlc {
                manifest.applied_hlc_us += 1;
            } else {
                manifest
                    .folded_replay
                    .as_mut()
                    .unwrap()
                    .last_mutation_position = last_value;
            }
        })
        .await;
    }
}

#[tokio::test]
async fn recovery_checks_the_epoch_of_the_exact_folded_entry() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "prior-epoch").await;
    let owner = documents.into_owner();
    let (claim, token) = publish_successor_claim(&env, &owner).await;
    let successor =
        PartitionOwner::new(OWNER, claim, token, Arc::clone(owner.local_replica())).unwrap();
    let documents =
        PartitionDocumentStore::open_and_activate(successor, &env, DocStoreConfig::default())
            .await
            .unwrap();
    assert_folded_replay_mismatch(&env, documents, &scope, |manifest| {
        let replay = manifest.folded_replay.as_mut().unwrap();
        assert_eq!(replay.applied_epoch, Epoch(2));
        replay.applied_epoch = Epoch(1);
    })
    .await;
}

async fn assert_folded_replay_mismatch(
    env: &PausedEnv,
    documents: PartitionDocumentStore,
    scope: &ManifestScope,
    revise: impl FnOnce(&mut SstManifest),
) {
    let mut published = documents
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap();
    let manifest = published.manifest.as_mut().unwrap();
    let through = manifest.applied_position;
    revise(manifest);
    replace_manifest(env, scope, published).await;
    let owner = documents.into_owner();
    let config = DocStoreConfig::default();
    assert!(matches!(
        PartitionDocumentStore::open_recovered_from_base(reopen_owner(env, &owner).await, env, config.clone()).await,
        Err(DocError::FoldedReplayMismatch(position)) if position == through
    ));
    assert!(matches!(
        PartitionDocumentStore::open_recovered_with_overlay(owner, env, config).await,
        Err(DocError::FoldedReplayMismatch(position)) if position == through
    ));
}

#[tokio::test]
async fn covered_mutations_receive_the_same_codec_checks_as_full_replay() {
    let payload = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 1,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: key("missing"),
        }],
    }
    .encode()
    .unwrap();
    let mut invalid_tag = payload.to_vec();
    invalid_tag[22] = 0;
    let mut invalid_key_len = payload.to_vec();
    invalid_key_len[23..25].fill(0);
    let mut trailing = payload.to_vec();
    trailing.push(0);
    let truncated = &payload[..payload.len() - 1];

    for corrupt in [&invalid_tag[..], &invalid_key_len, &trailing, truncated] {
        assert_recovery_rejects_covered_mutation(Bytes::copy_from_slice(corrupt)).await;
    }
}

async fn assert_recovery_rejects_covered_mutation(payload: Bytes) {
    let (env, documents, scope) = open().await;
    let mut owner = documents.into_owner();
    // The replication layer accepts opaque data. Publish the empty image that would
    // cover the original no-op delete, and replay the damaged journal payload.
    owner.commit_batch(&env, vec![payload]).await.unwrap();
    ManifestStore::new(&env, scope)
        .unwrap()
        .fence(owner.head())
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(owner.commit_index(), 1, vec![])
        .await
        .unwrap();
    assert!(matches!(
        (
            PartitionDocumentStore::open_recovered(reopen_owner(&env, &owner).await, DocStoreConfig::default()).await,
            PartitionDocumentStore::open_recovered_from_base(owner, &env, DocStoreConfig::default()).await,
        ),
        (Err(DocError::Codec(full)), Err(DocError::Codec(base))) if full == base
    ));
}

async fn reopen_owner(env: &PausedEnv, previous: &PartitionOwner) -> PartitionOwner {
    let replica = ReplicaState::open(PARTITION, env.log_device().unwrap())
        .await
        .unwrap();
    let mut owner = PartitionOwner::new(
        OWNER,
        previous.head().clone(),
        previous.head_token().clone(),
        Arc::new(replica),
    )
    .unwrap();
    owner.recover_and_activate(env).await.unwrap();
    owner
}

#[tokio::test]
async fn a_successor_manifest_fence_rejects_the_old_owner_before_opening_tables() {
    let (env, mut documents, scope) = open().await;
    write_document(&env, &mut documents, "fenced").await;
    let published = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let owner = documents.into_owner();
    let (claim, token) = publish_successor_claim(&env, &owner).await;
    let successor = claim.next_activate_at(4, Some(LogPosition(3))).unwrap();
    assert!(matches!(
        cas_update_head(env.primary_store(), &token, &successor)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let manifests = ManifestStore::new(&env, scope).unwrap();
    manifests.fence(&successor).await.unwrap();
    let pinned = manifests.load().await.unwrap().unwrap();
    assert_eq!(pinned.current.writer_epoch, Epoch(2));
    assert_eq!(pinned.manifest, published.manifest);
    env.store
        .delete(&pinned.manifest.unwrap().levels[0][0].path)
        .await
        .unwrap();

    assert!(matches!(
        PartitionDocumentStore::open_recovered_from_base(owner, &env, DocStoreConfig::default())
            .await,
        Err(DocError::Repl(ReplError::Fenced {
            promised_epoch: Epoch(2)
        }))
    ));
}

async fn publish_successor_claim(
    env: &PausedEnv,
    owner: &PartitionOwner,
) -> (PartitionHead, strata_substrate::VersionToken) {
    let claim = owner.head().next_shrink_degraded(OWNER, 3).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(env.primary_store(), owner.head_token(), &claim)
            .await
            .unwrap()
    else {
        panic!("expected the successor claim");
    };
    (head, token)
}

#[tokio::test]
async fn recovery_rechecks_the_head_after_a_table_read() {
    recovery_checks_authority_after_table_read(true).await;
}

#[tokio::test]
async fn recovery_rechecks_the_local_promise_after_a_table_read() {
    recovery_checks_authority_after_table_read(false).await;
}

async fn recovery_checks_authority_after_table_read(advance_head: bool) {
    let (env, mut documents, _) = open().await;
    write_document(&env, &mut documents, "fenced").await;
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let owner = documents.into_owner();
    let successor = async {
        env.store.reached.notified().await;
        if advance_head {
            publish_successor_claim(&env, &owner).await;
        } else {
            fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
        }
        env.store.release.notify_one();
    };
    env.store.pause(Pause::BeforeTableRead);
    let recovered = PartitionDocumentStore::open_recovered_from_base(
        reopen_owner(&env, &owner).await,
        &env,
        DocStoreConfig::default(),
    );
    let mut recovered = Box::pin(recovered);
    tokio::select! {
        biased;
        result = &mut recovered => panic!("recovery finished before the fence: {:?}", result.err()),
        () = successor => {}
    }
    assert!(matches!(
        recovered.await,
        Err(DocError::Repl(ReplError::Fenced {
            promised_epoch: Epoch(2)
        }))
    ));
}

#[tokio::test]
async fn recovery_combines_base_documents_with_suffix_and_exact_idempotency() {
    let (env, mut documents, _) = open().await;
    let kept = key("kept");
    let overwritten = key("overwritten");
    let deleted = key("deleted");
    let mut written = put(&overwritten, br#"{"value":11}"#);
    written.idempotency_key = Some("base-request".into());
    let original = documents.put(&env, written.clone()).await.unwrap();
    let kept_value = documents
        .put(&env, put(&kept, br#"{"value":12}"#))
        .await
        .unwrap();
    documents
        .put(&env, put(&deleted, br#"{"value":13}"#))
        .await
        .unwrap();
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    documents
        .delete(
            &env,
            DeleteRequest {
                key: deleted.clone(),
                if_version: None,
                idempotency_key: Some("base-delete".into()),
            },
        )
        .await
        .unwrap();
    documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    // Recover with no mutation suffix first, so the covered prefix alone must
    // restore the clock floor and the newer tombstone must hide the older put.
    let covered_hlc = documents.hlc().last_hlc_us();
    let mut documents = PartitionDocumentStore::open_recovered_from_base(
        documents.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(documents.hlc().last_hlc_us(), covered_hlc);
    assert!(documents.get(&env, &deleted).await.unwrap().is_none());

    let suffix = documents
        .put(&env, put(&overwritten, br#"{"value":14}"#))
        .await
        .unwrap();
    let through = documents.applied_position();
    let last_mutation = documents.last_mutation_position();

    // Use a zero-sized response cache to exercise the durable idempotency index.
    let config = DocStoreConfig {
        max_idempotency_entries: 0,
        ..DocStoreConfig::default()
    };
    let mut recovered =
        PartitionDocumentStore::open_recovered_from_base(documents.into_owner(), &env, config)
            .await
            .unwrap();
    assert_eq!(recovered.applied_position(), through);
    assert_eq!(recovered.last_mutation_position(), last_mutation);
    assert_eq!(recovered.doc_count(), 2);
    assert_eq!(
        recovered.get(&env, &kept).await.unwrap().unwrap().version,
        kept_value.version
    );
    assert!(recovered.get(&env, &deleted).await.unwrap().is_none());
    let found = recovered.get(&env, &overwritten).await.unwrap().unwrap();
    assert_eq!(found.version, suffix.version);
    assert_eq!(found.json.as_ref(), br#"{"value":14}"#);

    let duplicate = recovered.put(&env, written).await.unwrap();
    assert!(duplicate.deduplicated);
    assert_eq!(duplicate.version, original.version);
    assert_eq!(duplicate.previous, original.previous);
    assert_eq!(recovered.applied_position(), through);
}

#[tokio::test]
async fn recovery_checks_the_referenced_objects_before_serving_the_base() {
    let (env, mut documents, _) = open().await;
    write_document(&env, &mut documents, "missing-sst").await;
    let published = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let manifest = published.manifest.unwrap();
    let path = &manifest.levels[0][0].path;
    env.store.delete(path).await.unwrap();

    assert!(matches!(
        PartitionDocumentStore::open_recovered_from_base(
            documents.into_owner(), &env, DocStoreConfig::default(),
        ).await,
        Err(DocError::BaseStore(SstStoreError::Store(StoreError::NotFound(found)))) if found == *path
    ));
}

#[tokio::test]
async fn recovery_rejects_a_base_ahead_of_the_committed_journal() {
    let (env, documents, scope) = open().await;
    let store = ManifestStore::new(&env, scope).unwrap();
    store
        .fence(documents.owner().head())
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(41), 100, vec![])
        .await
        .unwrap();
    assert!(matches!(
        PartitionDocumentStore::open_recovered_from_base(
            documents.into_owner(), &env, DocStoreConfig::default(),
        ).await,
        Err(DocError::Codec(reason)) if reason == "SST base is ahead of the recovered owner prefix"
    ));
}

#[tokio::test]
async fn over_budget_base_replays_the_journal_and_still_checks_later_tables() {
    let (env, mut documents, _) = open().await;
    let kept = key("kept");
    let mut request = put(&kept, br#"{"value":42}"#);
    request.idempotency_key = Some("kept-request".into());
    let original = documents.put(&env, request.clone()).await.unwrap();
    let first = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let carried = first.manifest.unwrap().levels[0][0].path.clone();

    // The new table alone exceeds the row budget and precedes the carried table.
    fold_deleted_keys(&env, &mut documents, 65_537).await;
    let mut recovered = PartitionDocumentStore::open_recovered_from_base(
        documents.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.doc_count(), 1);
    assert_eq!(
        recovered.get(&env, &kept).await.unwrap().unwrap().version,
        original.version
    );
    assert!(recovered.put(&env, request).await.unwrap().deduplicated);

    env.store.delete(&carried).await.unwrap();
    assert!(matches!(
        PartitionDocumentStore::open_recovered_from_base(
            recovered.into_owner(), &env, DocStoreConfig::default(),
        ).await,
        Err(DocError::BaseStore(SstStoreError::Store(StoreError::NotFound(path)))) if path == carried
    ));
}

async fn fold_deleted_keys(env: &PausedEnv, documents: &mut PartitionDocumentStore, total: usize) {
    for start in (0..total).step_by(MAX_BATCH_OPS) {
        let keys = (start..(start + MAX_BATCH_OPS).min(total))
            .map(|index| key(&format!("deleted-{index:05}")));
        let inserts = keys
            .clone()
            .map(|key| BatchMutation::Put(put(&key, b"{}")))
            .collect();
        let deletes = keys
            .map(|key| {
                BatchMutation::Delete(DeleteRequest {
                    key,
                    if_version: None,
                    idempotency_key: None,
                })
            })
            .collect();
        for ops in [inserts, deletes] {
            documents
                .batch(
                    env,
                    BatchRequest {
                        ops,
                        idempotency_key: None,
                    },
                )
                .await
                .unwrap();
        }
    }
    documents
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap();
}
