use strata_node::{repl::crc32c, sst::manifest::ManifestStore};

use super::*;

#[tokio::test]
async fn selects_a_retained_exact_fold_and_reclaims_with_archive_proof() {
    let dir = tempfile::tempdir().unwrap();
    let (env, mut documents, expected, cut, expiration) = legacy_cut(dir.path()).await;
    let owner = documents.owner();
    assert!(
        DocumentReplayContext::from_retained_folds(owner, &env, cut)
            .await
            .unwrap()
            .is_none()
    );
    let latest = publish_fold(&documents, &env).await;
    assert_eq!(latest.current.applied_position, expiration.position);
    let log = &env.env.log;
    let guard = log.capture_trim_guard(owner.head().epoch).unwrap().unwrap();
    let captured = DocumentReplayContext::from_retained_folds(owner, &env, cut)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(captured, expected);
    assert_eq!(captured.expiration_point(), expiration);

    let prepared = captured
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap();
    let mut plan = log
        .trimmer()
        .plan_oldest_trim(BTreeMap::from([(log.partition_id(), expiration)]))
        .await
        .unwrap()
        .unwrap();
    let (head, token) = load_head(env.primary_store(), PARTITION).await.unwrap();
    assert_eq!(&head, owner.head());
    let sealed = prepared
        .into_context(&token, guard.replay_anchor())
        .unwrap();
    plan.set_replay_context(log.partition_id(), cut, &sealed.encode())
        .unwrap();
    assert_eq!(
        log.reclaim_oldest_guarded(expiration, plan, &guard)
            .await
            .unwrap(),
        Some(NonZeroU64::MIN)
    );
    assert_eq!(live_anchor(log).base.point, cut);
    assert!(
        DocumentReplayContext::from_retained_folds(owner, &env, cut)
            .await
            .unwrap()
            .is_none()
    );
    assert_live_checkpoint(owner, log, &sealed).await;

    env.clock().advance(Duration::from_secs(301));
    let later = put_point(
        documents
            .put(&env, put_request("expiration-after-reclamation"))
            .await
            .unwrap()
            .version,
    );
    publish_fold(&documents, &env).await;
    let later_cut = DocumentReplayContext::from_retained_folds(documents.owner(), &env, expiration)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(later_cut.expiration_point(), later);
}

#[tokio::test]
async fn a_fold_at_the_retry_window_boundary_does_not_prove_expiration() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, _, cut, expiration) =
        legacy_cut_after(dir.path(), Duration::from_secs(300)).await;
    let latest = publish_fold(&documents, &env).await;
    assert_eq!(latest.current.applied_position, expiration.position);

    assert!(
        DocumentReplayContext::from_retained_folds(documents.owner(), &env, cut)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(live_anchor(&env.env.log).base.point, LogPoint::default());

    let scope = documents.capture_fold().unwrap().scope().unwrap();
    let valid = latest.manifest.unwrap();
    for hlc in [valid.applied_hlc_us - 1, valid.applied_hlc_us + 1] {
        let mut manifest = valid.clone();
        manifest.applied_hlc_us = hlc;
        replace_fold_snapshot(
            &env,
            &scope,
            ManifestSnapshot {
                current: latest.current.clone(),
                manifest: Some(manifest),
            },
        )
        .await;
        assert!(matches!(
            DocumentReplayContext::from_retained_folds(documents.owner(), &env, cut).await,
            Err(DocError::FoldedReplayMismatch(position)) if position == expiration.position
        ));
    }
}

#[tokio::test]
async fn exact_fold_hlc_and_mutation_watermark_must_match_committed_replay() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, _, cut, _) = legacy_cut_after(dir.path(), Duration::from_secs(300)).await;
    publish_fold(&documents, &env).await;
    let scope = documents.capture_fold().unwrap().scope().unwrap();
    let exact = ManifestStore::new(&env, scope.clone())
        .unwrap()
        .load_cut_checkpoint(cut)
        .await
        .unwrap()
        .unwrap();
    // Understating the HLC by one microsecond would expire the retry at the boundary.
    let mut understated_hlc = exact.manifest().clone();
    understated_hlc.applied_hlc_us -= 1;
    let mut earlier_mutation = exact.manifest().clone();
    earlier_mutation
        .folded_replay
        .as_mut()
        .unwrap()
        .last_mutation_position = LogPosition(cut.position.0 - 1);
    for manifest in [understated_hlc, earlier_mutation] {
        let payload = Bytes::from(serde_json::to_vec(&manifest).unwrap());
        let mut reference = manifest.manifest_version.get().to_le_bytes().to_vec();
        reference.extend_from_slice(&crc32c(&payload).to_le_bytes());
        replace_objects(
            &env,
            [
                (
                    scope.manifest_path(manifest.manifest_version).unwrap(),
                    payload,
                ),
                (
                    scope.cut_checkpoint_path(cut).unwrap(),
                    Bytes::from(reference),
                ),
            ],
        )
        .await;
        assert!(matches!(
            DocumentReplayContext::from_retained_folds(documents.owner(), &env, cut).await,
            Err(DocError::FoldedReplayMismatch(position)) if position == cut.position
        ));
    }
}

#[tokio::test]
async fn advancing_the_serving_fold_cannot_substitute_for_a_missing_exact_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, _, cut, _) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    let scope = documents.capture_fold().unwrap().scope().unwrap();
    env.primary_store()
        .delete(&scope.cut_checkpoint_path(cut).unwrap())
        .await
        .unwrap();

    assert!(
        DocumentReplayContext::from_retained_folds(documents.owner(), &env, cut)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_serving_fold_cannot_name_an_activation_barrier_as_the_expiration_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let (mut env, documents, _, cut, expiration) = legacy_cut(dir.path()).await;
    publish_fold(&documents, &env).await;
    drop(documents);
    env.env.boot = env.env.boot.saturating_add(1);
    let owner = activate(&env.env).await;
    let documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let mut snapshot = publish_fold(&documents, &env).await;
    let barrier = snapshot.current.applied_position;
    assert_eq!(
        DocumentReplayContext::from_retained_folds(documents.owner(), &env, cut)
            .await
            .unwrap()
            .unwrap()
            .expiration_point(),
        expiration
    );
    let manifest = snapshot.manifest.as_mut().unwrap();
    let replay = manifest.folded_replay.as_mut().unwrap();
    assert!(replay.last_mutation_position < barrier);
    replay.last_mutation_position = barrier;

    let scope = documents.capture_fold().unwrap().scope().unwrap();
    replace_fold_snapshot(&env, &scope, snapshot).await;

    assert!(matches!(
        DocumentReplayContext::from_retained_folds(documents.owner(), &env, cut).await,
        Err(DocError::FoldedReplayMismatch(position)) if position == barrier
    ));
}

async fn replace_fold_snapshot(
    env: &ScopedJournalEnv,
    scope: &ManifestScope,
    mut snapshot: ManifestSnapshot,
) {
    let manifest = snapshot.manifest.as_ref().unwrap();
    let path = scope.manifest_path(manifest.manifest_version).unwrap();
    let data = Bytes::from(serde_json::to_vec(manifest).unwrap());
    snapshot.current.manifest_crc32c = Some(crc32c(&data));
    let current = scope.current_path().unwrap();
    let pointer = Bytes::from(serde_json::to_vec(&snapshot.current).unwrap());
    replace_objects(env, [(path, data), (current, pointer)]).await;
}

async fn replace_objects(env: &ScopedJournalEnv, objects: [(ObjectPath, Bytes); 2]) {
    let store = env.primary_store();
    for (path, body) in objects {
        let token = store.head(&path).await.unwrap().token;
        store
            .put(&path, body, PutMode::Update(token))
            .await
            .unwrap();
    }
}
