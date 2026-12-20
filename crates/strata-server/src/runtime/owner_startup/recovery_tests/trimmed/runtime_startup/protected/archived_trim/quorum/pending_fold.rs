use strata_node::coord::head::{ArchiveFenceRef, SealedRecoveryAnchor};
use strata_substrate::VersionToken;

use super::*;

#[tokio::test]
async fn pending_claim_requires_the_pinned_fold_after_current_advances() {
    let dir = tempfile::tempdir().unwrap();
    let (env, documents, context, _, expiration) = legacy_cut(dir.path()).await;
    let published = publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let log = &env.env.log;
    let context = context
        .capture_archived_recovery_prefix(owner, &env, BTreeMap::new())
        .await
        .unwrap()
        .into_context(owner.head_token(), &live_anchor(log))
        .unwrap();
    assert!(context.encode().starts_with(b"STNJDOC3"));

    let full_dir = tempfile::tempdir().unwrap();
    let full = open_quorum_journal(full_dir.path());
    full.save_meta(&log.load_meta().await.unwrap().unwrap())
        .await
        .unwrap();
    for entry in log.read(LogPosition(1), 8).await.unwrap() {
        full.append(None, &[entry]).await.unwrap();
    }
    reclaim_first_cut(log, &context, expiration).await;
    drop(documents);

    let mut successor = ScopedJournalEnv {
        env: env.env.replace_log(full),
        partition: PARTITION,
    };
    successor.env.boot = successor.env.boot.saturating_add(1);
    let (head, token, pin) = successor_fold_and_pin(&successor, expiration).await;
    log.save_meta(&ReplicaMeta {
        promised_epoch: head.epoch,
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    log.append(
        None,
        &successor.env.log.read(pin.point.position, 1).await.unwrap(),
    )
    .await
    .unwrap();
    let pending = publish_interrupted_claim(&env, &head, &token, pin.clone()).await;

    let replica = ReplicaState::open(PARTITION, log).await.unwrap();
    ReclaimedJournalStartup::prepare_pending_sealed_owner_at_head(
        &env,
        &replica,
        PEER,
        pending.clone(),
    )
    .await
    .unwrap()
    .unwrap()
    .install(&env, &replica)
    .await
    .unwrap();
    assert_eq!(replica.commit_index().await, pin.point.position);

    let scope = ManifestScope::new(published.current.generation, PARTITION).unwrap();
    let witness_manifest = scope
        .manifest_path(NonZeroU64::new(published.current.manifest_version).unwrap())
        .unwrap();
    env.primary_store().delete(&witness_manifest).await.unwrap();
    let replica = ReplicaState::open(PARTITION, log).await.unwrap();
    let Err(error) = ReclaimedJournalStartup::prepare_pending_sealed_owner_at_head(
        &env, &replica, PEER, pending,
    )
    .await
    else {
        panic!("pending claim was admitted without its pinned fold");
    };
    assert!(
        error.to_string().contains(witness_manifest.as_str()),
        "{error:?}"
    );
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

async fn successor_fold_and_pin(
    env: &ScopedJournalEnv,
    expiration: LogPoint,
) -> (PartitionHead, VersionToken, SealedRecoveryAnchor) {
    let owner = activate(&env.env).await;
    let barrier = owner.local_replica().last_point().await;
    assert!(barrier.position > expiration.position);
    let mut documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, env, DocStoreConfig::default())
            .await
            .unwrap();
    let barrier_fold = publish_fold(&documents, env).await;
    let after = put_point(
        documents
            .put(env, put_request("ahead-of-pending-claim"))
            .await
            .unwrap()
            .version,
    );
    let scope = documents.capture_fold().unwrap().scope().unwrap();
    let pin = DocumentReplayContext::new(scope, barrier, after, &barrier_fold)
        .unwrap()
        .capture_sealed_recovery_prefix(documents.owner(), env)
        .await
        .unwrap()
        .into_context(documents.owner().head_token(), &live_anchor(&env.env.log))
        .unwrap()
        .sealed_recovery_anchor()
        .unwrap();
    assert_eq!(
        publish_fold(&documents, env).await.current.applied_position,
        after.position
    );
    let owner = documents.owner();
    (owner.head().clone(), owner.head_token().clone(), pin)
}

async fn publish_interrupted_claim(
    env: &ScopedJournalEnv,
    head: &PartitionHead,
    token: &VersionToken,
    pin: SealedRecoveryAnchor,
) -> (PartitionHead, VersionToken) {
    let fence = ArchiveFenceRef {
        survivor_node: head.owner.clone(),
        next_seq: 1,
    };
    let mut pending = head
        .next_takeover_with_node_epoch(PEER, 1, head.write_nonce + 1, Some(fence))
        .unwrap();
    pending.sealed_recovery_required = true;
    pending.sealed_recovery_anchor = Some(Box::new(pin));
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(env.primary_store(), token, &pending)
            .await
            .unwrap()
    else {
        panic!("the pending claim should publish");
    };
    (head, token)
}
