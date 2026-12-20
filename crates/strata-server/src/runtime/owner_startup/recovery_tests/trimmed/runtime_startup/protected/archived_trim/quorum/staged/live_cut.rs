use strata_node::archive::CheckpointRetentionPolicy;
use strata_node::coord::RetentionClass;

use super::*;

#[tokio::test(start_paused = true)]
async fn owner_keeps_staging_after_a_verified_live_cut_covers_its_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(dir.path()).await;
    let (documents, barrier, tasks) = open_with_staged_archive(&env, A5ArchiveMode::Staged).await;
    let (mut documents, context, cut, expiration) = write_cut(&env, documents).await;
    publish_fold(&documents, &env).await;
    let owner = documents.owner();
    let head = owner.head().clone();
    let mut captured = owner.capture_live_journal_cut_owner();
    publish_staged_catalog(&env, &head, usize::MAX).await;
    let log = &env.env.log;
    let anchor = live_anchor(log);
    let retention = CheckpointRetentionPolicy::new([head.retention_class].into(), BTreeMap::new());
    let context = context
        .capture_staged_archived_cut(&mut captured, &env, &retention)
        .await
        .unwrap()
        .into_live_context(&captured, &anchor)
        .unwrap();

    assert!(captured.matches(documents.owner()));
    reclaim_first_cut(log, &context, expiration).await;
    assert!(barrier <= cut.position);
    assert_eq!(live_anchor(log).base.point, cut);
    assert_eq!(
        log.read(barrier, 1).await.unwrap()[0].position,
        expiration.position
    );
    let after = put_point(
        documents
            .put(&env, put_request("after-reclaimed-staged-barrier"))
            .await
            .unwrap()
            .version,
    );
    assert_eq!(after.epoch, head.epoch);
    assert_eq!(after.position, LogPosition(expiration.position.0 + 1));
    assert_eq!(
        documents.owner().head().owner_node_epoch,
        head.owner_node_epoch
    );
    assert_eq!(documents.owner().commit_index(), after.position);
    assert!(!captured.matches(documents.owner()));
    tasks.finish(documents).await;
}

#[tokio::test(start_paused = true)]
async fn a_live_staged_cut_requires_the_protected_copy_of_its_current_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let env = quorum_env(dir.path()).await;
    let (documents, _, tasks) = open_with_staged_archive(&env, A5ArchiveMode::Staged).await;
    let (documents, context, _, _) = write_cut(&env, documents).await;
    publish_fold(&documents, &env).await;
    let head = documents.owner().head();
    let mut owner = documents.owner().capture_journal_cut_owner();
    publish_staged_catalog(&env, head, usize::MAX).await;
    let initial = live_anchor(&env.env.log);
    let unprotected =
        CheckpointRetentionPolicy::new([RetentionClass::Archive].into(), BTreeMap::new());
    assert!(matches!(
        context
            .clone()
            .capture_staged_archived_cut(&mut owner, &env, &unprotected)
            .await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::Invalid(_)))
    ));
    let retention = CheckpointRetentionPolicy::new([head.retention_class].into(), BTreeMap::new());
    env.primary_store()
        .delete(&staged_barrier_slot(head))
        .await
        .unwrap();
    assert!(matches!(
        context
            .capture_staged_archived_cut(&mut owner, &env, &retention)
            .await,
        Err(DocError::ReclaimedReplay(
            ReclaimedReplayError::TrimArchive(_)
        ))
    ));
    assert_eq!(live_anchor(&env.env.log), initial);
    tasks.finish(documents).await;
}
