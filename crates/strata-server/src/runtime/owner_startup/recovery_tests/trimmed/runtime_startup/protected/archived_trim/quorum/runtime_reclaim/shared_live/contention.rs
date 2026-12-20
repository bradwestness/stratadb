use strata_node::{doc::CommittedFold, repl::JournalCutOwner};
use strata_substrate::{LogError, SharedPrimaryStore};

use crate::runtime::base_adoption::OwnerStore;
use crate::runtime::journal_reclaim::{ProofEnv, ReclaimEnv};
use crate::runtime::owner_startup::recovery_tests::trimmed::fixture::{
    PausedReadbackStore, ServerEnvWithStore,
};

use super::*;

#[tokio::test]
async fn shared_cloud_cut_pins_the_watermark_advanced_during_history_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (store, cut, _) = prepare_staged_reclaim(dir.path()).await;
    let (historical, _) = load_head(&store, PARTITION).await.unwrap();
    let node = start_shared_owner(dir.path()).await;
    let ctx = node.context();
    wait_for_archive(ctx, cut.position).await;
    let documents = ctx.owner_store().await.unwrap();
    let (owner, fold) = capture_proof_inputs(&documents).await;
    let archive = slot_path(&historical, historical.retention_class, 1);
    let readback = Arc::new(PausedReadbackStore::new(
        ctx.env.shared_primary_store(),
        archive,
        1,
    ));
    let env = Arc::new(ServerEnvWithStore {
        env: Arc::clone(&ctx.env),
        store: Arc::clone(&readback),
    });
    let proof = ProofEnv::for_cloud(Arc::clone(&env), owner.head()).unwrap();
    let log = shared_log(ctx.env.as_ref());
    let policy = crate::runtime::TakeoverPolicy::configured(&shared_config(dir.path())).unwrap();
    let original_revision = owner.head().revision;
    let attempt = async |owner: &JournalCutOwner, fold: &CommittedFold| {
        Box::pin(reclaim_one(
            ReclaimEnv {
                env: env.as_ref(),
                proof: Some(&proof),
                allow_staged_barrier: false,
            },
            log,
            owner,
            fold,
            policy.as_ref(),
            ctx.subscribe_shutdown(),
            |bound, replay| {
                let documents = Arc::clone(&documents);
                let proof = &proof;
                async move {
                    assert!(bound.head().revision > original_revision);
                    let evidence = proof
                        .take_evidence()
                        .map_err(|error| LogError::Io(error.to_string()))?;
                    ReclaimMode::Pinned
                        .reserve(ctx, documents, &bound, replay, Some(evidence))
                        .await
                }
            },
        ))
        .await
    };
    let mut reclaim = Box::pin(attempt(&owner, &fold));
    tokio::select! {
        biased;
        () = readback.captured.notified() => {}
        result = &mut reclaim => panic!("trim finished before the historical slot read: {result:?}"),
    }
    let written = write_after_reclamation(&node).await;
    let (advanced, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(
        advanced.owner_history[&written.epoch.0].last_position,
        Some(written.position)
    );
    readback.resume.notify_one();

    let result = reclaim.await;
    let (pinned, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(
        pinned.archived_journal_cut().unwrap().head_revision().get(),
        advanced.revision
    );
    match result {
        Ok(result) => assert!(result.is_some()),
        Err(error) => {
            // The initial compaction can replace CURRENT after the pin CAS.
            // The cut must stay local until a fresh proof rechecks that fold.
            let current =
                ManifestScope::new(NonZeroU64::new(historical.generation).unwrap(), PARTITION)
                    .unwrap()
                    .current_path()
                    .unwrap();
            assert!(
                error
                    .to_string()
                    .ends_with(&format!("precondition failed for {current}")),
                "{error:#}"
            );
            assert_eq!(live_anchor(log).base.point, LogPoint::default());
            let (owner, fold) = capture_proof_inputs(&documents).await;
            assert!(attempt(&owner, &fold).await.unwrap().is_some());
        }
    }
    let barrier = pinned.owner_history[&pinned.epoch.0]
        .first_position
        .unwrap();
    assert_eq!(live_anchor(log).base.point, cut);
    assert_eq!(log.read(barrier, 1).await.unwrap()[0].position, barrier);
    assert_recovers_shared_write(&node, written).await;
    node.shutdown().await.unwrap();
}

async fn capture_proof_inputs(documents: &OwnerStore) -> (JournalCutOwner, CommittedFold) {
    let documents = documents.lock().await;
    (
        documents.owner().capture_live_journal_cut_owner(),
        documents.capture_fold().unwrap(),
    )
}
