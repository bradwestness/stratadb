use std::num::NonZeroU64;

use strata_node::coord::{
    A5ArchiveMode, ArchiveFenceRef, HeadCasOutcome, LivenessRenewer, cas_update_head,
};
use strata_substrate::{Epoch, LogPosition};

use super::super::tests::{staged_startup_config, startup_context};
use super::*;

pub(super) async fn staged_context(
    dir: &std::path::Path,
    shared_only_a5: bool,
) -> (
    Arc<ServerContext>,
    HeadRecord,
    impl FnOnce(&Arc<ServerContext>) -> JoinHandle<Result<()>>,
) {
    let cfg = staged_startup_config(dir);
    let (mut ctx, head, token) = startup_context(&cfg, 1).await;
    ctx.shared_only_a5 = shared_only_a5;
    ctx.staged_a5 = TakeoverPolicy::configured(&cfg)
        .unwrap()
        .map(|policy| policy.streams().clone());
    let uploader = archive_runtime::prepare_bootstrap(
        &mut ctx,
        Some(&mut (head.clone(), token.clone())),
        None,
    )
    .await
    .unwrap()
    .unwrap();
    (
        Arc::new(ctx),
        (head, token),
        move |ctx: &Arc<ServerContext>| uploader.spawn(ctx),
    )
}

#[tokio::test]
async fn pending_shared_shrink_opens_a_staged_worker_for_quorum_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = staged_startup_config(dir.path());
    let (mut ctx, head, token) = startup_context(&cfg, 7).await;
    let takeover = TakeoverPolicy::configured(&cfg).unwrap().unwrap();
    ctx.staged_a5 = Some(takeover.streams().clone());
    let mut shared = head.next_activate_at(2, Some(LogPosition(1))).unwrap();
    shared.owner_node_epoch = 6;
    shared.shared_a5_since_epoch = NonZeroU64::new(1);
    let entry = shared.owner_history.get_mut(&1).unwrap();
    entry.node_epoch = 6;
    entry.last_position = Some(LogPosition(1));
    entry.a5_archive_mode = A5ArchiveMode::Shared;
    let pending = shared
        .next_add_learner("node-b", 3)
        .unwrap()
        .next_promote_regrow("node-b", 4)
        .unwrap()
        .next_activate_at(5, Some(LogPosition(2)))
        .unwrap()
        .next_shrink_degraded("node-a", 6)
        .unwrap();
    assert!(pending.uses_shared_a5());
    assert!(
        !takeover
            .recovers_on_startup(&ctx, &pending, &token, ctx.replica.as_ref().unwrap())
            .await
            .unwrap()
    );
    assert!(
        archive_runtime::prepare_bootstrap(&mut ctx, Some(&mut (pending.clone(), token)), None)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        ctx.bootstrap_archive
            .as_ref()
            .unwrap()
            .queue(&pending)
            .is_ok()
    );
}

async fn wait_for_archive(ctx: &ServerContext, head: HeadRecord) -> PendingActivation {
    let Startup::WaitForArchive(pending) = activate_starting_owner(ctx, Some(head), None, None)
        .await
        .unwrap()
    else {
        panic!("expected pending staged activation");
    };
    pending
}

#[tokio::test(start_paused = true)]
async fn takeover_between_pending_head_reads_keeps_the_former_owner_online() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, old, _uploader) = staged_context(dir.path(), false).await;
    let pending = wait_for_archive(&ctx, old.clone()).await;
    let successor = old
        .0
        .next_takeover(
            "node-b",
            old.0.write_nonce.wrapping_add(1),
            Some(ArchiveFenceRef {
                survivor_node: "node-a".into(),
                next_seq: 1,
            }),
        )
        .unwrap();
    let mut first_read = Some(old);
    let store = ctx.env.primary_store();
    let load = || {
        let old_head = first_read.take();
        let successor = &successor;
        async move {
            if let Some(old) = old_head {
                assert!(matches!(
                    cas_update_head(store, &old.1, successor).await?,
                    HeadCasOutcome::Committed { .. }
                ));
                return Ok(old);
            }
            load_head(store, "p0").await
        }
    };
    let state = retry_staged_startup(&ctx, None, None, pending, load)
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(!ctx.is_shutting_down());
    assert!(ctx.owner_store().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn an_unchanged_head_preserves_fencing_by_the_durable_local_promise() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, head, _uploader) = staged_context(dir.path(), false).await;
    let pending = wait_for_archive(&ctx, head).await;
    ctx.replica
        .as_ref()
        .unwrap()
        .fence_epoch(ctx.env.log_device().unwrap(), Epoch(2))
        .await
        .unwrap();
    let load = || load_head(ctx.env.primary_store(), "p0");
    let result = retry_staged_startup(&ctx, None, None, pending, load).await;
    let Err(err) = result else {
        panic!("expected startup to remain fenced")
    };
    assert!(matches!(
        err.downcast_ref::<ReplError>(),
        Some(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
    assert!(ctx.owner_store().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn first_staged_store_error_defers_startup_with_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, (head, token), _uploader) = staged_context(dir.path(), false).await;
    let owner = PartitionOwner::new(
        ctx.node_id.clone(),
        head,
        token,
        Arc::clone(ctx.replica.as_ref().unwrap()),
    )
    .unwrap();
    let owner = attach_bootstrap(&ctx, owner).await.unwrap();
    let err = ReplError::Store(StoreError::Unavailable("post-receipt head read".into()));
    let activation = activation_after_error(&ctx, None, &owner, err)
        .await
        .unwrap();
    let Startup::WaitForArchive(pending) =
        finish_activation(&ctx, Box::new(owner), None, activation)
            .await
            .unwrap()
    else {
        panic!("expected deferred startup");
    };
    assert!(!ctx.is_ready());
    assert!(ctx.owner_store().await.is_none());
    let started = tokio::time::Instant::now();
    let load = || async {
        assert!(started.elapsed() >= HEAD_RETRY_DELAY);
        Err(CoordError::Codec("stop after the first reload".into()))
    };
    assert!(
        retry_staged_startup(&ctx, None, None, pending, load)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn shared_cutover_store_error_retries_startup_with_the_bootstrap_worker() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, (head, token), spawn_uploader) = staged_context(dir.path(), true).await;
    let boot = ctx.env.local_node_epoch(&ctx.node_id).unwrap().get();
    LivenessRenewer::new(&ctx.node_id, &ctx.zone, &ctx.advertise_addr, boot)
        .unwrap()
        .renew(ctx.env.as_ref())
        .await
        .unwrap();
    let replica = ctx.replica.as_ref().unwrap();
    let queue = ctx
        .bootstrap_archive
        .as_ref()
        .unwrap()
        .queue(&head)
        .unwrap();
    let mut publisher = PartitionOwner::new(ctx.node_id.clone(), head, token, Arc::clone(replica))
        .unwrap()
        .with_staged_archive(queue)
        .await
        .unwrap();
    let uploader = spawn_uploader(&ctx);
    let barrier = publisher
        .recover_and_activate(ctx.env.as_ref())
        .await
        .unwrap();
    let staged = publisher.head();
    assert_eq!(staged.a5_archive_mode(), A5ArchiveMode::Staged);

    // Inject the store error at the startup boundary after staged publication.
    let owner = PartitionOwner::new(
        ctx.node_id.clone(),
        staged.clone(),
        publisher.head_token().clone(),
        Arc::clone(replica),
    )
    .unwrap();
    let owner = attach_bootstrap(&ctx, owner).await.unwrap();
    let error = ReplError::Store(StoreError::Unavailable("cutover head read".into()));
    let activation = activation_after_error(&ctx, None, &owner, error)
        .await
        .unwrap();
    let Startup::WaitForArchive(pending) =
        finish_activation(&ctx, Box::new(owner), None, activation)
            .await
            .unwrap()
    else {
        panic!("expected startup to defer the cutover");
    };
    assert!(!ctx.is_ready());
    assert!(ctx.owner_store().await.is_none());

    let load = || load_head(ctx.env.primary_store(), "p0");
    let state = retry_staged_startup(&ctx, None, None, pending, load)
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    let installed = ctx.owner_store().await.unwrap();
    let installed = installed.lock().await;
    assert_eq!(
        installed.owner().head().a5_archive_mode(),
        A5ArchiveMode::Shared
    );
    assert_eq!(installed.owner().head().owner_node_epoch, boot);
    assert_eq!(installed.owner().commit_index(), barrier);
    drop(installed);
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn ambiguous_staged_cas_reloads_and_rehydrates_the_committed_head() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, head, uploader) = staged_context(dir.path(), false).await;
    let mut pending = wait_for_archive(&ctx, head.clone()).await;
    tokio::time::resume();
    let uploader = uploader(&ctx);

    // Model a committed CAS whose result never reached the retained owner.
    let replica = Arc::clone(ctx.replica.as_ref().unwrap());
    let publisher = PartitionOwner::new(ctx.node_id.clone(), head.0, head.1, replica).unwrap();
    let mut publisher = attach_bootstrap(&ctx, publisher).await.unwrap();
    assert_eq!(
        publisher
            .recover_and_activate(ctx.env.as_ref())
            .await
            .unwrap(),
        LogPosition(1)
    );
    pending.retry = staged_retry(
        CoordError::AmbiguousWrite("lost CAS response".into()).into(),
        &publisher,
    )
    .unwrap();

    let load = || load_head(ctx.env.primary_store(), "p0");
    let state = retry_staged_startup(&ctx, None, None, pending, load)
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    let installed = ctx.owner_store().await.unwrap();
    let installed = installed.lock().await;
    assert_eq!(installed.owner().head_token(), publisher.head_token());
    assert_eq!(installed.owner().commit_index(), LogPosition(1));
    drop(installed);
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
}
