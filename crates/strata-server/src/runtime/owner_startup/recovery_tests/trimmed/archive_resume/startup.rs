use super::proof_contention::timeout_staged_attachment;
use super::*;
use crate::archive_runtime::{ProofCancelled, ProofUnavailable};
use crate::runtime::owner_startup::install::prepare_and_install_store;

#[tokio::test]
async fn preparation_timeout_reloads_before_the_replica_lock_is_released() {
    let Recovered {
        _dir: dir,
        mut ctx,
        store,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let ConfiguredLogDevice::Shared(log) = ctx.env.log_device().unwrap() else {
        panic!("expected shared journal");
    };
    let replica = Arc::clone(store.owner().local_replica());
    let epoch = store.owner().head().epoch;
    with_pending_replica_append(log, &replica, epoch, async {
        tokio::time::pause();
        let mut install = Box::pin(prepare_and_install_store(&ctx, store, None));
        assert!(futures::poll!(&mut install).is_pending());
        tokio::time::advance(Duration::from_secs(3)).await;
        let std::task::Poll::Ready(Err((error, owner))) = futures::poll!(&mut install) else {
            panic!("preparation timeout did not return while the replica lock was held");
        };
        assert!(error.is::<ProofUnavailable>());
        assert!(matches!(
            installation_after_error(&ctx, error, owner).unwrap(),
            Startup::WaitForArchive(_)
        ));
        assert!(ctx.store.try_read().unwrap().is_none());
        assert!(ctx.archive_source.try_read().unwrap().is_none());
        tokio::time::resume();
    })
    .await;
}

#[tokio::test]
async fn unavailable_activation_head_read_after_proof_timeout_reloads_again() {
    use std::fs;
    use std::os::unix::net::UnixListener;

    let Recovered {
        _dir: dir,
        mut ctx,
        store,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let pending = timeout_staged_attachment(&ctx, store).await;
    let head_file = use_filesystem_head(&mut ctx, dir.path()).await;
    let saved_head = head_file.with_extension("saved");
    let mut reloads = 0;
    let state = retry_staged_startup(&ctx, None, None, pending, || {
        reloads += 1;
        let reload = reloads;
        let (ctx, head_file, saved_head) = (&ctx, &head_file, &saved_head);
        async move {
            if reload == 2 {
                fs::rename(saved_head, head_file).unwrap();
            }
            let loaded = load_head(ctx.env.primary_store(), PARTITION).await?;
            if reload == 1 {
                // The outer reload succeeded. Only the inner activation read sees
                // the unreadable path, with its original token restored on retry.
                fs::rename(head_file, saved_head).unwrap();
                UnixListener::bind(head_file).unwrap();
            } else {
                let owner = PartitionOwner::new(
                    ctx.node_id.clone(),
                    loaded.0,
                    loaded.1,
                    Arc::clone(ctx.replica.as_ref().unwrap()),
                )
                .unwrap();
                claim_successor(ctx, &owner).await;
                return load_head(ctx.env.primary_store(), PARTITION).await;
            }
            Ok(loaded)
        }
    })
    .await
    .unwrap();
    assert_eq!(reloads, 2);
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
}

#[cfg(target_os = "linux")]
#[test]
fn shutdown_during_final_head_read_releases_the_runtime() {
    use std::sync::mpsc;

    use rustix::fs::{CWD, Mode, OFlags, mkfifoat, open};

    let deadline = Duration::from_secs(10);
    let (reading, entered) = mpsc::channel();
    let (finished, stopped) = mpsc::channel();
    let runner = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let dir = runtime.block_on(async {
            let Recovered {
                _dir: dir,
                mut ctx,
                store,
                cut,
                ..
            } = recovered().await;
            enable_staged(&mut ctx, dir.path());
            let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
                .await
                .unwrap();
            let head_file = use_filesystem_head(&mut ctx, dir.path()).await;
            std::fs::remove_file(&head_file).unwrap();
            mkfifoat(CWD, &head_file, Mode::RUSR | Mode::WUSR).unwrap();
            ctx.archive_durability
                .record_degraded_commit(cut.position, tokio::time::Instant::now());
            let cancel = async {
                let writer = tokio::time::timeout(deadline, async {
                    let writer = loop {
                        match open(&head_file, OFlags::WRONLY | OFlags::NONBLOCK, Mode::empty()) {
                            Ok(writer) => break writer,
                            Err(rustix::io::Errno::NXIO) => tokio::task::yield_now().await,
                            Err(err) => panic!("open head FIFO: {err}"),
                        }
                    };
                    // Wait until the worker consumes the first byte. It still
                    // needs the rest of the framed header while the FIFO is open.
                    assert_eq!(rustix::io::write(&writer, b"S").unwrap(), 1);
                    while rustix::io::ioctl_fionread(&writer).unwrap() != 0 {
                        tokio::task::yield_now().await;
                    }
                    writer
                })
                .await
                .unwrap();
                reading.send(writer).unwrap();
                ctx.trigger_shutdown();
            };
            let ((), result) = tokio::join!(biased; cancel, archive.attach(&ctx, &store));
            let Err(error) = result else {
                panic!("attachment published coverage with a stalled head read");
            };
            assert!(error.is::<ProofCancelled>());
            assert!(!ctx.archive_durability.accepts_degraded_writes());
            dir
        });
        drop(runtime);
        finished.send(()).ok();
        drop(dir);
    });
    let writer = entered.recv_timeout(deadline).unwrap();
    let result = stopped.recv_timeout(deadline);
    drop(writer);
    runner.join().unwrap();
    result.expect("runtime shut down while the head was still stalled");
}

async fn use_filesystem_head(ctx: &mut ServerContext, dir: &Path) -> std::path::PathBuf {
    use strata_substrate::{ObjectStore, PutMode};

    let root = dir.join("startup-store");
    let store = strata_host::FilesystemObjectStore::open(&root).unwrap();
    let primary = ctx.env.primary_store();
    let head = strata_node::coord::head_path(PARTITION).unwrap();
    let obj = primary.get(&head, None).await.unwrap();
    store.put(&head, obj.bytes, PutMode::Create).await.unwrap();
    let Some(ConfiguredLogDevice::Shared(log)) = ctx.env.log_device() else {
        panic!("expected shared journal");
    };
    let mut env = ServerEnv::new(
        ConfiguredObjectStore::Filesystem(store),
        Some(ConfiguredLogDevice::Shared(log.clone())),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    );
    env.set_local_identity(
        ctx.node_id.clone(),
        ctx.env.local_node_epoch(&ctx.node_id).unwrap(),
    );
    ctx.env = Arc::new(env);
    root.join("objects").join(format!("{head}@obj"))
}

#[tokio::test]
async fn fenced_activation_after_proof_timeout_reloads_without_a_bootstrap_archive() {
    let Recovered {
        _dir: dir,
        mut ctx,
        store,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    assert!(ctx.bootstrap_archive.is_none());
    let old_owner = reconstruct_owner(&ctx, store.owner());
    let pending = timeout_staged_attachment(&ctx, store).await;
    let mut first = true;
    let load = || {
        let supersede = std::mem::take(&mut first);
        let ctx = &ctx;
        let old_owner = &old_owner;
        async move {
            let loaded = load_head(ctx.env.primary_store(), PARTITION).await?;
            if supersede {
                assert_eq!(&loaded.0, old_owner.head());
                claim_successor(ctx, old_owner).await;
            }
            Ok(loaded)
        }
    };
    let state = retry_staged_startup(&ctx, None, None, pending, load)
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(!ctx.is_shutting_down());
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
}

#[tokio::test]
async fn a_successor_head_during_proof_resync_prevents_staged_publication() {
    let Recovered {
        _dir: dir,
        mut ctx,
        mut store,
        cut,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
        .await
        .unwrap();
    let old_owner = reconstruct_owner(&ctx, store.owner());
    store
        .verify_recovered_authority(ctx.env.as_ref())
        .await
        .unwrap();
    ctx.archive_durability
        .record_degraded_commit(cut.position, tokio::time::Instant::now());
    let log = ctx.env.log_device().unwrap();
    interrupt_after_recovery(log, &store).await;
    let attach = archive.attach(&ctx, &store);
    tokio::pin!(attach);
    assert!(futures::poll!(&mut attach).is_pending());
    claim_successor(&ctx, &old_owner).await;

    let Err(error) = attach.await else {
        panic!("attachment published archive coverage for a superseded head");
    };
    let old_epoch = old_owner.head().epoch;
    assert_eq!(
        log.load_meta().await.unwrap().unwrap().promised_epoch,
        old_epoch
    );
    assert!(matches!(
        error.downcast_ref::<ReplError>(),
        Some(ReplError::Fenced { promised_epoch }) if *promised_epoch == Epoch(old_epoch.0 + 1)
    ));
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    let attempted = (old_owner.head().clone(), old_owner.head_token().clone());
    let Startup::WaitForArchive(pending) =
        installation_after_error(&ctx, with_install_fence(error, || attempted), None).unwrap()
    else {
        panic!("expected a fenced installation to reload the head");
    };
    let state = retry_staged_startup(&ctx, None, None, pending, || {
        load_head(ctx.env.primary_store(), PARTITION)
    })
    .await
    .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
}

#[tokio::test]
async fn shutdown_during_staged_proof_resync_cancels_startup() {
    let Recovered {
        _dir: dir,
        mut ctx,
        store,
        cut,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
        .await
        .unwrap();
    ctx.archive_durability
        .record_degraded_commit(cut.position, tokio::time::Instant::now());
    interrupt_after_recovery(ctx.env.log_device().unwrap(), &store).await;
    let attach = archive.attach(&ctx, &store);
    tokio::pin!(attach);
    assert!(futures::poll!(&mut attach).is_pending());
    ctx.trigger_shutdown();

    let Err(error) = attach.await else {
        panic!("attachment published archive coverage after shutdown");
    };
    assert!(error.is::<ProofCancelled>());
    assert!(matches!(
        installation_after_error(&ctx, error, None).unwrap(),
        Startup::Cancelled
    ));
    assert!(!ctx.archive_durability.accepts_degraded_writes());
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
}

fn reconstruct_owner(ctx: &ServerContext, owner: &PartitionOwner) -> PartitionOwner {
    PartitionOwner::new(
        ctx.node_id.clone(),
        owner.head().clone(),
        owner.head_token().clone(),
        Arc::clone(owner.local_replica()),
    )
    .unwrap()
}
