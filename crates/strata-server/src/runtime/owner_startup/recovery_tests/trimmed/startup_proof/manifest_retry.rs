use strata_node::repl::{AppendRequest, AppendResponse};
use strata_node::sst::{
    SstStoreError,
    manifest::{CurrentManifest, ManifestError},
};
use strata_substrate::{Clock, ObjectPath};

use crate::runtime::{ReclaimedStartupTarget, retry_reclaimed_proof};

use super::*;

#[tokio::test]
async fn reclaimed_startup_retries_busy_checkpoint_readback() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    let checkpoint = scope.manifest_path(NonZeroU64::MIN).unwrap();
    let env = env.busy_readback(checkpoint);
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let mut prepare = std::pin::pin!(ReclaimedJournalStartup::prepare(&env, &replica));
    wait_for_readback_capture(&mut prepare, env.primary_store()).await;
    assert_eq!(replica.commit_index().await, LogPosition(0));
    env.clock.advance(Duration::from_millis(50));
    assert!(prepare.await.unwrap().is_some());
}

#[tokio::test]
async fn reclaimed_owner_startup_retries_busy_manifest_and_head_readbacks() {
    for busy_current in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (env, replica, proof) = prepared_startup(dir.path()).await;
        let scope =
            ManifestScope::new(NonZeroU64::new(proof.head().generation).unwrap(), PARTITION)
                .unwrap();
        let path = if busy_current {
            scope.current_path().unwrap()
        } else {
            scope.manifest_path(NonZeroU64::MIN).unwrap()
        };
        let env = env.busy_readback(head_path(PARTITION).unwrap());
        let head = env.shared_primary_store();
        let env = env.busy_readback(path);
        let cut = proof.replay_anchor().base.point;
        let mut install = std::pin::pin!(proof.install_for_owner(&env, &replica));
        wait_for_readback_capture(&mut install, env.primary_store()).await;
        assert_eq!(replica.commit_index().await, LogPosition(0));
        env.clock.advance(Duration::from_millis(50));
        wait_for_readback_capture(&mut install, &head).await;
        assert_eq!(replica.commit_index().await, LogPosition(0));
        env.clock.advance(Duration::from_millis(50));
        install.await.unwrap();
        assert!(replica.commit_index().await > cut.position);
    }
}

#[tokio::test]
async fn reclaimed_owner_startup_preserves_head_recheck_permission_denial() {
    let dir = tempfile::tempdir().unwrap();
    let (env, replica, proof) = prepared_startup(dir.path()).await;
    let scope =
        ManifestScope::new(NonZeroU64::new(proof.head().generation).unwrap(), PARTITION).unwrap();
    let path = head_path(PARTITION).unwrap();
    let reason = "permission denied";
    let env = env.fail_readback(
        path.clone(),
        StoreError::Unreadable {
            path: path.clone(),
            reason: reason.into(),
        },
    );
    let env = env.always_busy_readback(scope.current_path().unwrap());
    let mut install = std::pin::pin!(proof.install_for_owner(&env, &replica));
    wait_for_readback_capture(&mut install, env.primary_store()).await;
    env.clock.advance(Duration::from_millis(50));

    let result = tokio::select! {
        biased;
        result = &mut install => result,
        () = std::future::ready(()) => panic!("startup waited after a head permission denial"),
    };
    assert!(matches!(
        result,
        Err(DocError::Repl(ReplError::Coord(CoordError::Store(
            StoreError::Unreadable { path: denied, reason: cause }
        )))) if denied == path && cause == reason
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_owner_startup_preserves_manifest_permission_denials() {
    for deny_current in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (env, replica, proof) = prepared_startup(dir.path()).await;
        let scope =
            ManifestScope::new(NonZeroU64::new(proof.head().generation).unwrap(), PARTITION)
                .unwrap();
        let path = if deny_current {
            scope.current_path().unwrap()
        } else {
            scope.manifest_path(NonZeroU64::MIN).unwrap()
        };
        let reason = "permission denied";
        let env = env.fail_readback(
            path.clone(),
            StoreError::Unreadable {
                path: path.clone(),
                reason: reason.into(),
            },
        );
        let start = env.clock.now();
        let result = tokio::select! {
            biased;
            result = proof.install_for_owner(&env, &replica) => result,
            () = env.store.captured.notified() => panic!("startup waited after a permission denial"),
        };

        assert!(matches!(
            result,
            Err(DocError::BaseStore(SstStoreError::Metadata(ManifestError::Store(
                StoreError::Unreadable { path: denied, reason: cause }
            )))) if denied == path && cause == reason
        ));
        assert_eq!(env.clock.now(), start);
        assert_eq!(replica.commit_index().await, LogPosition(0));
    }
}

#[tokio::test]
async fn reclaimed_owner_startup_uses_one_deadline_for_manifest_retries() {
    for blocked_head in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (env, replica, proof) = prepared_startup(dir.path()).await;
        let scope =
            ManifestScope::new(NonZeroU64::new(proof.head().generation).unwrap(), PARTITION)
                .unwrap();
        let path = if blocked_head {
            head_path(PARTITION).unwrap()
        } else {
            scope.manifest_path(NonZeroU64::MIN).unwrap()
        };
        let env = env.pause_readback(path, 1);
        let delayed = env.shared_primary_store();
        let env = env.busy_readback(scope.current_path().unwrap());
        let mut install = std::pin::pin!(proof.install_for_owner(&env, &replica));
        wait_for_readback_capture(&mut install, env.primary_store()).await;
        env.clock.advance(Duration::from_secs(9));
        wait_for_readback_capture(&mut install, &delayed).await;
        env.clock.advance(Duration::from_secs(1));

        let result = tokio::select! {
            biased;
            result = &mut install => result,
            () = std::future::ready(()) => panic!("retry extended the metadata deadline"),
        };
        assert!(matches!(
            result,
            Err(DocError::Repl(ReplError::Store(StoreError::Unavailable(message))))
                if message == "reclaimed startup metadata operation timed out"
        ));
        assert_eq!(replica.commit_index().await, LogPosition(0));
    }
}

#[tokio::test]
async fn reclaimed_owner_recovers_as_passive_when_head_changes_during_manifest_backoff() {
    for busy_current in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let fixture = Fixture::new(Duration::from_secs(301), true).await;
        let env = fixture
            .reopen_without_activation(dir.path(), &fixture.context.encode())
            .await;
        let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
        let (head, _) = load_head(env.primary_store(), PARTITION).await.unwrap();
        let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
        let scope =
            ManifestScope::new(NonZeroU64::new(head.generation).unwrap(), PARTITION).unwrap();
        let (current_path, manifest_path) = manifest_paths(env.primary_store(), &scope).await;
        let current = env.primary_store().get(&current_path, None).await.unwrap();
        let busy_path = if busy_current {
            current_path.clone()
        } else {
            // The serving fold is newer than the separate exact-cut checkpoint.
            assert_ne!(manifest_path, scope.manifest_path(NonZeroU64::MIN).unwrap());
            manifest_path
        };
        let env = env.always_busy_readback(busy_path);
        let mut startup = std::pin::pin!(retry_reclaimed_proof(&env, &replica, |_| Ok(Some(
            ReclaimedStartupTarget::LocalNode(OWNER)
        ))));
        tokio::select! {
            biased;
            _ = &mut startup => panic!("startup finished before the serving manifest was busy"),
            () = env.store.captured.notified() => {}
        }
        assert_eq!(replica.commit_index().await, LogPosition(0));
        let successor = publish_pending_successor(env.primary_store()).await;
        env.clock.advance(Duration::from_millis(50));

        let (installed, _) = tokio::select! {
            biased;
            result = &mut startup => result.unwrap().unwrap(),
            () = env.store.captured.notified() => panic!("startup retried the serving manifest after losing ownership"),
        };
        assert_eq!(installed.0, successor);
        assert_eq!(replica.commit_index().await, barrier);
        assert_eq!(
            env.primary_store()
                .get(&current_path, None)
                .await
                .unwrap()
                .token,
            current.token
        );
    }
}

#[tokio::test]
async fn reclaimed_owner_recovers_as_passive_when_busy_current_reveals_a_successor() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let (head, _) = load_head(env.primary_store(), PARTITION).await.unwrap();
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    let scope = ManifestScope::new(NonZeroU64::new(head.generation).unwrap(), PARTITION).unwrap();
    let (current_path, manifest_path) = manifest_paths(env.primary_store(), &scope).await;
    let env = env.pause_readback(manifest_path, 1);
    let checkpoint = env.shared_primary_store();
    let env = env.busy_readback(current_path.clone());
    let mut startup = std::pin::pin!(retry_reclaimed_proof(&env, &replica, |_| Ok(Some(
        ReclaimedStartupTarget::LocalNode(OWNER)
    ))));
    tokio::select! {
        biased;
        _ = &mut startup => panic!("startup finished before CURRENT was busy"),
        () = env.store.captured.notified() => {}
    }
    let successor = publish_successor_current(env.primary_store(), &current_path, barrier).await;
    env.clock.advance(Duration::from_millis(50));

    let (installed, _) = tokio::select! {
        biased;
        result = &mut startup => result.unwrap().unwrap(),
        () = checkpoint.captured.notified() => panic!("fenced startup opened the successor checkpoint"),
    };
    assert_eq!(installed, successor);
    assert_eq!(replica.commit_index().await, barrier);
}

#[tokio::test]
async fn reclaimed_fold_witness_fences_before_opening_a_busy_successor_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), true, false).await;
    let env = fixture
        .reopen_without_activation(dir.path(), &fixture.context.encode())
        .await;
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    let (current_path, manifest_path) = manifest_paths(env.primary_store(), &scope).await;
    let env = env.pause_readback(manifest_path, 1);
    let checkpoint = env.shared_primary_store();
    let env = env.busy_readback(current_path.clone());
    let mut startup = std::pin::pin!(ReclaimedJournalStartup::prepare(&env, &replica));
    wait_for_readback_capture(&mut startup, env.primary_store()).await;
    let successor = publish_successor_current(
        env.primary_store(),
        &current_path,
        fixture.expiration.position,
    )
    .await;
    env.clock.advance(Duration::from_millis(50));

    let result = tokio::select! {
        biased;
        result = &mut startup => result,
        () = checkpoint.captured.notified() => panic!("fenced fold witness opened the successor checkpoint"),
    };
    assert!(matches!(
        result,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor.0.epoch
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
}

#[tokio::test]
async fn reclaimed_fold_witness_reloads_activation_published_during_manifest_backoff() {
    for publish_barrier in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), false, false).await;
        let env = fixture
            .reopen_without_activation(dir.path(), &fixture.context.encode())
            .await;
        let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
        let successor = publish_pending_successor(env.primary_store()).await;
        let barrier = receive_pending_barrier(&env.log, &replica, &successor).await;
        let scope =
            ManifestScope::new(NonZeroU64::new(successor.generation).unwrap(), PARTITION).unwrap();
        let current_path = scope.current_path().unwrap();
        let current = env.primary_store().get(&current_path, None).await.unwrap();
        let env = env.busy_readback(current_path.clone());
        let mut startup = std::pin::pin!(retry_reclaimed_proof(&env, &replica, |_| Ok(Some(
            ReclaimedStartupTarget::LocalNode(OWNER)
        ))));
        tokio::select! {
            biased;
            _ = &mut startup => panic!("startup finished before the fold witness CURRENT was busy"),
            () = env.store.captured.notified() => {}
        }
        assert_eq!(replica.commit_index().await, LogPosition(0));
        let activated = if publish_barrier {
            Some(publish_activation(env.primary_store(), &successor, barrier).await)
        } else {
            None
        };
        env.clock.advance(Duration::from_millis(50));

        let result = startup.await;
        if let Some(activated) = activated {
            assert_eq!(result.unwrap().unwrap().0, activated);
            assert_eq!(replica.commit_index().await, barrier);
        } else {
            assert!(matches!(
                result.unwrap_err().downcast_ref::<DocError>(),
                Some(DocError::ReclaimedReplay(ReclaimedReplayError::StartupCommitProof(point)))
                    if *point == fixture.expiration
            ));
            assert_eq!(replica.commit_index().await, LogPosition(0));
        }
        assert_eq!(
            env.primary_store()
                .get(&current_path, None)
                .await
                .unwrap()
                .token,
            current.token
        );
    }
}

async fn receive_pending_barrier(
    log: &PartitionJournal,
    replica: &ReplicaState,
    successor: &PartitionHead,
) -> LogPosition {
    let prev = replica.last_point().await;
    let epoch = successor.epoch;
    let position = LogPosition(prev.position.0 + 1);
    let request = AppendRequest {
        partition_id: PARTITION.to_owned(),
        epoch,
        prev,
        entries: vec![LogEntry {
            position,
            epoch,
            payload: LogRecord::Barrier { epoch }.encode().unwrap(),
        }],
        leader_commit: LogPosition(0),
        catchup_target: None,
    };
    assert_eq!(
        replica.handle_append(log, &request).await.unwrap(),
        AppendResponse::Accepted {
            promised_epoch: epoch,
            durable_position: position,
        }
    );
    position
}

async fn manifest_paths(
    store: &impl ObjectStore,
    scope: &ManifestScope,
) -> (ObjectPath, ObjectPath) {
    let path = scope.current_path().unwrap();
    let object = store.get(&path, None).await.unwrap();
    let current: CurrentManifest = serde_json::from_slice(&object.bytes).unwrap();
    let manifest = scope
        .manifest_path(NonZeroU64::new(current.manifest_version).unwrap())
        .unwrap();
    (path, manifest)
}

async fn publish_successor_current(
    store: &impl ObjectStore,
    path: &ObjectPath,
    local_tip: LogPosition,
) -> (PartitionHead, VersionToken) {
    let successor = publish_pending_successor(store).await;
    let (head, token) = publish_activation(store, &successor, LogPosition(local_tip.0 + 1)).await;
    // A writer fence advances CURRENT's epoch while retaining the visible manifest.
    let object = store.get(path, None).await.unwrap();
    let mut current: CurrentManifest = serde_json::from_slice(&object.bytes).unwrap();
    current.writer_epoch = head.epoch;
    store
        .put(
            path,
            serde_json::to_vec(&current).unwrap().into(),
            PutMode::Update(object.token),
        )
        .await
        .unwrap();
    (head, token)
}

async fn publish_activation(
    store: &impl ObjectStore,
    successor: &PartitionHead,
    barrier: LogPosition,
) -> (PartitionHead, VersionToken) {
    let (_, token) = load_head(store, PARTITION).await.unwrap();
    let activated = successor
        .next_activate_at(successor.write_nonce.wrapping_add(1), Some(barrier))
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, &token, &activated).await.unwrap()
    else {
        panic!("successor activation did not publish");
    };
    (head, token)
}
