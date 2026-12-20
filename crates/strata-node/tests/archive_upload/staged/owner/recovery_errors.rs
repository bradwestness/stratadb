use strata_node::coord::CoordError;

use super::*;

fn fail_next_read(env: &TestEnv, suffix: &str) {
    *env.store.unavailable_read.lock().unwrap() =
        Some(ObjectPath::parse(format!("partitions/{PARTITION}/{suffix}")).unwrap());
}

fn assert_transient(result: &Result<LogPosition, ReplError>) {
    assert!(
        matches!(result, Err(ReplError::Store(StoreError::Unavailable(_)))),
        "{result:?}"
    );
}

#[tokio::test]
async fn staged_restart_retries_transient_reads_before_successor_cas() {
    let (mut env, mut events) = full_env(Behavior::Normal);
    Arc::get_mut(&mut env).unwrap().boot = NonZeroU64::new(config(1).node_epoch - 1);
    let mut prior = initial_owner(&env).await;
    assert_eq!(
        prior.recover_and_activate(&*env).await.unwrap(),
        LogPosition(1)
    );
    Arc::get_mut(&mut env).unwrap().boot = NonZeroU64::new(config(1).node_epoch);
    let restarting = open_owner(&env, prior.head().clone(), prior.head_token().clone()).await;
    let (mut restarting, worker) = with_uploader(&env, restarting).await;

    for path in ["head", "fences"] {
        fail_next_read(&env, path);
        assert_transient(&bounded(restarting.recover_and_activate(&*env)).await);
        let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
        assert_eq!(&head, prior.head());
        assert_eq!(&token, prior.head_token());
        assert!(!restarting.is_ready());
    }

    let legacy =
        degraded_segment_path(PARTITION, Epoch(1), LogPosition(1), LogPosition(1)).unwrap();
    fail_next_read(&env, "degraded");
    assert_transient(&bounded(restarting.recover_and_activate(&*env)).await);
    let (pending, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(pending.epoch, Epoch(2));
    assert!(!pending.activated);
    assert!(!restarting.is_ready());

    *env.store.unavailable_read.lock().unwrap() = Some(legacy);
    assert_transient(&bounded(restarting.recover_and_activate(&*env)).await);
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (pending, token)
    );
    assert!(!restarting.is_ready());
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 0);

    let activation = start_activation(&env, restarting);
    land_slot(&env, &mut events, 1).await;
    let (restarted, result) = bounded(activation).await.unwrap();
    assert_eq!(result.unwrap(), LogPosition(2));
    assert_eq!(restarted.head().epoch, Epoch(2));
    assert_eq!(watermark(restarted.head()), Some(LogPosition(2)));
    assert!(restarted.is_ready());
    drop(restarted);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_rehydration_retries_fence_reads_after_ambiguous_activation_cas() {
    let (env, mut events) = full_env(Behavior::Normal);
    let (owner, worker) = with_uploader(&env, initial_owner(&env).await).await;
    *env.store.metadata_put_fault.lock().unwrap() = Some(MetadataPutFault::HeadIndeterminate);
    let activation = start_activation(&env, owner);
    land_slot(&env, &mut events, 1).await;
    let (mut owner, result) = bounded(activation).await.unwrap();
    assert!(matches!(
        result,
        Err(ReplError::Coord(CoordError::AmbiguousWrite(_)))
    ));
    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    assert!(head.activated);
    assert!(!owner.is_ready());

    fail_next_read(&env, "fences");
    assert_transient(&bounded(owner.recover_and_activate(&*env)).await);
    assert_eq!(owner.head_token(), &token);
    assert!(!owner.is_ready());

    assert_eq!(
        bounded(owner.recover_and_activate(&*env)).await.unwrap(),
        LogPosition(1)
    );
    assert_eq!(owner.head_token(), &token);
    assert!(owner.is_ready());
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_activation_retries_legacy_create_and_readback_outages() {
    for fault in [
        MetadataPutFault::LegacyUnavailable,
        MetadataPutFault::LegacyIndeterminateBeforeCreate,
        MetadataPutFault::LegacyIndeterminateAfterCreate,
    ] {
        let (env, mut events) = full_env(Behavior::Normal);
        let (owner, worker) = with_uploader(&env, initial_owner(&env).await).await;
        *env.store.metadata_put_fault.lock().unwrap() = Some(fault);
        let activation = start_activation(&env, owner);
        land_slot(&env, &mut events, 1).await;
        let (mut owner, result) = bounded(activation).await.unwrap();
        if fault == MetadataPutFault::LegacyIndeterminateBeforeCreate {
            assert!(
                matches!(result, Err(ReplError::Store(StoreError::Indeterminate(_)))),
                "{result:?}"
            );
        } else {
            assert_transient(&result);
        }
        let (pending, _) = load_head(&env.store, PARTITION).await.unwrap();
        assert!(!pending.activated);
        let legacy_path =
            degraded_segment_path(PARTITION, Epoch(1), LogPosition(1), LogPosition(1)).unwrap();
        let landed_token = env
            .store
            .head(&legacy_path)
            .await
            .ok()
            .map(|meta| meta.token);
        assert_eq!(
            landed_token.is_some(),
            fault == MetadataPutFault::LegacyIndeterminateAfterCreate
        );

        if landed_token.is_some() {
            *env.store.unavailable_read.lock().unwrap() = Some(legacy_path.clone());
            assert_transient(&bounded(owner.recover_and_activate(&*env)).await);
        }
        assert_eq!(
            bounded(owner.recover_and_activate(&*env)).await.unwrap(),
            LogPosition(1)
        );
        assert_eq!(watermark(owner.head()), Some(LogPosition(1)));
        let legacy = env.store.head(&legacy_path).await.unwrap();
        if let Some(token) = landed_token {
            assert_eq!(legacy.token, token);
        }
        assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
        drop(owner);
        bounded(worker).await.unwrap();
    }
}
