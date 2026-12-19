use std::cell::Cell;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::coord::{CoordError, load_head_for_readback};
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, Stored};

use crate::ConfiguredObjectStore;
use crate::runtime::owner_startup::activation_after_error;

use super::super::super::fixture::ServerEnvWithStore;
use super::*;

#[tokio::test]
async fn reclaimed_staged_owner_recognizes_the_first_ambiguous_activation_after_a_retry() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let (ctx, mut owner, worker) = start_reclaimed_archive(dir.path()).await;
    let env = ServerEnvWithStore {
        env: Arc::clone(&ctx.env),
        store: Arc::new(ActivationCasFault {
            inner: ctx.env.shared_primary_store(),
            head: head_path(PARTITION).unwrap(),
            delayed_write: Mutex::new(None),
            fail_readback: AtomicBool::new(false),
        }),
    };
    let first_err = owner.recover_and_activate(&env).await.unwrap_err();
    assert!(matches!(
        first_err,
        ReplError::Coord(CoordError::AmbiguousWrite(_))
    ));
    let pending = load_head(&store, PARTITION).await.unwrap();
    assert!(!pending.0.activated);
    assert_eq!(owner.head_token(), &pending.1);

    let err = owner.recover_and_activate(&env).await.unwrap_err();
    assert!(matches!(
        err,
        ReplError::Coord(CoordError::AmbiguousWrite(_))
    ));
    assert!(!owner.head().activated);
    let activated = load_head(&store, PARTITION).await.unwrap();
    assert!(activated.0.activated);
    assert_eq!(activated.0.a5_archive_mode(), A5ArchiveMode::Staged);
    let history = &activated.0.owner_history[&activated.0.epoch.0];
    let barrier = history.first_position.unwrap();
    assert_eq!(history.last_position, Some(barrier));
    let legacy = degraded_segment_path(PARTITION, activated.0.epoch, barrier, barrier).unwrap();
    assert!(store.head(&legacy).await.is_ok());

    let state = activation_after_error(&ctx, None, &owner, err)
        .await
        .unwrap();
    let Startup::WaitForArchive(pending) = finish_activation(&ctx, Box::new(owner), None, state)
        .await
        .unwrap()
    else {
        panic!("ambiguous activation did not defer owner installation");
    };
    let state = retry_staged_startup(&ctx, None, None, pending, || load_head(&store, PARTITION))
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(ctx.owner_store().await.is_some());
    assert!(ctx.archive_source.read().await.is_some());
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), activated);
    ctx.trigger_shutdown();
    worker.await.unwrap().unwrap();
}

#[tokio::test]
async fn reclaimed_staged_startup_retries_an_unavailable_passive_proof_head() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let (ctx, mut owner, worker) = start_reclaimed_archive(dir.path()).await;
    let activation = try_activate(&ctx, &mut owner, None).await.unwrap();
    assert!(matches!(activation, Activation::Complete));
    let (head, token) = load_head(&store, PARTITION).await.unwrap();
    let fence = ArchiveFenceRef {
        survivor_node: OWNER.into(),
        next_seq: startup_archive_next_seq(&store, &head).await,
    };
    let successor = head.next_takeover(PEER, 123, Some(fence)).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &successor).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let Startup::WaitForArchive(pending) =
        finish_activation(&ctx, Box::new(owner), None, activation)
            .await
            .unwrap()
    else {
        panic!("expected fenced installation to defer startup");
    };

    let path = head_path(PARTITION).unwrap();
    let head_file = dir.path().join(format!("store/objects/{path}@obj"));
    let backup = head_file.with_extension("backup");
    let loads = Cell::new(0);
    let result = retry_staged_startup(&ctx, None, None, pending, || async {
        let read = loads.get() + 1;
        loads.set(read);
        if read == 2 {
            assert!(!ctx.is_ready());
            assert!(ctx.owner_store().await.is_none());
            assert!(ctx.archive_source.read().await.is_none());
            assert!(
                ctx.bootstrap_archive
                    .as_ref()
                    .unwrap()
                    .queue(&head)
                    .is_err()
            );
            std::fs::remove_dir(&head_file).unwrap();
            std::fs::rename(&backup, &head_file).unwrap();
        }
        let record = load_head(&store, PARTITION).await?;
        if read == 1 {
            std::fs::rename(&head_file, &backup).unwrap();
            std::fs::create_dir(&head_file).unwrap();
            assert!(matches!(
                load_head_for_readback(&store, PARTITION).await,
                Err(CoordError::Store(StoreError::Unavailable(_)))
            ));
        }
        Ok(record)
    })
    .await
    .unwrap();
    assert!(matches!(result, Some(Startup::Ready)));
    assert_eq!(loads.get(), 2);
    assert!(ctx.owner_store().await.is_none());
    assert!(!ctx.is_shutting_down());
    assert_eq!(load_head(&store, PARTITION).await.unwrap().0, successor);
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

struct ActivationCasFault {
    inner: Arc<ConfiguredObjectStore>,
    head: ObjectPath,
    delayed_write: Mutex<Option<(Bytes, PutMode)>>,
    fail_readback: AtomicBool,
}

impl ObjectStore for ActivationCasFault {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if *path == self.head && self.fail_readback.swap(false, Ordering::Relaxed) {
            return Err(StoreError::Unavailable(
                "activation CAS readback failed".into(),
            ));
        }
        self.inner.get(path, range).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let activation = *path == self.head
            && matches!(mode, PutMode::Update(_))
            && PartitionHead::from_json_bytes(&body).unwrap().activated;
        if !activation {
            return self.inner.put(path, body, mode).await;
        }
        let (first_body, first_mode) = {
            let mut delayed_write = self.delayed_write.lock().unwrap();
            let Some(first) = delayed_write.take() else {
                *delayed_write = Some((body, mode));
                return Err(StoreError::Indeterminate(
                    "activation CAS still in flight".into(),
                ));
            };
            first
        };
        // The retry passed preflight with the original token. Commit the first
        // request before submitting the retry and losing its conflict readback.
        assert_eq!(first_body, body);
        self.inner.put(path, first_body, first_mode).await.unwrap();
        let result = self.inner.put(path, body, mode).await;
        assert!(matches!(result, Err(StoreError::Precondition(_))));
        self.fail_readback.store(true, Ordering::Relaxed);
        result
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
