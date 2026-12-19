use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};

use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, PutMode, Redundancy, StoreError, Stored,
};
use tokio::sync::Notify;

use strata_node::doc::ReplicaDocumentView;
use strata_node::sst::{
    SstStoreError,
    manifest::{ManifestError, ManifestScope, ManifestStore},
};

use super::*;

#[tokio::test]
async fn replica_restores_the_fold_and_committed_suffix_after_a_cut() {
    for fold_through_expiration in [false, true] {
        let fixture = Fixture::new(Duration::from_secs(301), fold_through_expiration).await;
        let dir = tempfile::tempdir().unwrap();
        let (env, owner) = fixture.reopen(dir.path()).await;
        let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
        let view = ReplicaDocumentView::new(NonZeroU64::MIN, Arc::clone(&replica)).unwrap();

        assert!(!view.refresh_base(&env.log, &env).await.unwrap());
        assert!(
            view.capture(&env.log, &fixture.expired.key)
                .await
                .unwrap()
                .is_none()
        );

        replica.advance_commit_index(owner.commit_index()).await;
        assert!(view.refresh_base(&env.log, &env).await.unwrap());
        assert!(view.apply_page(&env.log).await.unwrap());
        assert!(!view.apply_page(&env.log).await.unwrap());
        for expected in [&fixture.expired, &fixture.live] {
            let read = view
                .capture(&env.log, &expected.key)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(read.position(), owner.commit_index());
            assert_eq!(read.resolve().await.unwrap().unwrap().json, expected.json);
        }
    }
}

#[tokio::test]
async fn replica_rejects_an_older_cut_with_the_wrong_manifest_checksum() {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let mut context = fixture.context.encode().to_vec();
    // The immutable exact-cut fold's CRC32C follows its manifest version.
    context[72] ^= 1;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen_with_context(dir.path(), &context).await;
    let replica = Arc::clone(owner.local_replica());
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, replica).unwrap();

    assert!(matches!(
        view.refresh_base(&env.log, &env).await,
        Err(DocError::BaseStore(SstStoreError::Metadata(
            ManifestError::Checksum(_)
        )))
    ));
    assert!(
        view.capture(&env.log, &fixture.expired.key)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn replica_installs_the_exact_cut_while_the_newer_manifest_is_missing() {
    for confirm_newer_first in [false, true] {
        recover_from_cut(CurrentBaseFault::MissingManifest, confirm_newer_first).await;
    }
}

#[tokio::test]
async fn replica_installs_the_exact_cut_when_current_is_missing_or_invalid() {
    for fault in [
        CurrentBaseFault::MissingPointer,
        CurrentBaseFault::InvalidPointer,
    ] {
        recover_from_cut(fault, true).await;
    }
}

#[tokio::test]
async fn replica_installs_the_exact_cut_after_the_current_lookup_times_out() {
    for fault in [
        CurrentBaseFault::StalledPointer,
        CurrentBaseFault::StalledManifest,
    ] {
        recover_from_cut(fault, true).await;
    }
}

#[tokio::test]
async fn replica_installs_the_exact_cut_when_the_newer_table_is_missing() {
    recover_from_cut(CurrentBaseFault::MissingTable, true).await;
}

enum CurrentBaseFault {
    MissingPointer,
    InvalidPointer,
    MissingManifest,
    StalledPointer,
    StalledManifest,
    MissingTable,
}

async fn recover_from_cut(fault: CurrentBaseFault, confirm_newer_first: bool) {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen(dir.path()).await;
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, Arc::clone(&replica)).unwrap();
    let initial_commit = if confirm_newer_first {
        fixture.expiration
    } else {
        fixture.cut
    };
    replica
        .handle_heartbeat(&env.log, PARTITION, owner.head().epoch, initial_commit)
        .await
        .unwrap();
    assert_eq!(replica.commit_index().await, initial_commit.position);

    let stalled = fault.inject(&env, fixture.expiration.position).await;
    let wait_for_timeout = stalled.is_some();
    let env = pause_read(env, stalled);
    let refresh = view.refresh_base(&env.log, &env);
    tokio::pin!(refresh);
    if wait_for_timeout {
        wait_for_paused_read(&mut refresh, &env.store).await;
        env.clock.advance(Duration::from_secs(10));
    }

    assert!(refresh.await.unwrap());
    let read = view
        .capture(&env.log, &fixture.expired.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.position(), fixture.cut.position);
    assert_eq!(
        read.resolve().await.unwrap().unwrap().json,
        fixture.expired.json
    );
    let read = view
        .capture(&env.log, &fixture.live.key)
        .await
        .unwrap()
        .unwrap();
    assert!(read.resolve().await.unwrap().is_none());
    if !confirm_newer_first {
        assert!(!view.apply_page(&env.log).await.unwrap());
        replica
            .handle_heartbeat(&env.log, PARTITION, owner.head().epoch, fixture.expiration)
            .await
            .unwrap();
    }
    assert!(view.apply_page(&env.log).await.unwrap());
    let read = view
        .capture(&env.log, &fixture.live.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.position(), fixture.expiration.position);
    assert_eq!(
        read.resolve().await.unwrap().unwrap().json,
        fixture.live.json
    );
}

impl CurrentBaseFault {
    async fn inject(
        self,
        env: &TestEnv<PartitionJournal>,
        newer_position: LogPosition,
    ) -> Option<ObjectPath> {
        let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
        let snapshot = ManifestStore::new(env, scope.clone())
            .unwrap()
            .load()
            .await
            .unwrap()
            .unwrap();
        let manifest = snapshot.manifest.unwrap();
        assert_eq!(manifest.applied_position, newer_position);
        let current = scope.current_path().unwrap();
        let manifest_path = scope.manifest_path(manifest.manifest_version).unwrap();
        match self {
            Self::MissingPointer => env.store.delete(&current).await.unwrap(),
            Self::InvalidPointer => {
                let token = env.store.get(&current, None).await.unwrap().token;
                env.store
                    .put(&current, Bytes::from_static(b"{"), PutMode::Update(token))
                    .await
                    .unwrap();
            }
            Self::MissingManifest => env.store.delete(&manifest_path).await.unwrap(),
            Self::StalledPointer => return Some(current),
            Self::StalledManifest => return Some(manifest_path),
            Self::MissingTable => {
                // The newest level-zero table is the delta from the cut.
                env.store.delete(&manifest.levels[0][0].path).await.unwrap();
            }
        }
        None
    }
}

#[tokio::test]
async fn replica_retries_a_document_page_behind_a_live_cut() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    fixture.write_journal(dir.path()).await;
    let (env, owner) = fixture.open_trimmed(dir.path()).await;
    let replica = Arc::clone(owner.local_replica());
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, Arc::clone(&replica)).unwrap();
    let trimmer = env.log.trimmer();
    let frontier = std::collections::BTreeMap::from([(0, fixture.expiration)]);
    let mut plan = trimmer
        .plan_oldest_trim(frontier.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(0, fixture.cut, &fixture.context.encode())
        .unwrap();
    assert_eq!(
        trimmer.reclaim_oldest(frontier, plan).await.unwrap(),
        Some(NonZeroU64::MIN)
    );

    assert!(matches!(
        view.apply_page(&env.log).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert_eq!(replica.replay_base().await, fixture.cut);
    assert_eq!(replica.commit_index().await, owner.commit_index());
    assert!(view.refresh_base(&env.log, &env).await.unwrap());
    assert!(view.apply_page(&env.log).await.unwrap());
}

#[tokio::test]
async fn replica_rejects_a_fold_from_a_different_epoch_at_the_committed_position() {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen(dir.path()).await;
    let mut entry = env
        .log
        .read(fixture.expiration.position, 1)
        .await
        .unwrap()
        .remove(0);
    env.log.reset(fixture.cut).await.unwrap();
    entry.epoch = owner.head().epoch;
    let committed = LogPoint {
        position: entry.position,
        epoch: entry.epoch,
    };
    assert_ne!(committed.epoch, fixture.expiration.epoch);
    env.log.append(None, &[entry]).await.unwrap();

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    replica
        .handle_heartbeat(&env.log, PARTITION, committed.epoch, committed)
        .await
        .unwrap();
    assert_eq!(replica.commit_index().await, committed.position);
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, replica).unwrap();
    assert!(!view.refresh_base(&env.log, &env).await.unwrap());
    assert!(
        view.capture(&env.log, &fixture.expired.key)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn live_cut_during_manifest_read_requires_the_new_checkpoint() {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let dir = tempfile::tempdir().unwrap();
    fixture.write_journal(dir.path()).await;
    let (env, owner) = fixture.open_trimmed(dir.path()).await;
    let replica = Arc::clone(owner.local_replica());
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, Arc::clone(&replica)).unwrap();
    let trimmer = env.log.trimmer();
    let frontier = std::collections::BTreeMap::from([(0, fixture.expiration)]);
    let mut plan = trimmer
        .plan_oldest_trim(frontier.clone())
        .await
        .unwrap()
        .unwrap();
    let mut context = fixture.context.encode().to_vec();
    context[72] ^= 1;
    plan.set_replay_context(0, fixture.cut, &context).unwrap();

    let env = pause_current(env);
    let refresh = view.refresh_base(&env.log, &env);
    tokio::pin!(refresh);
    wait_for_paused_read(&mut refresh, &env.store).await;
    assert_eq!(
        trimmer.reclaim_oldest(frontier, plan).await.unwrap(),
        Some(NonZeroU64::MIN)
    );
    env.store.resume.notify_one();

    assert!(!refresh.await.unwrap());
    assert_eq!(replica.replay_base().await, fixture.cut);
    assert_eq!(replica.commit_index().await, owner.commit_index());
    assert!(matches!(
        view.refresh_base(&env.log, &env).await,
        Err(DocError::BaseStore(SstStoreError::Metadata(
            ManifestError::Checksum(_)
        )))
    ));
    assert!(
        view.capture(&env.log, &fixture.expired.key)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn reset_during_manifest_read_discards_the_old_commit_and_suffix() {
    for missing_current in [false, true] {
        reset_during_base_read(missing_current).await;
    }
}

async fn reset_during_base_read(missing_current: bool) {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen(dir.path()).await;
    let replica = Arc::clone(owner.local_replica());
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, Arc::clone(&replica)).unwrap();
    if missing_current {
        let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
        env.store
            .delete(&scope.current_path().unwrap())
            .await
            .unwrap();
    }
    let env = pause_current(env);

    let refresh = view.refresh_base(&env.log, &env);
    tokio::pin!(refresh);
    wait_for_paused_read(&mut refresh, &env.store).await;
    env.log.reset(fixture.cut).await.unwrap();
    env.store.resume.notify_one();

    assert!(!refresh.await.unwrap());
    assert_eq!(replica.last_point().await, fixture.cut);
    assert_eq!(replica.commit_index().await, LogPosition(0));
    assert!(
        replica
            .replay_base_with_context()
            .await
            .unwrap()
            .context
            .is_none()
    );
    assert!(
        view.capture(&env.log, &fixture.expired.key)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn same_point_reset_invalidates_a_pinned_view_with_no_context() {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen(dir.path()).await;
    let entries = env.log.read(fixture.expiration.position, 10).await.unwrap();
    env.log.reset(fixture.cut).await.unwrap();
    env.log.append(None, &entries).await.unwrap();

    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let view = ReplicaDocumentView::new(NonZeroU64::MIN, Arc::clone(&replica)).unwrap();
    replica.advance_commit_index(owner.commit_index()).await;
    assert!(view.refresh_base(&env.log, &env).await.unwrap());
    assert!(
        view.capture(&env.log, &fixture.live.key)
            .await
            .unwrap()
            .is_some()
    );

    env.log.reset(fixture.cut).await.unwrap();
    assert!(
        view.capture(&env.log, &fixture.live.key)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!view.has_committed_prefix(&env.log).await.unwrap());
    assert_eq!(replica.last_point().await, fixture.cut);
}

#[derive(Default)]
struct PausedRead {
    inner: Arc<MemoryObjectStore>,
    path: Option<ObjectPath>,
    paused: AtomicBool,
    entered: Notify,
    resume: Notify,
}

fn pause_current(
    env: TestEnv<PartitionJournal>,
) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedRead> {
    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    pause_read(env, Some(scope.current_path().unwrap()))
}

fn pause_read(
    env: TestEnv<PartitionJournal>,
    path: Option<ObjectPath>,
) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedRead> {
    TestEnv {
        store: Arc::new(PausedRead {
            inner: env.store,
            path,
            ..PausedRead::default()
        }),
        clock: env.clock,
        rng: env.rng,
        log: env.log,
        node: env.node,
        boot: env.boot,
        peer: env.peer,
    }
}

async fn wait_for_paused_read(
    refresh: &mut Pin<&mut impl Future<Output = Result<bool, DocError>>>,
    store: &PausedRead,
) {
    tokio::select! {
        biased;
        result = refresh => panic!("refresh finished before pausing on the object read: {result:?}"),
        () = store.entered.notified() => {}
    }
}

impl ObjectStore for PausedRead {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if self.path.as_ref() == Some(path) && !self.paused.swap(true, Ordering::Relaxed) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        self.inner.get(path, range).await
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

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.inner.put(path, body, mode).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
