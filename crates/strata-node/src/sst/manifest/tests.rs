use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::{SeedableRng, rngs::SmallRng};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Clock, Env, Epoch, LogPosition, Object, ObjectMeta, ObjectPath, ObjectStore,
    PutMode, Redundancy, StoreError, Stored,
};
use tokio::sync::Notify;

use crate::coord::{
    A5ArchiveMode, CoordError, HeadCasOutcome, LivenessRenewer, OwnerHistoryEntry, PartitionHead,
    cas_update_head, create_head, load_head,
};

use super::*;
use store::FaultedStore;

const PARTITION: &str = "p0";
const OWNER: &str = "node-a";

type TestManifestStore<'a> = ManifestStore<'a, TestEnv>;

async fn fixture() -> (TestEnv, ManifestScope, PartitionHead) {
    fixture_at_epoch(Epoch(1)).await
}

async fn fixture_at_epoch(epoch: Epoch) -> (TestEnv, ManifestScope, PartitionHead) {
    let env = TestEnv::default();
    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    let head = PartitionHead {
        epoch,
        owner_history: [(epoch.0, OwnerHistoryEntry::new(epoch, OWNER))].into(),
        ..initial_head()
    }
    .next_activate_with_node_epoch(
        2,
        Some(LogPosition(1)),
        Some(NonZeroU64::MIN),
        A5ArchiveMode::Legacy,
    )
    .unwrap();
    create_head(env.primary_store(), &head).await.unwrap();
    (env, scope, head)
}

fn initial_head() -> PartitionHead {
    PartitionHead::initial(PARTITION, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap()
}

async fn successor(env: &TestEnv) -> PartitionHead {
    let (head, token) = load_head(env.primary_store(), PARTITION).await.unwrap();
    let claimed = head.next_shrink_degraded(&head.owner, 3).unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(env.primary_store(), &token, &claimed)
            .await
            .unwrap()
    else {
        panic!("expected the successor claim");
    };
    let activated = head.next_activate_at(4, Some(LogPosition(11))).unwrap();
    assert!(matches!(
        cas_update_head(env.primary_store(), &token, &activated)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    activated
}

fn reference(scope: &ManifestScope, id: u64, key: &'static [u8]) -> SstRef {
    let file_id = format!("{id:026}");
    SstRef {
        path: scope.table_path(scope.partition_id(), &file_id).unwrap(),
        file_id,
        size_bytes: 42,
        content_sha256: None,
        min_key: Bytes::from_static(key),
        max_key: Bytes::from_static(key),
        key_count: NonZeroU64::MIN,
        min_expires_at_us: None,
        source_partition_id: scope.partition_id().into(),
    }
}

#[tokio::test]
async fn unstamped_heads_cannot_grant_publication_authority() {
    let env = TestEnv {
        node_id: "node-b",
        ..TestEnv::default()
    };
    let head = initial_head()
        .next_activate_at(2, Some(LogPosition(1)))
        .unwrap();
    create_head(env.primary_store(), &head).await.unwrap();
    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    assert!(matches!(
        base.fence(&head).await,
        Err(ManifestError::Fenced(Epoch(1)))
    ));
    assert!(base.load().await.unwrap().is_none());
    let local = TestEnv {
        node_id: OWNER,
        ..env
    };
    let base = TestManifestStore::new(&local, scope).unwrap();
    assert!(matches!(
        base.fence(&head).await,
        Err(ManifestError::Fenced(Epoch(1)))
    ));
}

#[tokio::test]
async fn superseded_boot_loses_manifest_authority() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    LivenessRenewer::new(OWNER, "zone-a", "http://127.0.0.1:7400", 2)
        .unwrap()
        .renew(&env)
        .await
        .unwrap();
    assert!(matches!(
        reserved.publish(LogPosition(10), 900, vec![]).await,
        Err(ManifestError::Conflict)
    ));
    assert!(matches!(
        writer.reserve().await,
        Err(ManifestError::Coordination(CoordError::SupersededBoot {
            boot: 1,
            ..
        }))
    ));
    assert!(base.load().await.unwrap().unwrap().manifest.is_none());
}

#[tokio::test]
async fn conditional_retry_recovers_committed_pointer_writes() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope).unwrap();
    // Retrying a committed create returns AlreadyExists.
    env.objects
        .retry_current_write
        .store(true, Ordering::Release);
    let writer = base.fence(&head).await.unwrap();
    // Retrying a committed update returns Precondition.
    env.objects
        .retry_current_write
        .store(true, Ordering::Release);
    let reserved = writer.reserve().await.unwrap();
    env.objects
        .retry_current_write
        .store(true, Ordering::Release);
    let published = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    assert_eq!(published.current.applied_position, LogPosition(10));
    assert_eq!(
        base.load().await.unwrap().unwrap().current,
        published.current
    );
}

#[tokio::test]
async fn reservations_preserve_visibility_and_ambiguous_creation_is_idempotent() {
    let (env, scope, head) = fixture().await;
    env.clock.advance(Duration::from_micros(42_777));
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    assert!(base.load().await.unwrap().is_none());
    let writer = base.fence(&head).await.unwrap();
    env.objects
        .lose_current_reply
        .store(true, Ordering::Release);
    let reserved = writer.reserve().await.unwrap();
    assert_eq!(reserved.version(), NonZeroU64::MIN);
    let empty = base.load().await.unwrap().unwrap();
    assert_eq!(empty.current.manifest_version, 0);
    assert_eq!(empty.current.updated_at_ms, env.clock.wall().0 / 1000 + 1);
    assert!(empty.manifest.is_none());
    let table_store = crate::sst::SstStore::new(&env, scope);
    let entry = table_lifecycle::record(b"a\0", 3, Some(b"42"));
    let tables = vec![vec![
        table_lifecycle::write_table(&table_store, &[entry]).await,
    ]];
    env.objects
        .lose_manifest_reply
        .store(true, Ordering::Release);
    env.objects
        .lose_current_reply
        .store(true, Ordering::Release);
    let published = reserved
        .publish(LogPosition(10), 900, tables.clone())
        .await
        .unwrap();
    assert_eq!(published.manifest.as_ref().unwrap().levels, tables);
    assert_eq!(published.current.manifest_version, 1);
    assert_eq!(
        base.load().await.unwrap().unwrap().manifest,
        published.manifest
    );
    let replay = reserved
        .publish(LogPosition(10), 900, tables)
        .await
        .unwrap();
    assert_eq!(replay.current, published.current);
    assert!(matches!(
        reserved.publish(LogPosition(10), 901, vec![]).await,
        Err(ManifestError::ImmutableConflict(_))
    ));
}

#[tokio::test]
async fn an_unpublished_manifest_cannot_block_a_later_reservation() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let orphaned = writer.reserve().await.unwrap();
    env.objects
        .reject_current_write
        .store(true, Ordering::Release);
    assert!(matches!(
        orphaned.publish(LogPosition(9), 900, vec![]).await,
        Err(ManifestError::Store(StoreError::Unavailable(_)))
    ));
    let path = scope.manifest_path(orphaned.version()).unwrap();
    assert!(env.primary_store().head(&path).await.is_ok());
    let replacement = writer.reserve().await.unwrap();
    assert_eq!(replacement.version().get(), 2);
    let published = replacement
        .publish(LogPosition(10), 901, vec![])
        .await
        .unwrap();
    assert_eq!(published.current.manifest_version, 2);
    assert!(matches!(
        orphaned.publish(LogPosition(9), 900, vec![]).await,
        Err(ManifestError::Conflict)
    ));
}

#[tokio::test]
async fn successor_fence_rejects_a_deposed_writers_in_flight_publication() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let old = base.fence(&head).await.unwrap();
    let first = old.reserve().await.unwrap();
    first.publish(LogPosition(10), 901, vec![]).await.unwrap();
    let pending = old.reserve().await.unwrap();
    env.objects
        .hold_current_write
        .store(true, Ordering::Release);
    let mut publication = Box::pin(pending.publish(LogPosition(11), 902, vec![]));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            biased;
            result = &mut publication => panic!("publication completed before its CAS was paused: {result:?}"),
            () = env.objects.current_paused.notified() => {}
        }
    }).await.unwrap();

    let successor_head = successor(&env).await;
    let writer = base.fence(&successor_head).await.unwrap();
    let fenced = base.load().await.unwrap().unwrap();
    assert_eq!(fenced.current.writer_epoch, Epoch(2));
    assert_eq!(fenced.current.manifest_version, 1);
    assert_eq!(fenced.current.applied_position, LogPosition(10));
    assert_eq!(fenced.manifest.unwrap().writer_epoch, Epoch(1));
    env.objects.continue_current.notify_one();
    assert!(matches!(publication.await, Err(ManifestError::Conflict)));
    assert!(matches!(
        old.reserve().await,
        Err(ManifestError::Fenced(Epoch(1)))
    ));
    let reserved = writer.reserve().await.unwrap();
    assert_eq!(reserved.version().get(), 3);
    assert!(matches!(
        reserved.publish(LogPosition(9), 903, vec![]).await,
        Err(ManifestError::Invalid(
            "manifest publication regresses the applied prefix"
        ))
    ));
    reserved
        .publish(LogPosition(12), 903, vec![])
        .await
        .unwrap();
}

#[tokio::test]
async fn level_order_and_reference_paths_are_validated_before_publication() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    let tables = vec![
        vec![],
        vec![reference(&scope, 1, b"b"), reference(&scope, 2, b"a")],
    ];
    assert!(matches!(
        reserved.publish(LogPosition(10), 900, tables).await,
        Err(ManifestError::Invalid(
            "overlapping or unordered SSTs above level zero"
        ))
    ));
    let child = ManifestScope::new(NonZeroU64::MIN, "child").unwrap();
    let unbound = reference(&child, 1, b"a");
    let wrong_path = SstRef {
        source_partition_id: PARTITION.into(),
        ..unbound.clone()
    };
    assert!(matches!(
        reserved
            .publish(LogPosition(10), 900, vec![vec![wrong_path]])
            .await,
        Err(ManifestError::Invalid(
            "SST reference path does not match its source"
        ))
    ));
    assert!(matches!(
        reserved
            .publish(LogPosition(10), 900, vec![vec![unbound]])
            .await,
        Err(ManifestError::Invalid(
            "SST reference source is outside the manifest partition"
        ))
    ));
    assert!(base.load().await.unwrap().unwrap().manifest.is_none());
}

#[tokio::test]
async fn a_manifest_with_matching_identity_but_changed_bytes_is_rejected() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    let published = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    let path = scope.manifest_path(reserved.version()).unwrap();
    let object = env.primary_store().get(&path, None).await.unwrap();
    let mut changed = published.manifest.unwrap();
    changed.applied_hlc_us += 1;
    let replacement = Bytes::from(serde_json::to_vec(&changed).unwrap());
    env.primary_store()
        .put(&path, replacement, PutMode::Update(object.token))
        .await
        .unwrap();
    assert!(matches!(base.load().await, Err(ManifestError::Checksum(found)) if found == path));
}

struct TestEnv {
    node_id: &'static str,
    objects: Arc<FaultedStore>,
    log: Option<MemoryLogDevice>,
    clock: Arc<ManualClock>,
    rng: Mutex<SmallRng>,
    transport: NoopTransport,
}

impl Default for TestEnv {
    fn default() -> Self {
        Self {
            node_id: OWNER,
            objects: Arc::default(),
            log: None,
            clock: Arc::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(10)),
            transport: NoopTransport,
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = FaultedStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &FaultedStore {
        &self.objects
    }
    fn log_device(&self) -> Option<&MemoryLogDevice> {
        self.log.as_ref()
    }
    fn transport(&self) -> &NoopTransport {
        &self.transport
    }
    fn clock(&self) -> &ManualClock {
        &self.clock
    }
    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        (self.node_id == node_id).then_some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut SmallRng) -> T) -> T {
        f(&mut self.rng.lock().unwrap())
    }
}

mod compaction;
mod cut_checkpoint;
mod persisted;
mod publication;
mod read_cache;
mod store;
mod table_lifecycle;
