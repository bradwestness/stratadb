use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_substrate::memory::{MemoryLogDevice, NoopTransport};
use strata_substrate::{Env, VersionToken};
use tokio::sync::Notify;

use crate::coord::LivenessRenewer;

use super::*;

mod fence_serial;
mod owner_adoption;

#[tokio::test]
async fn checked_retirement_on_another_partition_fences_the_pending_pin() {
    let env = PinRaceEnv::default();
    let store = &env.store;
    renewer(7).renew(&env).await.unwrap();
    let (head, token) = create_cut_head(&store.inner).await;
    let previous = prepare_cut(&store.inner, &head).await;
    let HeadCasOutcome::Committed { head, token } =
        pin_archived_journal_cut(&store.inner, "p0", &token, previous)
            .await
            .unwrap()
    else {
        panic!("expected the previous cut to commit");
    };
    let other = PartitionHead::initial("p1", "node-a", BTreeSet::from(["node-a".into()]), 1)
        .unwrap()
        .next_activate_with_node_epoch(
            2,
            Some(LogPosition(1)),
            NonZeroU64::new(7),
            A5ArchiveMode::Legacy,
        )
        .unwrap();
    let other_token = create_head(&store.inner, &other).await.unwrap();

    let outcome = race_pin(store, &head, &token, async || {
        reserve_retirement(&env, "p1", &other_token, true).await;
    })
    .await;
    let HeadCasOutcome::Conflict {
        current,
        token: current_token,
    } = outcome
    else {
        panic!("expected retirement on p1 to fence the pending pin on p0");
    };
    assert_ne!(current_token, token);
    assert_eq!(current, head);
    assert_eq!(current.archived_journal_cut(), Some(previous));
    assert_eq!(
        load_head(&store.inner, "p0").await.unwrap(),
        (current, current_token)
    );
}

#[tokio::test]
async fn newer_boot_heartbeat_fences_the_pending_pin() {
    let env = PinRaceEnv::default();
    let store = &env.store;
    renewer(7).renew(&env).await.unwrap();
    let (head, token) = create_cut_head(&store.inner).await;

    let outcome = race_pin(store, &head, &token, async || {
        renewer(8).renew(&env).await.unwrap();
    })
    .await;
    assert!(
        matches!(outcome, HeadCasOutcome::Conflict { current, token: current_token }
        if current.archived_journal_cut().is_none() && current_token != token)
    );
    let current = store
        .get(&liveness_path("node-a").unwrap(), None)
        .await
        .unwrap();
    assert_eq!(
        crate::coord::LivenessRecord::from_json_bytes(&current.bytes)
            .unwrap()
            .incarnation,
        8
    );
}

#[tokio::test]
async fn corrupt_cut_slot_blocks_heartbeat_and_fence_progress() {
    let env = PinRaceEnv::default();
    let store = &env.store;
    let heartbeat = liveness_path("node-a").unwrap();
    let heartbeat_token = renewer(7).renew(&env).await.unwrap();
    let (head, token) = create_cut_head(&store.inner).await;

    let outcome = race_pin(store, &head, &token, async || {
        let slot = ObjectPath::parse("cluster/manifest-boots/node-a/slots/1").unwrap();
        let original = store.get(&slot, None).await.unwrap();
        let mut corrupt: serde_json::Value = serde_json::from_slice(&original.bytes).unwrap();
        corrupt["cut_head_epoch"] = 3.into();
        let corrupted = store
            .put(
                &slot,
                Bytes::from(serde_json::to_vec(&corrupt).unwrap()),
                PutMode::Update(original.token),
            )
            .await
            .unwrap();

        let mut newer = renewer(8);
        assert!(matches!(newer.renew(&env).await, Err(CoordError::Codec(_))));
        assert_eq!(store.head(&heartbeat).await.unwrap().token, heartbeat_token);
        assert_eq!(
            load_head(store, "p0").await.unwrap(),
            (head.clone(), token.clone())
        );
        let registry = ObjectPath::parse("cluster/manifest-boots/node-a/registry").unwrap();
        let root: serde_json::Value =
            serde_json::from_slice(&store.get(&registry, None).await.unwrap().bytes).unwrap();
        assert_eq!(root["minimum_boot"], 8);
        assert_eq!(root["fenced"], 0);
        let reference = prepare_cut(&store.inner, &head).await;
        assert!(matches!(
            pin_archived_journal_cut(store, "p0", &token, reference).await,
            Err(CoordError::SupersededBoot { boot: 7, .. })
        ));

        store
            .put(&slot, original.bytes, PutMode::Update(corrupted.token))
            .await
            .unwrap();
        newer.renew(&env).await.unwrap();
    })
    .await;
    assert!(
        matches!(outcome, HeadCasOutcome::Conflict { current, token: current_token }
        if current.archived_journal_cut().is_none() && current_token != token)
    );
}

#[tokio::test]
async fn indeterminate_pin_resolves_a_conflicting_retirement_reservation() {
    let env = env_with_response(HeadWriteResponse::IndeterminateAfterWrite);
    let store = &env.store;
    let (head, token) = create_cut_head(&store.inner).await;
    let path = head_path("p0").unwrap();
    let outcome = race_pin(store, &head, &token, async || {
        reserve_retirement(&env, "p0", &token, false).await;
        assert_ne!(store.inner.head(&path).await.unwrap().token, token);
    })
    .await;
    assert!(
        matches!(outcome, HeadCasOutcome::Conflict { current, token: current_token }
        if current == head && current_token == token)
    );
    assert_eq!(load_head(&store.inner, "p0").await.unwrap(), (head, token));
}

#[tokio::test]
async fn inconclusive_cut_fence_requires_durable_readback_of_a_changed_token() {
    for response in [
        HeadWriteResponse::IndeterminateBeforeWrite,
        HeadWriteResponse::IndeterminateAfterWrite,
        HeadWriteResponse::PreconditionBeforeWrite,
    ] {
        let env = env_with_response(response);
        let store = &env.store;
        let heartbeat = liveness_path("node-a").unwrap();
        let heartbeat_token = renewer(7).renew(&env).await.unwrap();
        let mut head = head().next_acknowledge_a5(3, LogPosition(8)).unwrap();
        head.revision = u64::MAX;
        let token = create_head(&store.inner, &head).await.unwrap();
        crate::sst::manifest::boot_fence::register_cut_pin(store, &head)
            .await
            .unwrap();

        // Let the fence's head CAS proceed and lose its response.
        store.resume.notify_one();
        let mut successor = renewer(8);
        let result = successor.renew(&env).await;
        if matches!(
            response,
            HeadWriteResponse::IndeterminateBeforeWrite
                | HeadWriteResponse::PreconditionBeforeWrite
        ) {
            assert!(matches!(result, Err(CoordError::AmbiguousWrite(_))));
            assert_eq!(store.head(&heartbeat).await.unwrap().token, heartbeat_token);
            assert_eq!(
                load_head(store, "p0").await.unwrap(),
                (head.clone(), token.clone())
            );
            successor.renew(&env).await.unwrap();
        } else {
            result.unwrap();
        }
        let (current, current_token) = load_head(store, "p0").await.unwrap();
        assert_eq!(current, head);
        assert_ne!(current_token, token);
        assert_ne!(store.head(&heartbeat).await.unwrap().token, heartbeat_token);
    }
}

fn env_with_response(response: HeadWriteResponse) -> PinRaceEnv {
    PinRaceEnv {
        store: PausedPinStore {
            response,
            ..PausedPinStore::default()
        },
        ..PinRaceEnv::default()
    }
}

async fn create_cut_head(store: &MemoryObjectStore) -> (PartitionHead, VersionToken) {
    let head = head().next_acknowledge_a5(3, LogPosition(8)).unwrap();
    let token = create_head(store, &head).await.unwrap();
    (head, token)
}

async fn prepare_cut(store: &MemoryObjectStore, head: &PartitionHead) -> ArchivedJournalCutRef {
    let replay = replay(if head.archived_journal_cut().is_some() {
        5
    } else {
        3
    });
    ArchivedJournalCut::new(head, &replay, head.archived_journal_cut())
        .unwrap()
        .publish(store, &replay.scope)
        .await
        .unwrap()
}

async fn race_pin(
    store: &PausedPinStore,
    head: &PartitionHead,
    token: &VersionToken,
    race: impl AsyncFnOnce(),
) -> HeadCasOutcome {
    let reference = prepare_cut(&store.inner, head).await;
    let pin = pin_archived_journal_cut(store, "p0", token, reference);
    tokio::pin!(pin);
    tokio::select! {
        biased;
        result = &mut pin => panic!("pin finished before submitting its CAS: {result:?}"),
        () = store.submitted.notified() => {}
    }
    race().await;
    store.resume.notify_one();
    pin.await.unwrap()
}

async fn reserve_retirement(
    env: &PinRaceEnv,
    partition: &str,
    token: &VersionToken,
    confirm: bool,
) {
    let store = &env.store.inner;
    let BootRetirement::Pending(retirement) = LivenessTracker::new(Duration::ZERO)
        .prepare_retirement(store, "node-a", 7, &env.clock)
        .await
        .unwrap()
    else {
        panic!("expected a boot retirement intent");
    };
    assert!(
        retirement
            .reserve(
                store,
                partition,
                token,
                || Ok(()),
                async || Ok::<_, CoordError>(())
            )
            .await
            .unwrap()
    );
    if confirm {
        assert!(retirement.confirm(store).await.unwrap());
    }
}

fn renewer(boot: u64) -> LivenessRenewer {
    LivenessRenewer::new("node-a", "zone-a", "127.0.0.1:9000", boot).unwrap()
}

#[derive(Default)]
struct PausedPinStore {
    inner: MemoryObjectStore,
    intercepted: AtomicBool,
    submitted: Notify,
    resume: Notify,
    response: HeadWriteResponse,
    content_tokens: bool,
    fence_read_fault: Mutex<Option<fence_serial::FenceReadFault>>,
}

const CUT_HEAD_PATH: &str = "partitions/p0/head";

impl PausedPinStore {
    async fn write_head(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if !self.content_tokens {
            return self.inner.put(path, bytes, mode).await;
        }
        let mode = match mode {
            PutMode::Create => PutMode::Create,
            PutMode::Update(expected) => {
                let current = self.inner.get(path, None).await?;
                if content_token(&current.bytes) != expected {
                    return Err(StoreError::Precondition(path.clone()));
                }
                PutMode::Update(current.token)
            }
        };
        let token = content_token(&bytes);
        let mut stored = self.inner.put(path, bytes, mode).await?;
        stored.token = token;
        Ok(stored)
    }
}

fn content_token(bytes: &[u8]) -> VersionToken {
    VersionToken::new(std::str::from_utf8(bytes).unwrap())
}

#[derive(Clone, Copy, Default)]
enum HeadWriteResponse {
    #[default]
    Actual,
    IndeterminateBeforeWrite,
    IndeterminateAfterWrite,
    PreconditionBeforeWrite,
}

impl ObjectStore for PausedPinStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let mut object = self.inner.get(path, range).await?;
        if self.content_tokens && path.as_str() == CUT_HEAD_PATH {
            object.token = content_token(&self.inner.get(path, None).await?.bytes);
            if let Some(fault) = self.fence_read_fault.lock().unwrap().take() {
                object.bytes = fault.apply(&object.bytes);
            }
        }
        Ok(object)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if path.as_str() != CUT_HEAD_PATH {
            return self.inner.put(path, bytes, mode).await;
        }
        if self.intercepted.swap(true, Ordering::Relaxed) {
            return self.write_head(path, bytes, mode).await;
        }
        self.submitted.notify_one();
        self.resume.notified().await;
        match self.response {
            HeadWriteResponse::Actual => return self.write_head(path, bytes, mode).await,
            HeadWriteResponse::IndeterminateBeforeWrite => {}
            HeadWriteResponse::IndeterminateAfterWrite => {
                let _ = self.write_head(path, bytes, mode).await;
            }
            HeadWriteResponse::PreconditionBeforeWrite => {
                return Err(StoreError::Precondition(path.clone()));
            }
        }
        Err(StoreError::Indeterminate("lost head CAS result".into()))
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

struct PinRaceEnv {
    store: PausedPinStore,
    log: MemoryLogDevice,
    clock: ManualClock,
    rng: Mutex<SmallRng>,
    transport: NoopTransport,
}

impl Default for PinRaceEnv {
    fn default() -> Self {
        Self {
            store: PausedPinStore::default(),
            log: MemoryLogDevice::default(),
            clock: ManualClock::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(1)),
            transport: NoopTransport,
        }
    }
}

impl Env for PinRaceEnv {
    type PrimaryStore = PausedPinStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        NonZeroU64::new(7).filter(|_| node_id == "node-a")
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut self.rng.lock().unwrap())
    }
}
