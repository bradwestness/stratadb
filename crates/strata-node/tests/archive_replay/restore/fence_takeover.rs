use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use strata_node::archive::{
    ArchiveTakeoverPreparation, ArchiveTakeoverStep, FenceError, TakeoverPreparationError,
};
use strata_node::coord::{
    CoordError, DEFAULT_LIVENESS_EXPIRY, LivenessRenewer, LivenessTracker, StormGuard,
    StormGuardConfig, head_path, liveness_path, load_head,
};
use strata_node::repl::{
    FailoverOutcome, takeover_and_activate, takeover_and_activate_from_archive,
};
use strata_substrate::{ByteRange, Clock, Env, Object, ObjectMeta, ObjectPath, StoreError, Stored};

use super::activation::{log_entries, put_upload};
use super::preflight::RecoveryEnv;
use super::*;

#[tokio::test]
async fn discovered_expired_stream_can_be_fenced_planned_and_activated() {
    check_fenced_takeover(NODE_EPOCH).await;
}

#[tokio::test]
async fn sealed_takeover_allows_an_older_boot_to_keep_renewing() {
    check_fenced_takeover(NODE_EPOCH - 1).await;
}

#[tokio::test]
async fn checked_short_seal_preserves_ordinary_a5_recovery() {
    check_a5_fallback(SealedPrefix::Short).await;
}

#[tokio::test]
async fn checked_seal_with_matching_tip_preserves_ordinary_a5_recovery_on_conflict() {
    check_a5_fallback(SealedPrefix::Conflicting {
        split_upload: false,
    })
    .await;
    check_a5_fallback(SealedPrefix::Conflicting { split_upload: true }).await;
}

#[tokio::test]
async fn sealed_preflight_listing_outages_open_the_breaker_before_another_scan() {
    let mut env = RecoveryEnv::with_store(RecoveryOutages::default());
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let head = initial_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let cursor = write_and_seal(&env.store, &head, &[barrier_frame(1, 1, 0)]).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&cursor])
        .await
        .unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut tracker = LivenessTracker::default();
    let mut guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 2,
        ..StormGuardConfig::default()
    });
    let mut attempt = async || {
        takeover_and_activate_from_archive(
            &env,
            SECOND,
            PARTITION,
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            plan.for_takeover(Arc::clone(&replica)),
        )
        .await
    };
    for listings in 1..=2 {
        assert!(matches!(
            attempt().await,
            Err(FencedRestoreError::Replica(ReplError::Store(
                StoreError::Unavailable(_)
            )))
        ));
        assert_eq!(env.store.listings.load(Ordering::SeqCst), listings);
    }
    assert!(matches!(
        attempt().await,
        Err(FencedRestoreError::Replica(ReplError::Coord(
            CoordError::StormGuardOpen {
                consecutive_failures: 2,
                ..
            }
        )))
    ));
    assert!(guard.is_open(env.clock().now()));
    assert_eq!(env.store.listings.load(Ordering::SeqCst), 2);
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
}

#[tokio::test]
async fn preparation_discovery_outages_block_retirement_until_cooldown() {
    check_discovery_cooldown(DiscoveryOutage::Catalog, 2).await;
}

#[tokio::test]
async fn preparation_initial_head_outages_block_retirement_until_cooldown() {
    check_discovery_cooldown(DiscoveryOutage::InitialHead, 0).await;
}

async fn check_discovery_cooldown(outage: DiscoveryOutage, steps_before_outage: usize) {
    let env = RecoveryEnv::with_store(RecoveryOutages {
        outage: Some(outage),
        ..RecoveryOutages::default()
    });
    create_head(&env.store, &initial_head()).await.unwrap();
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    env.store
        .discovery_unavailable
        .store(true, Ordering::SeqCst);
    let mut preparation =
        ArchiveTakeoverPreparation::new(&snapshot, LogPoint::default(), BTreeMap::new(), 120_000)
            .unwrap();
    let mut tracker = LivenessTracker::default();
    let mut renewer = LivenessRenewer::new(NODE, "zone-a", "127.0.0.1:1234", NODE_EPOCH).unwrap();
    renewer.renew(&env).await.unwrap();
    assert!(
        tracker
            .poll_node(&env.store, NODE, env.clock())
            .await
            .unwrap()
    );
    let heartbeat_path = liveness_path(NODE).unwrap();
    let heartbeat = env.store.get(&heartbeat_path, None).await.unwrap();
    let cooldown_after_expiry = Duration::from_secs(45);
    let mut guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 2,
        cooldown: DEFAULT_LIVENESS_EXPIRY + cooldown_after_expiry,
        ..StormGuardConfig::default()
    });
    let mut next = async |guard: &mut StormGuard| {
        preparation
            .next(&mut tracker, guard, env.clock(), |_, _| {
                FenceRetention::Protected(&env.store)
            })
            .await
    };
    for _ in 0..steps_before_outage {
        next(&mut guard).await.unwrap();
    }
    for failures in 1..=2 {
        assert!(matches!(
            next(&mut guard).await,
            Err(TakeoverPreparationError::Discovery(_))
        ));
        assert_eq!(guard.consecutive_failures(), failures);
    }
    assert!(guard.is_open(env.clock().now()));
    env.clock().advance(DEFAULT_LIVENESS_EXPIRY);
    env.store
        .discovery_unavailable
        .store(false, Ordering::SeqCst);
    let mut blocked = None;
    for _ in 0..16 {
        let step = next(&mut guard).await;
        if !matches!(step, Ok(ArchiveTakeoverStep::Continue)) {
            blocked = Some(step);
            break;
        }
    }
    assert!(matches!(
        blocked,
        Some(Err(TakeoverPreparationError::Fence(
            FenceError::Coordination(CoordError::StormGuardOpen { .. })
        )))
    ));
    assert_eq!(
        env.store.get(&heartbeat_path, None).await.unwrap().bytes,
        heartbeat.bytes
    );
    let slot = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, 1).unwrap();
    assert!(matches!(
        env.store.head(&slot).await,
        Err(StoreError::NotFound(_))
    ));
    env.clock().advance(cooldown_after_expiry);
    assert!(matches!(
        next(&mut guard).await.unwrap(),
        ArchiveTakeoverStep::Fence {
            step: FenceStep::Sealed { .. },
            ..
        }
    ));
}

#[derive(Clone, Copy)]
enum DiscoveryOutage {
    InitialHead,
    Catalog,
}

#[derive(Default)]
struct RecoveryOutages {
    store: MemoryObjectStore,
    listings: AtomicU32,
    outage: Option<DiscoveryOutage>,
    discovery_unavailable: AtomicBool,
}

impl ObjectStore for RecoveryOutages {
    fn redundancy(&self) -> strata_substrate::Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if matches!(self.outage, Some(DiscoveryOutage::InitialHead))
            && self.discovery_unavailable.load(Ordering::SeqCst)
            && head_path(PARTITION).is_ok_and(|head| head == *path)
        {
            return Err(StoreError::Unavailable("head read unavailable".into()));
        }
        self.store.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.store.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.store.put(path, bytes, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if prefix.is_some_and(|path| path.as_str().ends_with("/degraded")) {
            self.listings.fetch_add(1, Ordering::SeqCst);
            return Err(StoreError::Unavailable("A5 listing unavailable".into()));
        }
        if matches!(self.outage, Some(DiscoveryOutage::Catalog))
            && self.discovery_unavailable.load(Ordering::SeqCst)
            && prefix.is_some_and(|path| path.as_str().contains("/catalogs/"))
        {
            return Err(StoreError::Unavailable(
                "catalog listing unavailable".into(),
            ));
        }
        self.store.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.store.delete(path).await
    }
}

#[derive(Clone, Copy)]
enum SealedPrefix {
    Short,
    Conflicting { split_upload: bool },
}

async fn put_a5_and_archive(
    env: &RecoveryEnv,
    head: &PartitionHead,
    prefix: SealedPrefix,
) -> Vec<LogEntry> {
    let frames = [
        barrier_frame(1, 1, 0),
        write_frame(2, 1, 1),
        write_frame(3, 1, 1),
    ];
    let mut uploaded = log_entries(&frames);
    let archive = match prefix {
        SealedPrefix::Short => &frames[..2],
        SealedPrefix::Conflicting { .. } => {
            uploaded[1].payload = LogRecord::Data {
                payload: Bytes::from_static(b"conflicting acknowledged mutation"),
            }
            .encode()
            .unwrap();
            &frames[..]
        }
    };
    let mut first_upload = uploaded.clone();
    if let SealedPrefix::Conflicting { split_upload: true } = prefix {
        let tip = first_upload.pop().unwrap();
        put_upload(&env.store, head.epoch, vec![tip]).await;
    }
    put_upload(&env.store, head.epoch, first_upload).await;
    write_initial_archive_slot(&env.store, head, archive).await;
    uploaded
}

async fn check_a5_fallback(prefix: SealedPrefix) {
    let mut env = RecoveryEnv::new();
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(3));
    let token = create_head(&env.store, &head).await.unwrap();
    let uploaded = put_a5_and_archive(&env, &head, prefix).await;

    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let mut cursor = ArchiveFenceCursor::new(
        PARTITION,
        GENERATION,
        head.retention_class,
        ArchiveIncarnation {
            node_id: NODE.into(),
            node_epoch: NODE_EPOCH,
        },
        Epoch(2),
        120_000,
        &FenceRetention::Protected(&env.store),
    )
    .unwrap();
    let mut tracker = LivenessTracker::default();
    let mut storm_guard = StormGuard::default();
    assert_eq!(
        cursor
            .next_if_expired(
                &snapshot,
                Epoch(1),
                &mut tracker,
                &mut storm_guard,
                env.clock()
            )
            .await
            .unwrap(),
        FenceStep::Occupied { sequence: 1 }
    );
    assert!(matches!(
        cursor.next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, env.clock())
            .await.unwrap(),
        FenceStep::Sealed { fence, .. } if fence.sequence == 2
    ));

    let plan = plan_sealed_recovery(&snapshot, LogPoint::default(), &[&cursor])
        .await
        .unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let result = takeover_and_activate_from_archive(
        &env,
        SECOND,
        PARTITION,
        &mut tracker,
        &mut storm_guard,
        Duration::ZERO,
        plan.for_takeover(Arc::clone(&replica)),
    )
    .await;
    match prefix {
        SealedPrefix::Short => assert!(matches!(
            result,
            Err(FencedRestoreError::ArchiveFenceCoverage(LogPosition(3)))
        )),
        SealedPrefix::Conflicting { .. } => assert!(matches!(
            result,
            Err(FencedRestoreError::DegradedCoverage(LogPoint {
                position: LogPosition(2),
                epoch: Epoch(1)
            }))
        )),
    }
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert_eq!(env.log.read(LogPosition(1), 1).await.unwrap(), []);
    assert!(matches!(
        takeover_and_activate(
            &env, SECOND, PARTITION, &mut tracker, &mut storm_guard, Duration::ZERO, replica,
        ).await.unwrap(),
        FailoverOutcome::BecameOwner { owner, barrier_pos: LogPosition(4), .. }
            if owner.head().activated
    ));
    assert_eq!(env.log.read(LogPosition(1), 3).await.unwrap(), uploaded);
}

async fn check_fenced_takeover(live_boot: u64) {
    let mut env = RecoveryEnv::new();
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    write_initial_archive_slot(&env.store, &head, &frames).await;

    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let mut preparation =
        ArchiveTakeoverPreparation::new(&snapshot, LogPoint::default(), BTreeMap::new(), 120_000)
            .unwrap();
    let mut tracker = LivenessTracker::default();
    let mut storm_guard = StormGuard::default();
    let mut renewer = LivenessRenewer::new(NODE, "zone-a", "127.0.0.1:1234", live_boot).unwrap();
    renewer.renew(&env).await.unwrap();
    assert!(
        tracker
            .poll_node(&env.store, NODE, env.clock())
            .await
            .unwrap()
    );
    env.clock().advance(Duration::from_secs(15));
    if live_boot < NODE_EPOCH {
        renewer.renew(&env).await.unwrap();
    }
    let mut sealed = None;
    for _ in 0..32 {
        let step = preparation
            .next(&mut tracker, &mut storm_guard, env.clock(), |_, _| {
                FenceRetention::Protected(&env.store)
            })
            .await
            .unwrap();
        match step {
            ArchiveTakeoverStep::Fence {
                step: FenceStep::Sealed { fence, .. },
                ..
            } => {
                sealed = Some(fence.sequence);
            }
            ArchiveTakeoverStep::Complete => break,
            _ => {}
        }
    }
    assert_eq!(sealed, Some(2));

    assert_retirement(&env, live_boot, &mut renewer).await;

    let plan = preparation.plan().await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = takeover_and_activate_from_archive(
        &env,
        SECOND,
        PARTITION,
        &mut tracker,
        &mut storm_guard,
        Duration::ZERO,
        plan.for_takeover(replica),
    )
    .await
    .unwrap()
    else {
        panic!("expected archive takeover to activate");
    };
    assert_eq!(barrier_pos, LogPosition(3));
    assert!(owner.head().activated);
    assert_eq!(
        env.log.read(LogPosition(1), 2).await.unwrap(),
        frames
            .iter()
            .map(|frame| stle_to_log_entry(frame).unwrap().1)
            .collect::<Vec<_>>()
    );
}

async fn assert_retirement(env: &RecoveryEnv, live_boot: u64, renewer: &mut LivenessRenewer) {
    let mut observer = LivenessTracker::default();
    if live_boot == NODE_EPOCH {
        assert!(matches!(
            renewer.renew(env).await,
            Err(CoordError::InvalidTransition(_))
        ));
        assert!(
            !observer
                .poll_node(&env.store, NODE, env.clock())
                .await
                .unwrap()
        );
    } else {
        renewer.renew(env).await.unwrap();
        assert!(
            observer
                .poll_node(&env.store, NODE, env.clock())
                .await
                .unwrap()
        );
        assert_eq!(observer.peer(NODE).unwrap().record.incarnation, live_boot);
        let mut target =
            LivenessRenewer::new(NODE, "zone-a", "127.0.0.1:1234", NODE_EPOCH).unwrap();
        assert!(matches!(
            target.renew(env).await,
            Err(CoordError::InvalidTransition(_))
        ));
    }
}
