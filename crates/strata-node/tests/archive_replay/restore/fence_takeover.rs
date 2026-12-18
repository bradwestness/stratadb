use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use strata_node::archive::{ReplayDiscoveryStep, ReplayStreamDiscovery, SealedPlanningStep};
use strata_node::coord::{
    CoordError, LivenessRenewer, LivenessTracker, StormGuard, StormGuardConfig, load_head,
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
    let mut env = RecoveryEnv::with_store(A5ListingOutage::default());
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

#[derive(Default)]
struct A5ListingOutage {
    store: MemoryObjectStore,
    listings: AtomicU32,
}

impl ObjectStore for A5ListingOutage {
    fn redundancy(&self) -> strata_substrate::Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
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
    let mut discovery = ReplayStreamDiscovery::new(&snapshot, LogPoint::default())
        .await
        .unwrap();
    assert!(matches!(
        discovery.next().await.unwrap(),
        ReplayDiscoveryStep::Continue
    ));
    let requirement = discovery.required_uploads().unwrap().next().unwrap();
    let mut cursor = ArchiveFenceCursor::new(
        PARTITION,
        GENERATION,
        requirement.retention_class.unwrap(),
        requirement.incarnation.clone(),
        Epoch(2),
        120_000,
        &FenceRetention::Protected(&env.store),
    )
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
    assert_eq!(
        cursor
            .next_if_expired(
                &snapshot,
                requirement.epoch,
                &mut tracker,
                &mut storm_guard,
                env.clock()
            )
            .await
            .unwrap(),
        FenceStep::Occupied { sequence: 1 }
    );
    assert!(matches!(
        cursor.next_if_expired(&snapshot, requirement.epoch, &mut tracker, &mut storm_guard, env.clock()).await.unwrap(),
        FenceStep::Sealed { fence, .. } if fence.sequence == 2
    ));

    assert_retirement(&env, live_boot, &mut renewer).await;

    let SealedPlanningStep::Ready(plan) = discovery
        .into_planner()
        .step(&[&cursor], &BTreeMap::new())
        .await
        .unwrap()
    else {
        panic!("expected a complete recovery plan from the fenced stream");
    };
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
