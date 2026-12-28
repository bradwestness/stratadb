use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::{SeedableRng, rngs::SmallRng};
use strata_substrate::Env;
use strata_substrate::memory::{ManualClock, NoopTransport};

use crate::coord::{LivenessTracker, StormGuard};
use crate::repl::failover::ClaimReadiness;
use crate::repl::fenced_restore::write_restore;
use crate::repl::{
    DegradedSegment, FailoverOutcome, FencedTakeoverPlan, PartitionOwner, ProtectedArchiveTakeover,
    ProtectedTakeoverError, decode_rpc, degraded_segment_path, takeover_and_activate_from_archive,
    takeover_and_activate_protected, verify_legacy_archive_startup,
};

use super::legacy_uploads::{put_upload, put_upload_in_epoch};
use super::*;

mod claim_races;
mod preparation;
mod retirement;
mod shared_stream;
use claim_races::ActivationStore;

#[tokio::test]
async fn protected_takeover_uses_confirmed_seals_after_reclaiming_the_local_prefix() {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    put_upload(&fixture, &fixture.entries[..3]).await;
    seal(&fixture, &fixture.store, 3).await;
    let env = activation_env(fixture);
    let outcome = take_over_protected(&env).await.unwrap();

    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = outcome
    else {
        panic!("expected a protected takeover");
    };
    assert!(owner.head().activated);
    assert_eq!(barrier_pos, LogPosition(6));
    let fixture = env.fixture();
    let saved = fixture
        .log
        .load_recovery_checkpoint()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.point, point(&fixture.entries[3]));
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        [
            fixture.entries[3].clone(),
            write(5, b"restored"),
            barrier(6, 2),
        ]
    );
}

async fn take_over_protected(
    env: &ActivationEnv,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    let fixture = env.fixture();
    let original = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let request = ProtectedArchiveTakeover {
        snapshot: &original,
        local_replica: Arc::clone(&fixture.local),
        historical_classes: BTreeMap::new(),
        base_stagger: Duration::ZERO,
    };

    Box::pin(takeover_and_activate_protected(
        env,
        "node-b",
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        request,
        |_, _| FenceRetention::Protected(env.primary_store()),
    ))
    .await
}

#[tokio::test]
async fn fresh_planned_takeover_activates_with_a_reclaimed_legacy_upload() {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    put_upload(&fixture, &fixture.entries[..3]).await;
    put_upload(&fixture, &fixture.entries[1..2]).await;
    let env = activation_env(fixture);

    let outcome = take_over(&env, 3).await;

    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = outcome.unwrap()
    else {
        panic!("expected a fresh claim and activation");
    };
    assert_eq!(barrier_pos, LogPosition(6));
    assert!(owner.head().activated);
    assert_eq!(owner.head().epoch, Epoch(2));
    let fixture = env.fixture();
    let path = degraded_segment_path(PARTITION, Epoch(2), LogPosition(4), barrier_pos).unwrap();
    let uploaded: DegradedSegment =
        decode_rpc(&fixture.store.get(&path, None).await.unwrap().bytes).unwrap();
    let retained = [
        fixture.entries[3].clone(),
        write(5, b"restored"),
        barrier(6, 2),
    ];
    assert_eq!(uploaded.entries, retained);
    assert_eq!(fixture.log.read(LogPosition(1), 8).await.unwrap(), retained);
    verify_legacy_archive_startup(
        &env,
        owner.head(),
        fixture.cut.point,
        None,
        None,
        Duration::from_secs(1),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn fresh_planned_takeover_requires_legacy_coverage_through_the_cut() {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    put_upload(&fixture, &fixture.entries[1..2]).await;
    let env = activation_env(fixture);
    let original = load_head(env.primary_store(), PARTITION).await.unwrap();

    let result = take_over(&env, 3).await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::IncompleteLegacyCoverage(LogPosition(3)))
    ));
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        original
    );
}

#[tokio::test]
async fn fresh_planned_takeover_reserves_reclaimed_checkpoint_reads_before_publishing() {
    const CUT: u64 = 256;
    const COPIES: u64 = 124;
    let fixture = repeated_overlaps(CUT, COPIES).await;
    put_upload(&fixture, &fixture.entries[..usize::try_from(CUT).unwrap()]).await;
    let env = activation_env(fixture);
    let original = load_head(env.primary_store(), PARTITION).await.unwrap();

    let result = take_over(&env, CUT + COPIES + 2).await;

    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        original
    );
}

async fn take_over(
    env: &ActivationEnv,
    seal_at: u64,
) -> Result<FailoverOutcome, FencedRestoreError> {
    let fixture = env.fixture();
    let cursor = seal(fixture, env.primary_store(), seal_at).await;
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let anchor = point(fixture.entries.last().unwrap());
    let planned = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();
    let recovery = FencedTakeoverPlan::new(
        &snapshot,
        Arc::clone(&fixture.local),
        planned.sources(),
        anchor,
    );
    Box::pin(takeover_and_activate_from_archive(
        env,
        "node-b",
        PARTITION,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        Duration::ZERO,
        recovery,
    ))
    .await
}

#[tokio::test]
async fn planned_replacement_claim_reserves_the_activation_checkpoint_scan() {
    check_claim_checkpoint_budget(125, false).await;
    check_claim_checkpoint_budget(124, true).await;
}

#[tokio::test]
async fn planned_takeover_reuses_an_inherited_checkpoint_near_the_slot_limit() {
    const CUT: u64 = 257;
    const COPIES: u64 = 123;
    const SEAL: u64 = CUT + COPIES + 2;
    let fixture = repeated_overlaps(CUT, COPIES).await;
    put_upload(&fixture, &fixture.entries[..usize::try_from(CUT).unwrap()]).await;
    let anchor = point(fixture.entries.last().unwrap());
    let full = MemoryLogDevice::default();
    full.append(None, &fixture.entries).await.unwrap();
    let pinned = checkpoint(&full, &fixture.head, anchor).await;
    publish_claim_for(&fixture, CUT + 2, Some(&pinned), 8).await;
    let env = activation_env(fixture);

    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = take_over(&env, SEAL).await.unwrap()
    else {
        panic!("expected the replacement to claim and activate");
    };
    assert_eq!(owner.head().epoch, Epoch(3));
    assert!(owner.head().activated);
    assert_eq!(barrier_pos, LogPosition(CUT + 3));
}

async fn check_claim_checkpoint_budget(copies: u64, fits_twice: bool) {
    const CUT: u64 = 256;
    let fixture = repeated_overlaps(CUT, copies).await;
    let anchor = point(fixture.entries.last().unwrap());
    let full = MemoryLogDevice::default();
    full.append(None, &fixture.entries).await.unwrap();
    let pinned = checkpoint(&full, &fixture.head, anchor).await;
    publish_claim(&fixture, CUT + 1, Some(&pinned)).await;
    let cursor = seal(&fixture, &fixture.store, CUT + copies + 2).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let plan = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();
    let prefix = Arc::new(
        verify_claim_coverage(
            &snapshot,
            plan.sources(),
            &fixture.local,
            &fixture.log,
            anchor,
            &snapshot.head().owner_history[&1],
        )
        .await
        .unwrap()
        .0,
    );
    let target = Epoch(3);
    let readiness = ClaimReadiness::new(Arc::clone(&prefix), None);
    let result = readiness
        .fence(&fixture.log, &fixture.local, &snapshot, target)
        .await;
    if fits_twice {
        result.unwrap();
        // The same inherited pin must still fit before activation stages any entries.
        prefix
            .fence_checkpoint(&fixture.log, &fixture.local, &snapshot, target, None)
            .await
            .unwrap();
    } else {
        assert!(
            matches!(
                result,
                Err(FencedRestoreError::Replay(FencedReplayError::Replay(
                    ReplayError::Archive(ArchiveReadError::SlotReadLimit)
                )))
            ),
            "{result:?}"
        );
        assert_eq!(
            load_head(&fixture.store, PARTITION).await.unwrap(),
            (snapshot.head().clone(), snapshot.token().clone())
        );
    }
}

#[tokio::test]
async fn planned_activation_resumes_an_unpinned_reclaimed_claim() {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    put_upload(&fixture, &fixture.entries[..3]).await;
    claim(&fixture, 3).await;
    let env = activation_env(fixture);
    let fixture = env.fixture();
    let cursor = seal(fixture, env.primary_store(), 3).await;
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let local = &fixture.local;
    let anchor = point(&fixture.entries[3]);
    assert!(snapshot.head().sealed_recovery_anchor.is_none());
    assert_eq!(local.replay_base().await, fixture.cut.point);
    assert_eq!(local.barrier_position_for_epoch(anchor.epoch).await, None);
    let planned = plan_sealed_recovery(&snapshot, anchor, &[&cursor])
        .await
        .unwrap();
    let recovery = FencedTakeoverPlan::new(&snapshot, Arc::clone(local), planned.sources(), anchor);
    let mut owner = PartitionOwner::new(
        "node-b",
        snapshot.head().clone(),
        snapshot.token().clone(),
        Arc::clone(local),
    )
    .unwrap();

    let (claimed, prefix) = owner
        .prepare_sealed_restore(&env, &recovery, &fixture.log, None, None)
        .await
        .unwrap();
    let full = MemoryLogDevice::default();
    full.append(None, &fixture.entries).await.unwrap();
    let expected = checkpoint(&full, &fixture.head, anchor).await;
    assert_eq!(
        claimed.head().sealed_recovery_anchor.as_deref(),
        Some(&expected)
    );
    let (head, token) = load_head(env.primary_store(), PARTITION).await.unwrap();
    assert_eq!((&head, &token), (claimed.head(), claimed.token()));

    let restored = write_restore(&claimed, planned.sources(), local, &fixture.log, &prefix)
        .await
        .unwrap();
    assert_eq!(restored.barrier, LogPosition(6));
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        [
            fixture.entries[3].clone(),
            write(5, b"restored"),
            barrier(6, 2)
        ]
    );
}

struct ActivationEnv {
    store: ActivationStore,
    clock: ManualClock,
    rng: Mutex<SmallRng>,
}

impl ActivationEnv {
    fn fixture(&self) -> &Fixture {
        &self.store.fixture
    }
}

fn activation_env(fixture: Fixture) -> ActivationEnv {
    ActivationEnv {
        store: ActivationStore::new(fixture),
        clock: ManualClock::default(),
        rng: Mutex::new(SmallRng::seed_from_u64(42)),
    }
}

impl Env for ActivationEnv {
    type PrimaryStore = ActivationStore;
    type Log = CutLog;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.fixture().log)
    }

    fn transport(&self) -> &Self::PeerTransport {
        &NoopTransport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut self.rng.lock().unwrap())
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        (node_id == "node-b").then(|| NonZeroU64::new(10).unwrap())
    }
}
