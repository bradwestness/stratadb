use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};

use rand::{SeedableRng, rngs::SmallRng};
use strata_substrate::Env;
use strata_substrate::memory::{ManualClock, NoopTransport};

use crate::repl::failover::ClaimReadiness;
use crate::repl::fenced_restore::write_restore;
use crate::repl::{FencedTakeoverPlan, PartitionOwner};

use super::*;

#[tokio::test]
async fn planned_replacement_claim_reserves_the_activation_checkpoint_scan() {
    check_claim_checkpoint_budget(125, false).await;
    check_claim_checkpoint_budget(124, true).await;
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
        .unwrap(),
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
    claim(&fixture, 3).await;
    let env = ActivationEnv {
        fixture,
        clock: ManualClock::default(),
        rng: Mutex::new(SmallRng::seed_from_u64(42)),
    };
    let fixture = &env.fixture;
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
    fixture: Fixture,
    clock: ManualClock,
    rng: Mutex<SmallRng>,
}

impl Env for ActivationEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = CutLog;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.fixture.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.fixture.log)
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
