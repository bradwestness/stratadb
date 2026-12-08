//! Deterministic virtual monotonic/wall clock with per-node skew and VM pause injection.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use strata_substrate::{Clock, MonoTime, WallTime};
use tokio::sync::Notify;

const DEFAULT_START_WALL_US: u64 = 1_700_000_000_000_000;

/// Shared virtual timebase driving all simulated nodes in a cluster.
#[derive(Debug)]
pub struct SimWorldClock {
    mono_ns: AtomicU64,
    wall_us: AtomicU64,
    wake: Notify,
}

impl Default for SimWorldClock {
    fn default() -> Self {
        Self::new(0, DEFAULT_START_WALL_US)
    }
}

impl SimWorldClock {
    /// Creates a virtual world clock starting at `(mono_ns, wall_us)`.
    #[must_use]
    pub fn new(mono_ns: u64, wall_us: u64) -> Self {
        Self {
            mono_ns: AtomicU64::new(mono_ns),
            wall_us: AtomicU64::new(wall_us),
            wake: Notify::new(),
        }
    }

    /// Current virtual monotonic time in nanoseconds (`CK1`).
    #[must_use]
    pub fn now(&self) -> MonoTime {
        MonoTime(self.mono_ns.load(Ordering::SeqCst))
    }

    /// Current virtual monotonic time in whole milliseconds.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.now().0 / 1_000_000
    }

    /// Current virtual base wall-clock time in microseconds since Unix epoch (`CK2`).
    #[must_use]
    pub fn wall(&self) -> WallTime {
        WallTime(self.wall_us.load(Ordering::SeqCst))
    }

    /// Advances virtual monotonic and wall clocks by `duration` (saturating) and wakes sleepers.
    pub fn advance(&self, duration: Duration) {
        let add_nanos = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let add_micros = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        let _ = self
            .mono_ns
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                Some(cur.saturating_add(add_nanos))
            });
        let _ = self
            .wall_us
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                Some(cur.saturating_add(add_micros))
            });
        self.wake.notify_waiters();
    }

    /// Advances virtual time forward to at least `target_ms` milliseconds.
    pub fn advance_to_ms(&self, target_ms: u64) {
        let deadline_ns = target_ms.saturating_mul(1_000_000);
        let cur = self.now().0;
        if deadline_ns > cur {
            self.advance(Duration::from_nanos(deadline_ns - cur));
        }
    }

    /// Creates a per-node [`SimClock`] view attached to this shared world clock.
    #[must_use]
    pub fn node_clock(self: &Arc<Self>) -> SimClock {
        SimClock {
            world: Arc::clone(self),
            wall_offset_us: Arc::new(AtomicI64::new(0)),
            paused_until_ns: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(crate) fn notify(&self) -> &Notify {
        &self.wake
    }
}

/// Per-node [`Clock`] backed by [`SimWorldClock`] with injectable wall skew and VM pauses.
#[derive(Clone, Debug)]
pub struct SimClock {
    world: Arc<SimWorldClock>,
    wall_offset_us: Arc<AtomicI64>,
    paused_until_ns: Arc<AtomicU64>,
}

impl Default for SimClock {
    fn default() -> Self {
        Arc::new(SimWorldClock::default()).node_clock()
    }
}

impl SimClock {
    /// Sets a signed wall-clock offset in microseconds (simulates NTP jumps / clock drift).
    pub fn set_wall_offset_us(&self, offset_us: i64) {
        self.wall_offset_us.store(offset_us, Ordering::SeqCst);
    }

    /// Returns the currently configured wall-clock offset in microseconds.
    #[must_use]
    pub fn wall_offset_us(&self) -> i64 {
        self.wall_offset_us.load(Ordering::SeqCst)
    }

    /// Freezes this node's [`Clock::sleep`] wakeups for `duration` (simulates a VM pause / GC stall).
    pub fn pause_for(&self, duration: Duration) {
        let delta_ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let resume_at = self.world.now().0.saturating_add(delta_ns);
        self.paused_until_ns.fetch_max(resume_at, Ordering::SeqCst);
    }

    /// Clears any active simulated VM pause on this node and wakes blocked sleepers.
    pub fn clear_pause(&self) {
        self.paused_until_ns.store(0, Ordering::SeqCst);
        self.world.notify().notify_waiters();
    }

    /// Returns whether the node is currently frozen by a simulated VM pause.
    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.world.now().0 < self.paused_until_ns.load(Ordering::SeqCst)
    }

    /// Returns the underlying shared [`SimWorldClock`].
    #[must_use]
    pub fn world(&self) -> &Arc<SimWorldClock> {
        &self.world
    }
}

impl Clock for SimClock {
    fn now(&self) -> MonoTime {
        self.world.now()
    }

    fn wall(&self) -> WallTime {
        let base = self.world.wall().0;
        let offset = self.wall_offset_us.load(Ordering::SeqCst);
        let adjusted = if offset >= 0 {
            base.saturating_add(offset.unsigned_abs())
        } else {
            base.saturating_sub(offset.unsigned_abs())
        };
        WallTime(adjusted)
    }

    async fn sleep(&self, duration: Duration) {
        let delta_ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let target = self.world.now().0.saturating_add(delta_ns);
        loop {
            let notified = self.world.notify().notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let now = self.world.now().0;
            let pause_end = self.paused_until_ns.load(Ordering::SeqCst);
            if now >= target && now >= pause_end {
                break;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use strata_substrate::Clock;
    use strata_substrate::testkit::run_clock_suite;

    use super::SimWorldClock;

    #[tokio::test]
    async fn sim_clock_passes_ck1_to_ck3_and_models_skew_and_vm_pause() {
        let world = Arc::new(SimWorldClock::default());
        let clock = world.node_clock();

        // Skew wall clock without violating monotonicity of `now()`.
        let base_wall = clock.wall().0;
        clock.set_wall_offset_us(-5_000_000);
        assert_eq!(clock.wall().0, base_wall - 5_000_000);
        clock.set_wall_offset_us(2_500_000);
        assert_eq!(clock.wall().0, base_wall + 2_500_000);

        let driver = Arc::clone(&world);
        let handle = tokio::spawn(async move {
            for _ in 0..8 {
                tokio::task::yield_now().await;
                driver.advance(Duration::from_millis(5));
            }
        });
        run_clock_suite(&clock, Duration::from_millis(10))
            .await
            .expect("SimClock must satisfy CK1-CK3");
        handle.await.expect("clock driver");

        // VM pause holds sleep until pause ends even after sleep duration elapses.
        clock.pause_for(Duration::from_millis(50));
        assert!(clock.is_paused());
        let sleeper_clock = clock.clone();
        let sleep_task = tokio::spawn(async move {
            sleeper_clock.sleep(Duration::from_millis(5)).await;
            sleeper_clock.now().0
        });
        tokio::task::yield_now().await;
        world.advance(Duration::from_millis(20));
        tokio::task::yield_now().await;
        assert!(clock.is_paused());
        world.advance(Duration::from_millis(30));
        let woke_at = sleep_task.await.expect("sleep task");
        assert!(woke_at >= world.now().0);
        assert!(!clock.is_paused());
    }
}
