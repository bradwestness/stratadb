//! Peer/store-bounded Hybrid Logical Clock (`specs/protocol.md` §3, `H1`).
//!
//! Guarantees strictly monotonic microsecond timestamps per partition while clamping
//! local wall-clock drift to within [`DEFAULT_HLC_DRIFT_BOUND_US`] (`500 ms`) of
//! observed peer and object-store reference clocks, anchored by the local monotonic
//! clock (`MonoTime`) so healthy clocks advance smoothly across degraded RF 1 or
//! peer heartbeat gaps.

use strata_substrate::MonoTime;

/// Default maximum permitted forward wall-clock drift above external references (`500 ms`).
pub const DEFAULT_HLC_DRIFT_BOUND_US: u64 = 500_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ExternalWallRef {
    wall_us: u64,
    observed_at: MonoTime,
}

/// Deterministic, peer-bounded Hybrid Logical Clock (`H1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundedHlc {
    last_hlc_us: u64,
    peer_ref: Option<ExternalWallRef>,
    drift_bound_us: u64,
    skew_clamps: u64,
}

impl Default for BoundedHlc {
    fn default() -> Self {
        Self::new(DEFAULT_HLC_DRIFT_BOUND_US)
    }
}

impl BoundedHlc {
    /// Creates a new bounded HLC with maximum forward drift `drift_bound_us`.
    #[must_use]
    pub const fn new(drift_bound_us: u64) -> Self {
        Self {
            last_hlc_us: 0,
            peer_ref: None,
            drift_bound_us,
            skew_clamps: 0,
        }
    }

    /// Returns the most recently assigned HLC timestamp in microseconds.
    #[must_use]
    pub const fn last_hlc_us(&self) -> u64 {
        self.last_hlc_us
    }

    /// Returns the raw wall-clock timestamp of the active external reference anchor, if any.
    #[must_use]
    pub const fn peer_max_wall_us(&self) -> Option<u64> {
        match self.peer_ref {
            Some(r) => Some(r.wall_us),
            None => None,
        }
    }

    /// Returns the effective external wall-clock reference projected forward to `now`
    /// using the monotonic clock (immune to wall-clock jumps).
    #[must_use]
    pub const fn effective_peer_wall_us(&self, now: MonoTime) -> Option<u64> {
        match self.peer_ref {
            Some(r) => {
                let elapsed_us = now.0.saturating_sub(r.observed_at.0) / 1_000;
                Some(r.wall_us.saturating_add(elapsed_us))
            }
            None => None,
        }
    }

    /// Returns the number of times a local wall clock exceeded the bounded external ceiling
    /// and was clamped.
    #[must_use]
    pub const fn skew_clamps(&self) -> u64 {
        self.skew_clamps
    }

    /// Records an external wall-clock sample (from peer `Heartbeat`, liveness `renewed_at_ms`,
    /// or object-store `server_time`) anchored at monotonic instant `now`.
    pub fn observe_external_wall(&mut self, wall_us: u64, now: MonoTime) {
        if wall_us == 0 {
            return;
        }
        match self.peer_ref {
            None => {
                self.peer_ref = Some(ExternalWallRef {
                    wall_us,
                    observed_at: now,
                });
            }
            Some(r) if now.0 >= r.observed_at.0 => {
                let elapsed_us = (now.0 - r.observed_at.0) / 1_000;
                let current = r.wall_us.saturating_add(elapsed_us);
                if wall_us >= current {
                    self.peer_ref = Some(ExternalWallRef {
                        wall_us,
                        observed_at: now,
                    });
                }
            }
            Some(r) => {
                // Out-of-order monotonic observation: project the older sample forward to
                // `r.observed_at` so the anchor timestamp never regresses or inflates projections.
                let delta_us = (r.observed_at.0 - now.0) / 1_000;
                let projected = wall_us.saturating_add(delta_us);
                if projected >= r.wall_us {
                    self.peer_ref = Some(ExternalWallRef {
                        wall_us: projected,
                        observed_at: r.observed_at,
                    });
                }
            }
        }
    }

    /// Advances the local HLC floor past a committed log entry's HLC timestamp (during replay
    /// or failover recovery so successor epochs never regress timestamps).
    pub fn observe_committed_hlc(&mut self, hlc_us: u64) {
        if hlc_us > self.last_hlc_us {
            self.last_hlc_us = hlc_us;
        }
    }

    /// Computes the next strictly monotonic, drift-bounded HLC timestamp without mutating
    /// clock state or incrementing `skew_clamps`.
    #[must_use]
    pub fn peek(&self, local_wall_us: u64, now: MonoTime) -> u64 {
        self.compute_next(local_wall_us, now).0
    }

    /// Returns `local_wall_us` clamped to at most `drift_bound_us` ahead of the active
    /// external reference without incrementing `last_hlc_us` (used for TTL read hiding).
    #[must_use]
    pub const fn bounded_wall_us(&self, local_wall_us: u64, now: MonoTime) -> u64 {
        match self.effective_peer_wall_us(now) {
            Some(peer_wall) => {
                let ceiling = peer_wall.saturating_add(self.drift_bound_us);
                if local_wall_us > ceiling {
                    ceiling
                } else {
                    local_wall_us
                }
            }
            None => local_wall_us,
        }
    }

    /// Assigns the next strictly monotonic, drift-bounded HLC timestamp in microseconds.
    pub fn tick(&mut self, local_wall_us: u64, now: MonoTime) -> u64 {
        let (next, clamped) = self.compute_next(local_wall_us, now);
        if clamped {
            self.skew_clamps = self.skew_clamps.saturating_add(1);
        }
        self.last_hlc_us = next;
        next
    }

    fn compute_next(&self, local_wall_us: u64, now: MonoTime) -> (u64, bool) {
        let (bounded_wall, clamped) = match self.effective_peer_wall_us(now) {
            Some(peer_wall) => {
                let ceiling = peer_wall.saturating_add(self.drift_bound_us);
                if local_wall_us > ceiling {
                    (ceiling, true)
                } else {
                    (local_wall_us, false)
                }
            }
            None => (local_wall_us, false),
        };
        let next = self.last_hlc_us.saturating_add(1).max(bounded_wall);
        (next, clamped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hlc_stays_monotonic_across_backward_wall_jumps() {
        let mut hlc = BoundedHlc::default();
        let t1 = hlc.tick(10_000_000, MonoTime(0));
        assert_eq!(t1, 10_000_000);
        // Wall clock jumps backward by 60 s -> HLC increments strictly by 1 us.
        let t2 = hlc.tick(1_000_000, MonoTime(1_000_000));
        assert_eq!(t2, 10_000_001);
        let t3 = hlc.tick(1_000_000, MonoTime(2_000_000));
        assert_eq!(t3, 10_000_002);
        assert_eq!(hlc.skew_clamps(), 0);
    }

    #[test]
    fn hlc_clamps_forward_skew_to_500ms_above_peer_reference() {
        let mut hlc = BoundedHlc::default();
        let peer_wall = 1_700_000_000_000_000_u64;
        let t0_mono = MonoTime(1_000_000_000);
        hlc.observe_external_wall(peer_wall, t0_mono);

        // Local wall clock jumps +60 s ahead of peers -> clamped to peer_wall + 500 ms.
        let skewed_local = peer_wall + 60_000_000;
        let t1 = hlc.tick(skewed_local, t0_mono);
        assert_eq!(t1, peer_wall + DEFAULT_HLC_DRIFT_BOUND_US);
        assert_eq!(hlc.skew_clamps(), 1);

        // Subsequent ticks at the same monotonic instant stay strictly monotonic while still skewed.
        let t2 = hlc.tick(skewed_local + 1_000, t0_mono);
        assert_eq!(t2, t1 + 1);
        assert_eq!(hlc.skew_clamps(), 2);

        // 10 s later without new peer samples, +60 s skew remains clamped to 500 ms above real time.
        let later_mono = MonoTime(t0_mono.0 + 10_000_000_000);
        let t3 = hlc.tick(skewed_local + 10_000_000, later_mono);
        assert_eq!(t3, peer_wall + 10_000_000 + DEFAULT_HLC_DRIFT_BOUND_US);
        assert_eq!(hlc.skew_clamps(), 3);
    }

    #[test]
    fn healthy_clock_advances_smoothly_across_degraded_rf1_and_sample_gaps() {
        let mut hlc = BoundedHlc::default();
        let peer_wall = 1_700_000_000_000_000_u64;
        let t0_mono = MonoTime(5_000_000_000);
        hlc.observe_external_wall(peer_wall, t0_mono);

        // 1 hour later with no peer heartbeats (degraded RF 1): healthy local wall clock advances
        // by 1 hour alongside MonoTime and must NOT be clamped.
        let one_hour_us = 3_600_000_000_u64;
        let t1_mono = MonoTime(t0_mono.0 + one_hour_us * 1_000);
        let healthy_local = peer_wall + one_hour_us;
        assert_eq!(hlc.peek(healthy_local, t1_mono), healthy_local);
        assert_eq!(hlc.tick(healthy_local, t1_mono), healthy_local);
        assert_eq!(hlc.skew_clamps(), 0);
    }

    #[test]
    fn hlc_replay_continuity_prevents_post_failover_regression() {
        let mut hlc = BoundedHlc::default();
        hlc.observe_committed_hlc(50_000_000);
        assert_eq!(hlc.tick(40_000_000, MonoTime(0)), 50_000_001);
    }

    #[test]
    fn out_of_order_external_wall_observation_does_not_inflate_projection() {
        let mut hlc = BoundedHlc::default();
        let t10 = MonoTime(10_000_000_000);
        let t5 = MonoTime(5_000_000_000);
        let wall_at_t10 = 1_700_000_010_000_000_u64;
        hlc.observe_external_wall(wall_at_t10, t10);

        // An older sample captured 5 s earlier that was slightly behind real time must not overwrite.
        hlc.observe_external_wall(wall_at_t10 - 5_500_000, t5);
        assert_eq!(hlc.effective_peer_wall_us(t10), Some(wall_at_t10));

        // An older sample captured 5 s earlier that was +200 ms ahead projects cleanly to t10
        // without regressing `observed_at` to t5 (which would double-count 5 s).
        hlc.observe_external_wall(wall_at_t10 - 4_800_000, t5);
        assert_eq!(hlc.effective_peer_wall_us(t10), Some(wall_at_t10 + 200_000));
    }
}
