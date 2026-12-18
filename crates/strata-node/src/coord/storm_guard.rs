//! Monotonic-clock storm guard halting automated failovers during object-store
//! outages or rapid failover loops (`docs/design.md`).

use std::collections::VecDeque;
use std::time::Duration;

use strata_substrate::{MonoTime, StoreError};

use super::error::CoordError;

pub(crate) const fn is_coord_outage(err: &CoordError) -> bool {
    match err {
        CoordError::Store(err) => is_store_outage(err),
        CoordError::AmbiguousWrite(_) => true,
        _ => false,
    }
}

pub(crate) const fn is_store_outage(err: &StoreError) -> bool {
    matches!(
        err,
        StoreError::Unavailable(_) | StoreError::Indeterminate(_)
    )
}

/// Configuration for [`StormGuard`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StormGuardConfig {
    /// Consecutive object-store errors that trip the outage circuit breaker.
    pub failure_threshold: u32,
    /// Cooldown duration after the breaker opens before automated takeovers resume.
    pub cooldown: Duration,
    /// Maximum automated takeover attempts permitted inside one sliding `window`.
    pub max_takeovers_per_window: u32,
    /// Sliding rate-limit window for automated takeovers.
    pub window: Duration,
}

impl Default for StormGuardConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 3,
            cooldown: Duration::from_secs(15),
            max_takeovers_per_window: 4,
            window: Duration::from_secs(60),
        }
    }
}

/// Circuit breaker and rate limiter protecting clusters from failover storms during
/// object-store outages (`osdown` profile) or flapping partitions.
#[derive(Clone, Debug)]
pub struct StormGuard {
    failure_threshold: u32,
    cooldown_ns: u64,
    max_takeovers_per_window: usize,
    window_ns: u64,
    consecutive_store_failures: u32,
    open_until: Option<MonoTime>,
    recent_takeovers: VecDeque<MonoTime>,
}

impl Default for StormGuard {
    fn default() -> Self {
        Self::new(StormGuardConfig::default())
    }
}

impl StormGuard {
    /// Constructs a new [`StormGuard`] from `config`.
    #[must_use]
    pub fn new(config: StormGuardConfig) -> Self {
        Self {
            failure_threshold: config.failure_threshold.max(1),
            cooldown_ns: u64::try_from(config.cooldown.as_nanos()).unwrap_or(u64::MAX),
            max_takeovers_per_window: usize::try_from(config.max_takeovers_per_window.max(1))
                .unwrap_or(1),
            window_ns: u64::try_from(config.window.as_nanos()).unwrap_or(u64::MAX),
            consecutive_store_failures: 0,
            open_until: None,
            recent_takeovers: VecDeque::new(),
        }
    }

    /// Records a healthy object-store round-trip at `now`.
    pub fn record_store_success(&mut self, now: MonoTime) {
        self.consecutive_store_failures = 0;
        if let Some(until) = self.open_until
            && now >= until
        {
            self.open_until = None;
        }
    }

    /// Records a transient/outage object-store failure at `now`, tripping the breaker once
    /// `failure_threshold` consecutive failures are observed.
    pub fn record_store_failure(&mut self, now: MonoTime) {
        self.consecutive_store_failures = self.consecutive_store_failures.saturating_add(1);
        if self.consecutive_store_failures >= self.failure_threshold {
            let until = MonoTime(now.0.saturating_add(self.cooldown_ns));
            self.open_until = Some(self.open_until.map_or(until, |prev| prev.max(until)));
        }
    }

    /// Checks whether an automated takeover attempt is permitted at monotonic time `now`.
    pub fn check_allowed(&mut self, now: MonoTime) -> Result<(), CoordError> {
        self.evict_old_takeovers(now);

        if let Some(until) = self.open_until {
            if now < until {
                let cooldown_remaining_ms = until.0.saturating_sub(now.0).div_ceil(1_000_000);
                return Err(CoordError::StormGuardOpen {
                    consecutive_failures: self.consecutive_store_failures,
                    cooldown_remaining_ms,
                });
            }
            self.open_until = None;
        }

        if self.recent_takeovers.len() >= self.max_takeovers_per_window {
            let until = MonoTime(now.0.saturating_add(self.cooldown_ns));
            self.open_until = Some(until);
            return Err(CoordError::StormGuardOpen {
                consecutive_failures: self.consecutive_store_failures,
                cooldown_remaining_ms: self.cooldown_ns.div_ceil(1_000_000),
            });
        }
        Ok(())
    }

    /// Records that this node executed a mutating takeover attempt (archive fence / head CAS)
    /// at monotonic time `now`.
    pub fn record_takeover_attempt(&mut self, now: MonoTime) {
        self.evict_old_takeovers(now);
        self.recent_takeovers.push_back(now);
    }

    /// Returns `true` when the breaker is currently open at monotonic time `now`.
    #[must_use]
    pub fn is_open(&self, now: MonoTime) -> bool {
        self.open_until.is_some_and(|until| now < until)
    }

    /// Returns the number of consecutive object-store failures currently counted.
    #[must_use]
    pub const fn consecutive_failures(&self) -> u32 {
        self.consecutive_store_failures
    }

    fn evict_old_takeovers(&mut self, now: MonoTime) {
        while let Some(&front) = self.recent_takeovers.front() {
            if now.0.saturating_sub(front.0) >= self.window_ns {
                self.recent_takeovers.pop_front();
            } else {
                break;
            }
        }
    }
}
