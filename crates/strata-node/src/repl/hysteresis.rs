//! RF-2 regrow promotion stability window and repeated-shrink flap hysteresis
//! (`specs/protocol.md` §5.5 & §10).

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use strata_substrate::MonoTime;

use super::error::ReplError;

/// Default duration a learner must stay within catch-up lag before promotion (`10 s`).
pub const DEFAULT_PROMOTION_STABILITY: Duration = Duration::from_secs(10);

/// Default sliding window over which repeated shrinks escalate promotion stability (`5 min`).
pub const DEFAULT_FLAP_BACKOFF_WINDOW: Duration = Duration::from_mins(5);

/// Backed-off stability window after a second shrink within [`DEFAULT_FLAP_BACKOFF_WINDOW`] (`30 s`).
pub const DEFAULT_FLAP_BACKOFF_STEP: Duration = Duration::from_secs(30);

/// Maximum backed-off stability window after repeated shrinks (`60 s` cap).
pub const DEFAULT_FLAP_BACKOFF_CAP: Duration = Duration::from_mins(1);

/// Bounded ring capacity for recorded shrink timestamps.
const MAX_TRACKED_SHRINKS: usize = 16;

/// Policy governing learner promotion stability and repeated-shrink flap backoff (`specs/protocol.md` §5.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegrowHysteresisConfig {
    /// Minimum duration a learner must stay continuously within catch-up lag before promotion.
    pub stability_window: Duration,
    /// Sliding monotonic window over which repeated shrinks escalate the required stability window.
    pub flap_window: Duration,
    /// Stability window used on a second shrink within `flap_window` (`30 s` default).
    pub flap_backoff_step: Duration,
    /// Maximum stability window cap under repeated shrinking (`60 s` default).
    pub flap_backoff_cap: Duration,
}

impl Default for RegrowHysteresisConfig {
    fn default() -> Self {
        Self {
            stability_window: DEFAULT_PROMOTION_STABILITY,
            flap_window: DEFAULT_FLAP_BACKOFF_WINDOW,
            flap_backoff_step: DEFAULT_FLAP_BACKOFF_STEP,
            flap_backoff_cap: DEFAULT_FLAP_BACKOFF_CAP,
        }
    }
}

impl RegrowHysteresisConfig {
    /// Disables promotion stability waits (intended for unit/protocol tests that do not test hysteresis).
    #[must_use]
    pub const fn immediate() -> Self {
        Self {
            stability_window: Duration::ZERO,
            flap_window: DEFAULT_FLAP_BACKOFF_WINDOW,
            flap_backoff_step: Duration::ZERO,
            flap_backoff_cap: Duration::ZERO,
        }
    }

    /// Validates configured backoff ordering.
    pub fn validate(&self) -> Result<(), ReplError> {
        if self.flap_backoff_step > self.flap_backoff_cap {
            return Err(ReplError::InvalidRequest(
                "flap_backoff_step must be <= flap_backoff_cap".to_owned(),
            ));
        }
        if self.stability_window > self.flap_backoff_cap && !self.flap_backoff_cap.is_zero() {
            return Err(ReplError::InvalidRequest(
                "stability_window must be <= flap_backoff_cap".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Deterministic per-partition state tracking recent shrinks and per-learner catch-up stability.
#[derive(Clone, Debug, Default)]
pub(super) struct RegrowHysteresis {
    shrink_times: VecDeque<MonoTime>,
    learner_stable_since: BTreeMap<String, MonoTime>,
}

impl RegrowHysteresis {
    /// Records an automatic or explicit shrink at monotonic timestamp `now`.
    pub(super) fn record_shrink(&mut self, now: MonoTime, flap_window: Duration) {
        self.prune_shrinks(now, flap_window);
        if self.shrink_times.len() >= MAX_TRACKED_SHRINKS {
            self.shrink_times.pop_front();
        }
        self.shrink_times.push_back(now);
        self.learner_stable_since.clear();
    }

    /// Computes the required promotion stability duration at `now` given recent shrink count:
    /// `0..=1` shrinks -> `stability_window` (`10 s`), `2` shrinks -> `flap_backoff_step` (`30 s`),
    /// `>= 3` shrinks -> `flap_backoff_cap` (`60 s`).
    pub(super) fn required_stability(
        &mut self,
        now: MonoTime,
        cfg: &RegrowHysteresisConfig,
    ) -> Duration {
        self.prune_shrinks(now, cfg.flap_window);
        match self.shrink_times.len() {
            0 | 1 => cfg.stability_window,
            2 => cfg
                .flap_backoff_step
                .max(cfg.stability_window)
                .min(cfg.flap_backoff_cap.max(cfg.stability_window)),
            _ => cfg.flap_backoff_cap.max(cfg.stability_window),
        }
    }

    /// Updates continuous stability tracking for `learner` and returns the remaining wait before
    /// automated promotion is permitted (`Duration::ZERO` when eligible).
    pub(super) fn observe_learner(
        &mut self,
        learner: &str,
        within_lag: bool,
        now: MonoTime,
        cfg: &RegrowHysteresisConfig,
    ) -> Duration {
        let required = self.required_stability(now, cfg);
        if !within_lag {
            self.learner_stable_since.remove(learner);
            return required;
        }
        let since = *self
            .learner_stable_since
            .entry(learner.to_owned())
            .or_insert(now);
        let elapsed = Duration::from_nanos(now.0.saturating_sub(since.0));
        required.saturating_sub(elapsed)
    }

    /// Clears stability tracking for a learner that was removed or promoted.
    pub(super) fn clear_learner(&mut self, learner: &str) {
        self.learner_stable_since.remove(learner);
    }

    fn prune_shrinks(&mut self, now: MonoTime, flap_window: Duration) {
        let window_ns = u64::try_from(flap_window.as_nanos()).unwrap_or(u64::MAX);
        let cutoff = now.0.saturating_sub(window_ns);
        while self.shrink_times.front().is_some_and(|ts| ts.0 < cutoff) {
            self.shrink_times.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mono_secs(secs: u64) -> MonoTime {
        MonoTime(secs.saturating_mul(1_000_000_000))
    }

    #[test]
    fn repeated_shrinks_escalate_stability_10s_30s_60s_and_decay_after_five_minutes() {
        let cfg = RegrowHysteresisConfig::default();
        let mut h = RegrowHysteresis::default();

        assert_eq!(
            h.required_stability(mono_secs(0), &cfg),
            Duration::from_secs(10)
        );

        // First shrink: baseline 10 s stability.
        h.record_shrink(mono_secs(10), cfg.flap_window);
        assert_eq!(
            h.required_stability(mono_secs(15), &cfg),
            Duration::from_secs(10)
        );

        // Second shrink within 5 min: escalates to 30 s.
        h.record_shrink(mono_secs(60), cfg.flap_window);
        assert_eq!(
            h.required_stability(mono_secs(65), &cfg),
            Duration::from_secs(30)
        );

        // Third and fourth shrinks within 5 min: caps at 60 s.
        h.record_shrink(mono_secs(120), cfg.flap_window);
        assert_eq!(
            h.required_stability(mono_secs(125), &cfg),
            Duration::from_secs(60)
        );
        h.record_shrink(mono_secs(150), cfg.flap_window);
        assert_eq!(
            h.required_stability(mono_secs(155), &cfg),
            Duration::from_secs(60)
        );

        // Once 5 min pass after all shrinks, window decays cleanly back to 10 s.
        assert_eq!(
            h.required_stability(mono_secs(150 + 301), &cfg),
            Duration::from_secs(10)
        );
    }

    #[test]
    fn lag_regression_resets_learner_stability_timer() {
        let cfg = RegrowHysteresisConfig::default();
        let mut h = RegrowHysteresis::default();

        assert_eq!(
            h.observe_learner("n2", true, mono_secs(100), &cfg),
            Duration::from_secs(10)
        );
        assert_eq!(
            h.observe_learner("n2", true, mono_secs(108), &cfg),
            Duration::from_secs(2)
        );
        // Learner falls behind lag threshold -> resets continuous stability timer.
        assert_eq!(
            h.observe_learner("n2", false, mono_secs(109), &cfg),
            Duration::from_secs(10)
        );
        assert_eq!(
            h.observe_learner("n2", true, mono_secs(110), &cfg),
            Duration::from_secs(10)
        );
        assert_eq!(
            h.observe_learner("n2", true, mono_secs(120), &cfg),
            Duration::ZERO
        );
    }
}
