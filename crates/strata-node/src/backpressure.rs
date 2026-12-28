//! Graduated per-partition write admission backpressure (`I12`, `docs/operations.md` §2).
//!
//! Evaluates the five canonical backpressure signals against configured soft/hard bounds
//! and computes smooth `RetryAfter` hints without ambient wall clocks or floating-point drift.

use std::time::Duration;

use thiserror::Error;

/// Default soft threshold for archive upload lag (`2 s`).
pub const DEFAULT_UPLOAD_LAG_SOFT: Duration = Duration::from_secs(2);
/// Default hard threshold for archive upload lag (`10 s`).
pub const DEFAULT_UPLOAD_LAG_HARD: Duration = Duration::from_secs(10);

/// Default soft threshold for memtable fold age (`5 min` flush cadence + `60 s` = `6 min`).
pub const DEFAULT_FOLD_LAG_SOFT: Duration = Duration::from_mins(6);
/// Default hard threshold for memtable fold age (`5 min` flush cadence + `10 min` = `15 min`).
pub const DEFAULT_FOLD_LAG_HARD: Duration = Duration::from_mins(15);

/// Default soft threshold for replica acknowledgement lag (`1 s`).
pub const DEFAULT_REPLICA_LAG_SOFT: Duration = Duration::from_secs(1);
/// Default hard threshold for replica acknowledgement lag (`10 s`).
pub const DEFAULT_REPLICA_LAG_HARD: Duration = Duration::from_secs(10);

/// Default memtable memory budget (`512 MiB`).
pub const DEFAULT_MEMTABLE_BUDGET_BYTES: u64 = 512 * 1024 * 1024;
/// Default unuploaded/retained local journal disk budget (`4 GiB`).
pub const DEFAULT_LOCAL_DISK_BUDGET_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Default soft utilization percentage (`50%`) for memory and local journal disk.
pub const DEFAULT_RESOURCE_SOFT_PCT: u8 = 50;
/// Default hard utilization percentage (`80%`) for memory and local journal disk.
pub const DEFAULT_RESOURCE_HARD_PCT: u8 = 80;

/// Minimum graduated throttle delay when entering the soft zone (`10 ms`).
pub const DEFAULT_MIN_THROTTLE_DELAY_MS: u64 = 10;
/// Maximum graduated throttle delay approaching the hard threshold (`500 ms`).
pub const DEFAULT_MAX_THROTTLE_DELAY_MS: u64 = 500;
/// Suggested retry delay when a signal reaches or exceeds its hard threshold (`1000 ms`).
pub const DEFAULT_HARD_REJECT_DELAY_MS: u64 = 1_000;

/// Canonical backpressure signal mapped directly to `strata.v1.BackpressureSignal`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BackpressureSignal {
    UploadLag,
    FoldLag,
    ReplicaLag,
    MemtableMemory,
    LocalDisk,
}

/// Invalid [`BackpressureConfig`] threshold or budget.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BackpressureConfigError {
    #[error("invalid backpressure configuration: {0}")]
    Invalid(&'static str),
}

/// Per-node / per-partition graduated backpressure thresholds (`docs/operations.md` §2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackpressureConfig {
    pub upload_lag_soft: Duration,
    pub upload_lag_hard: Duration,
    pub fold_lag_soft: Duration,
    pub fold_lag_hard: Duration,
    pub replica_lag_soft: Duration,
    pub replica_lag_hard: Duration,
    pub memtable_budget_bytes: u64,
    pub memtable_soft_pct: u8,
    pub memtable_hard_pct: u8,
    pub local_disk_budget_bytes: u64,
    pub local_disk_soft_pct: u8,
    pub local_disk_hard_pct: u8,
    pub min_throttle_delay_ms: u64,
    pub max_throttle_delay_ms: u64,
    pub hard_reject_delay_ms: u64,
}

impl Default for BackpressureConfig {
    fn default() -> Self {
        Self {
            upload_lag_soft: DEFAULT_UPLOAD_LAG_SOFT,
            upload_lag_hard: DEFAULT_UPLOAD_LAG_HARD,
            fold_lag_soft: DEFAULT_FOLD_LAG_SOFT,
            fold_lag_hard: DEFAULT_FOLD_LAG_HARD,
            replica_lag_soft: DEFAULT_REPLICA_LAG_SOFT,
            replica_lag_hard: DEFAULT_REPLICA_LAG_HARD,
            memtable_budget_bytes: DEFAULT_MEMTABLE_BUDGET_BYTES,
            memtable_soft_pct: DEFAULT_RESOURCE_SOFT_PCT,
            memtable_hard_pct: DEFAULT_RESOURCE_HARD_PCT,
            local_disk_budget_bytes: DEFAULT_LOCAL_DISK_BUDGET_BYTES,
            local_disk_soft_pct: DEFAULT_RESOURCE_SOFT_PCT,
            local_disk_hard_pct: DEFAULT_RESOURCE_HARD_PCT,
            min_throttle_delay_ms: DEFAULT_MIN_THROTTLE_DELAY_MS,
            max_throttle_delay_ms: DEFAULT_MAX_THROTTLE_DELAY_MS,
            hard_reject_delay_ms: DEFAULT_HARD_REJECT_DELAY_MS,
        }
    }
}

impl BackpressureConfig {
    /// Validates threshold ordering and nonzero budgets.
    pub fn validate(&self) -> Result<(), BackpressureConfigError> {
        validate_duration_pair(self.upload_lag_soft, self.upload_lag_hard, "upload lag")?;
        validate_duration_pair(self.fold_lag_soft, self.fold_lag_hard, "fold lag")?;
        validate_duration_pair(self.replica_lag_soft, self.replica_lag_hard, "replica lag")?;
        validate_resource_budget(
            self.memtable_budget_bytes,
            self.memtable_soft_pct,
            self.memtable_hard_pct,
            "memtable memory",
        )?;
        validate_resource_budget(
            self.local_disk_budget_bytes,
            self.local_disk_soft_pct,
            self.local_disk_hard_pct,
            "local disk",
        )?;
        if self.min_throttle_delay_ms == 0
            || self.min_throttle_delay_ms > self.max_throttle_delay_ms
            || self.max_throttle_delay_ms > self.hard_reject_delay_ms
        {
            return Err(BackpressureConfigError::Invalid(
                "retry delays must satisfy 0 < min_throttle <= max_throttle <= hard_reject",
            ));
        }
        Ok(())
    }

    /// Computes the hard byte cap for memtable memory (`budget * hard_pct / 100`).
    #[must_use]
    pub const fn memtable_hard_bytes(&self) -> u64 {
        pct_of(self.memtable_budget_bytes, self.memtable_hard_pct)
    }

    /// Computes the hard byte cap for retained local journal disk (`budget * hard_pct / 100`).
    #[must_use]
    pub const fn local_disk_hard_bytes(&self) -> u64 {
        pct_of(self.local_disk_budget_bytes, self.local_disk_hard_pct)
    }
}

/// Point-in-time backpressure measurements supplied to [`BackpressureEvaluator::evaluate`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackpressureSignals {
    pub upload_lag: Duration,
    pub fold_age: Duration,
    pub replica_lag: Duration,
    pub memtable_bytes: u64,
    pub retained_journal_bytes: u64,
}

/// Admission control decision for an incoming partition mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackpressureDecision {
    /// All signals are below soft thresholds; admit immediately.
    Allow,
    /// One or more signals entered the soft zone; shed/throttle with graduated `RetryAfter`.
    Throttle {
        delay_ms: u64,
        signal: BackpressureSignal,
    },
    /// At least one signal reached or exceeded its hard ceiling; reject with `RetryAfter`.
    Reject {
        delay_ms: u64,
        signal: BackpressureSignal,
    },
}

impl BackpressureDecision {
    /// Returns `(delay_ms, signal)` if admission was throttled or rejected.
    #[must_use]
    pub const fn retry_after(self) -> Option<(u64, BackpressureSignal)> {
        match self {
            Self::Allow => None,
            Self::Throttle { delay_ms, signal } | Self::Reject { delay_ms, signal } => {
                Some((delay_ms, signal))
            }
        }
    }
}

/// Deterministic evaluator mapping [`BackpressureSignals`] to [`BackpressureDecision`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackpressureEvaluator {
    config: BackpressureConfig,
}

impl BackpressureEvaluator {
    /// Validates `config` and constructs a new evaluator.
    pub fn new(config: BackpressureConfig) -> Result<Self, BackpressureConfigError> {
        config.validate()?;
        Ok(Self { config })
    }

    /// Returns the active [`BackpressureConfig`].
    #[must_use]
    pub const fn config(&self) -> &BackpressureConfig {
        &self.config
    }

    /// Evaluates all five signals and returns the highest-severity admission decision.
    #[must_use]
    pub fn evaluate(&self, signals: &BackpressureSignals) -> BackpressureDecision {
        let cfg = &self.config;
        let checks = [
            (
                BackpressureSignal::UploadLag,
                duration_ms(signals.upload_lag),
                duration_ms(cfg.upload_lag_soft),
                duration_ms(cfg.upload_lag_hard),
            ),
            (
                BackpressureSignal::FoldLag,
                duration_ms(signals.fold_age),
                duration_ms(cfg.fold_lag_soft),
                duration_ms(cfg.fold_lag_hard),
            ),
            (
                BackpressureSignal::ReplicaLag,
                duration_ms(signals.replica_lag),
                duration_ms(cfg.replica_lag_soft),
                duration_ms(cfg.replica_lag_hard),
            ),
            (
                BackpressureSignal::MemtableMemory,
                u128::from(signals.memtable_bytes),
                u128::from(pct_of(cfg.memtable_budget_bytes, cfg.memtable_soft_pct)),
                u128::from(cfg.memtable_hard_bytes()),
            ),
            (
                BackpressureSignal::LocalDisk,
                u128::from(signals.retained_journal_bytes),
                u128::from(pct_of(cfg.local_disk_budget_bytes, cfg.local_disk_soft_pct)),
                u128::from(cfg.local_disk_hard_bytes()),
            ),
        ];

        let mut worst_hard: Option<(u128, BackpressureSignal)> = None;
        let mut worst_soft: Option<(u64, BackpressureSignal)> = None;

        for (signal, value, soft, hard) in checks {
            if value >= hard {
                let ratio_bps = value.saturating_mul(10_000) / hard.max(1);
                if worst_hard.is_none_or(|(best, _)| ratio_bps > best) {
                    worst_hard = Some((ratio_bps, signal));
                }
            } else if value >= soft {
                let delay = interpolate_delay(
                    value,
                    soft,
                    hard,
                    cfg.min_throttle_delay_ms,
                    cfg.max_throttle_delay_ms,
                );
                if worst_soft.is_none_or(|(best, _)| delay > best) {
                    worst_soft = Some((delay, signal));
                }
            }
        }

        if let Some((_, signal)) = worst_hard {
            return BackpressureDecision::Reject {
                delay_ms: cfg.hard_reject_delay_ms,
                signal,
            };
        }
        if let Some((delay_ms, signal)) = worst_soft {
            return BackpressureDecision::Throttle { delay_ms, signal };
        }
        BackpressureDecision::Allow
    }
}

fn validate_duration_pair(
    soft: Duration,
    hard: Duration,
    _name: &'static str,
) -> Result<(), BackpressureConfigError> {
    if soft.is_zero() || soft >= hard {
        return Err(BackpressureConfigError::Invalid(
            "duration thresholds must satisfy 0 < soft < hard",
        ));
    }
    Ok(())
}

fn validate_resource_budget(
    budget: u64,
    soft_pct: u8,
    hard_pct: u8,
    _name: &'static str,
) -> Result<(), BackpressureConfigError> {
    if budget == 0 || soft_pct == 0 || soft_pct >= hard_pct || hard_pct > 100 {
        return Err(BackpressureConfigError::Invalid(
            "resource budget must be > 0 and percentages must satisfy 0 < soft < hard <= 100",
        ));
    }
    Ok(())
}

const fn pct_of(total: u64, pct: u8) -> u64 {
    let p = pct as u64;
    (total / 100)
        .saturating_mul(p)
        .saturating_add(((total % 100) * p) / 100)
}

fn duration_ms(d: Duration) -> u128 {
    d.as_millis()
}

fn interpolate_delay(value: u128, soft: u128, hard: u128, min_ms: u64, max_ms: u64) -> u64 {
    let span = hard.saturating_sub(soft).max(1);
    let progress = value.saturating_sub(soft).min(span);
    let delay_span = u128::from(max_ms.saturating_sub(min_ms));
    let scaled = (progress.saturating_mul(delay_span)) / span;
    min_ms.saturating_add(u64::try_from(scaled).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluates_all_five_signals_with_smooth_graduated_delays() {
        let eval = BackpressureEvaluator::new(BackpressureConfig::default()).unwrap();
        assert_eq!(
            eval.evaluate(&BackpressureSignals::default()),
            BackpressureDecision::Allow
        );

        // Upload lag: 2 s soft -> 6 s midpoint -> 10 s hard.
        let soft = eval.evaluate(&BackpressureSignals {
            upload_lag: Duration::from_secs(2),
            ..Default::default()
        });
        assert_eq!(
            soft,
            BackpressureDecision::Throttle {
                delay_ms: DEFAULT_MIN_THROTTLE_DELAY_MS,
                signal: BackpressureSignal::UploadLag,
            }
        );
        let mid = eval.evaluate(&BackpressureSignals {
            upload_lag: Duration::from_secs(6),
            ..Default::default()
        });
        assert_eq!(
            mid,
            BackpressureDecision::Throttle {
                delay_ms: 255,
                signal: BackpressureSignal::UploadLag,
            }
        );
        let hard = eval.evaluate(&BackpressureSignals {
            upload_lag: Duration::from_secs(10),
            ..Default::default()
        });
        assert_eq!(
            hard,
            BackpressureDecision::Reject {
                delay_ms: DEFAULT_HARD_REJECT_DELAY_MS,
                signal: BackpressureSignal::UploadLag,
            }
        );

        // Fold lag: 360 s soft / 900 s hard.
        assert_eq!(
            eval.evaluate(&BackpressureSignals {
                fold_age: Duration::from_mins(15),
                ..Default::default()
            }),
            BackpressureDecision::Reject {
                delay_ms: DEFAULT_HARD_REJECT_DELAY_MS,
                signal: BackpressureSignal::FoldLag,
            }
        );

        // Replica lag: 1 s soft / 10 s hard.
        assert!(matches!(
            eval.evaluate(&BackpressureSignals {
                replica_lag: Duration::from_secs(5),
                ..Default::default()
            }),
            BackpressureDecision::Throttle {
                signal: BackpressureSignal::ReplicaLag,
                ..
            }
        ));

        // Memtable memory 50% / 80% and Local disk 50% / 80%.
        let cfg = *eval.config();
        assert_eq!(
            eval.evaluate(&BackpressureSignals {
                memtable_bytes: cfg.memtable_hard_bytes(),
                ..Default::default()
            }),
            BackpressureDecision::Reject {
                delay_ms: DEFAULT_HARD_REJECT_DELAY_MS,
                signal: BackpressureSignal::MemtableMemory,
            }
        );
        assert_eq!(
            eval.evaluate(&BackpressureSignals {
                retained_journal_bytes: cfg.local_disk_hard_bytes(),
                ..Default::default()
            }),
            BackpressureDecision::Reject {
                delay_ms: DEFAULT_HARD_REJECT_DELAY_MS,
                signal: BackpressureSignal::LocalDisk,
            }
        );
    }

    #[test]
    fn hard_reject_preempts_soft_throttle_and_picks_worst_overload() {
        let eval = BackpressureEvaluator::new(BackpressureConfig::default()).unwrap();
        let cfg = *eval.config();
        let decision = eval.evaluate(&BackpressureSignals {
            upload_lag: Duration::from_secs(8),
            memtable_bytes: cfg.memtable_hard_bytes() + 1024,
            ..Default::default()
        });
        assert_eq!(
            decision,
            BackpressureDecision::Reject {
                delay_ms: DEFAULT_HARD_REJECT_DELAY_MS,
                signal: BackpressureSignal::MemtableMemory,
            }
        );
    }
}
