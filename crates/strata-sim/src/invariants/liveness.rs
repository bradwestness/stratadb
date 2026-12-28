//! Liveness (`L1`–`L2`), live tier-profile migration (`R1`), and bounded HLC (`H1`)
//! invariant checkers for `strata-sim`.

use strata_substrate::Epoch;

use super::{InvariantId, InvariantViolation};

/// Offline/online checker for liveness invariants `L1` (failover recovery), `L2` (RF-2 regrow),
/// `R1` (live profile switch safety), and `H1` (bounded HLC drift).
#[derive(Clone, Debug, Default)]
pub struct LivenessOracle;

impl LivenessOracle {
    /// Checks `L1`: after `fault_healed_at_ms`, a writer must commit a new entry within `budget_ms`.
    pub fn check_writer_recovery(
        fault_healed_at_ms: u64,
        first_commit_at_ms: Option<u64>,
        budget_ms: u64,
    ) -> Result<(), InvariantViolation> {
        let Some(commit_ms) = first_commit_at_ms else {
            return Err(InvariantViolation::new(
                InvariantId::L1,
                format!(
                    "partition failed to recover a writer within {budget_ms}ms after t={fault_healed_at_ms}ms"
                ),
            ));
        };
        let elapsed = commit_ms.saturating_sub(fault_healed_at_ms);
        if elapsed > budget_ms {
            return Err(InvariantViolation::new(
                InvariantId::L1,
                format!("writer recovery took {elapsed}ms, exceeding budget {budget_ms}ms"),
            )
            .with_ctx("elapsed_ms", elapsed.to_string())
            .with_ctx("budget_ms", budget_ms.to_string()));
        }
        Ok(())
    }

    /// Checks `L2`: after `zone_healed_at_ms`, a degraded RF-1 partition must regrow to RF 2 within `budget_ms`.
    pub fn check_rf2_regrow(
        zone_healed_at_ms: u64,
        regrown_at_ms: Option<u64>,
        budget_ms: u64,
    ) -> Result<(), InvariantViolation> {
        let Some(regrow_ms) = regrown_at_ms else {
            return Err(InvariantViolation::new(
                InvariantId::L2,
                format!(
                    "degraded partition failed to regrow to RF 2 within {budget_ms}ms after zone heal at t={zone_healed_at_ms}ms"
                ),
            ));
        };
        let elapsed = regrow_ms.saturating_sub(zone_healed_at_ms);
        if elapsed > budget_ms {
            return Err(InvariantViolation::new(
                InvariantId::L2,
                format!("RF-2 regrow took {elapsed}ms, exceeding budget {budget_ms}ms"),
            )
            .with_ctx("elapsed_ms", elapsed.to_string())
            .with_ctx("budget_ms", budget_ms.to_string()));
        }
        Ok(())
    }

    /// Checks `R1`: live tier-profile migration preserves `partition_id` and bumps `epoch` monotonically.
    pub fn check_profile_switch_r1(
        before_partition_id: &str,
        after_partition_id: &str,
        before_epoch: Epoch,
        after_epoch: Epoch,
        docs_preserved: bool,
    ) -> Result<(), InvariantViolation> {
        if before_partition_id != after_partition_id {
            return Err(InvariantViolation::new(
                InvariantId::R1,
                format!(
                    "profile switch changed partition_id from {before_partition_id:?} to {after_partition_id:?}"
                ),
            ));
        }
        if after_epoch <= before_epoch {
            return Err(InvariantViolation::new(
                InvariantId::R1,
                format!(
                    "profile switch did not strictly advance epoch ({} -> {})",
                    before_epoch.0, after_epoch.0
                ),
            ));
        }
        if !docs_preserved {
            return Err(InvariantViolation::new(
                InvariantId::R1,
                "profile switch lost or mutated committed documents across ProfileSeal",
            ));
        }
        Ok(())
    }

    /// Checks `H1`: HLC timestamp is strictly greater than `prev_hlc_us` and stays within
    /// `reference_wall_us + drift_bound_us` unless forced by prior monotonicity floor.
    pub fn check_hlc_drift_h1(
        prev_hlc_us: u64,
        assigned_hlc_us: u64,
        reference_wall_us: u64,
        drift_bound_us: u64,
    ) -> Result<(), InvariantViolation> {
        if assigned_hlc_us <= prev_hlc_us {
            return Err(InvariantViolation::new(
                InvariantId::H1,
                format!("HLC regressed or stalled: {prev_hlc_us} -> {assigned_hlc_us}"),
            ));
        }
        let max_allowed = prev_hlc_us
            .saturating_add(1)
            .max(reference_wall_us.saturating_add(drift_bound_us));
        if assigned_hlc_us > max_allowed {
            return Err(InvariantViolation::new(
                InvariantId::H1,
                format!(
                    "HLC {assigned_hlc_us} exceeded bounded drift ceiling {max_allowed} (ref={reference_wall_us}, bound={drift_bound_us})"
                ),
            ));
        }
        Ok(())
    }
}
