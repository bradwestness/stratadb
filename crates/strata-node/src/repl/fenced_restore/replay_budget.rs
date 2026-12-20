use strata_substrate::LogEntry;
use thiserror::Error;

use crate::repl::estimated_entry_wire_bytes;

use super::FencedRestoreError;

pub(crate) const MAX_FENCED_RESTORE_ENTRIES: usize = 65_536;
/// Aggregate physical slots across both passes, including terminal fences.
pub(crate) const MAX_PLANNED_RESTORE_SLOTS: u64 = 65_536;
pub(crate) const PLANNED_RESTORE_PASSES: u64 = 2;
const MAX_ESTIMATED_BYTES: usize = 64 * 1024 * 1024;

/// The replay suffix exceeds its in-memory entry or wire-byte limit.
#[derive(Debug, Error)]
#[error(
    "archive restore exceeds the in-memory budget of {MAX_FENCED_RESTORE_ENTRIES} entries or \
     {MAX_ESTIMATED_BYTES} estimated bytes"
)]
pub struct ReplayBudgetExceeded;

impl From<ReplayBudgetExceeded> for FencedRestoreError {
    fn from(_: ReplayBudgetExceeded) -> Self {
        Self::ReplayBudgetExceeded {
            max_entries: MAX_FENCED_RESTORE_ENTRIES,
            max_estimated_bytes: MAX_ESTIMATED_BYTES,
        }
    }
}

/// Tracks archive reads after both sealed passes have been reserved.
pub(super) struct CanonicalReadBudget {
    // The legacy reservation is held separately. The checkpoint reservation
    // is included here because the activation checkpoint uses this balance.
    pub(super) remaining: Option<u64>,
    legacy_recheck: u64,
    checkpoint_recheck: u64,
}

impl CanonicalReadBudget {
    pub(super) const fn new(remaining: Option<u64>) -> Self {
        Self {
            remaining,
            legacy_recheck: 0,
            checkpoint_recheck: 0,
        }
    }

    pub(super) fn legacy_allowance(&self, before_claim: bool) -> Option<u64> {
        if before_claim {
            return self.remaining.map(|slots| slots / 2);
        }
        self.remaining
            .map(|slots| self.legacy_recheck + (slots - self.checkpoint_recheck))
    }

    pub(super) fn charge_legacy(&mut self, before_claim: bool, reads: u64) {
        let Some(remaining) = self.remaining.as_mut() else {
            return;
        };
        if before_claim {
            // The activation preflight repeats the historical upload coverage check.
            self.legacy_recheck = reads;
            *remaining -= 2 * reads;
        } else {
            let reserved = reads.min(self.legacy_recheck);
            self.legacy_recheck -= reserved;
            *remaining -= reads - reserved;
        }
    }

    pub(super) fn checkpoint_allowance(&self, before_claim: bool) -> Option<u64> {
        self.remaining
            .map(|slots| if before_claim { slots / 2 } else { slots })
    }

    pub(super) fn charge_checkpoint(&mut self, before_claim: bool, reads: u64) {
        if let Some(remaining) = self.remaining.as_mut() {
            *remaining -= reads;
            // Keep the inherited pin's activation reads available during the legacy recheck.
            self.checkpoint_recheck = if before_claim { reads } else { 0 };
        }
    }
}

/// Bounds retained replay data. Suffix replay charges estimated wire bytes,
/// while historical overlap charges only its fixed-size index entries.
#[derive(Default)]
pub(crate) struct ReplayBudget {
    entries: usize,
    estimated_bytes: usize,
}

impl ReplayBudget {
    pub(crate) fn add_entry(&mut self, entry: &LogEntry) -> Result<(), ReplayBudgetExceeded> {
        self.add(estimated_entry_wire_bytes(entry))
    }

    pub(super) fn add(&mut self, bytes: usize) -> Result<(), ReplayBudgetExceeded> {
        if self.entries == MAX_FENCED_RESTORE_ENTRIES {
            return Err(ReplayBudgetExceeded);
        }
        let estimated_bytes = self.estimated_bytes.saturating_add(bytes);
        if estimated_bytes > MAX_ESTIMATED_BYTES {
            return Err(ReplayBudgetExceeded);
        }
        self.estimated_bytes = estimated_bytes;
        self.entries += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_recheck_spends_reserved_then_shared_slots_and_protects_the_checkpoint() {
        let mut budget = CanonicalReadBudget::new(Some(12));
        budget.charge_legacy(true, 2);
        budget.charge_checkpoint(true, 3);

        assert_eq!(budget.legacy_allowance(false), Some(4));
        budget.charge_legacy(false, 1);
        assert_eq!(budget.checkpoint_allowance(false), Some(5));
        assert_eq!(budget.legacy_allowance(false), Some(3));
        budget.charge_legacy(false, 3);
        assert_eq!(budget.legacy_allowance(false), Some(0));
        assert_eq!(budget.checkpoint_allowance(false), Some(3));
        budget.charge_checkpoint(false, 3);
        assert_eq!(budget.remaining, Some(0));
    }

    #[test]
    fn byte_budget_accepts_the_limit_and_rejects_the_next_byte() {
        let mut budget = ReplayBudget::default();
        budget.add(MAX_ESTIMATED_BYTES - 1).unwrap();
        assert!(matches!(budget.add(2), Err(ReplayBudgetExceeded)));
        budget.add(1).unwrap();
        assert!(matches!(budget.add(1), Err(ReplayBudgetExceeded)));
    }
}
