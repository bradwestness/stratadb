use super::FencedRestoreError;

pub(crate) const MAX_FENCED_RESTORE_ENTRIES: usize = 65_536;
/// Aggregate physical slots across both passes, including terminal fences.
pub(crate) const MAX_PLANNED_RESTORE_SLOTS: u64 = 65_536;
pub(crate) const PLANNED_RESTORE_PASSES: u64 = 2;
const MAX_ESTIMATED_BYTES: usize = 64 * 1024 * 1024;

/// Bounds payloads and index entries retained by the replica and journal
/// across all streams. The wire estimate includes payload expansion and
/// per-entry overhead. Existing entries at or before the anchor are excluded.
#[derive(Default)]
pub(super) struct ReplayBudget {
    entries: usize,
    estimated_bytes: usize,
}

impl ReplayBudget {
    pub(super) fn add(&mut self, bytes: usize) -> Result<(), FencedRestoreError> {
        let estimated_bytes = self.estimated_bytes.saturating_add(bytes);
        if self.entries == MAX_FENCED_RESTORE_ENTRIES || estimated_bytes > MAX_ESTIMATED_BYTES {
            return Err(FencedRestoreError::ReplayBudgetExceeded {
                max_entries: MAX_FENCED_RESTORE_ENTRIES,
                max_estimated_bytes: MAX_ESTIMATED_BYTES,
            });
        }
        self.entries += 1;
        self.estimated_bytes = estimated_bytes;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_budget_accepts_the_limit_and_rejects_the_next_byte() {
        let mut budget = ReplayBudget::default();
        budget.add(MAX_ESTIMATED_BYTES - 1).unwrap();
        assert!(matches!(
            budget.add(2),
            Err(FencedRestoreError::ReplayBudgetExceeded { .. })
        ));
        budget.add(1).unwrap();
        assert!(matches!(
            budget.add(1),
            Err(FencedRestoreError::ReplayBudgetExceeded { .. })
        ));
    }
}
