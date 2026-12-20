//! Writer-ordered revalidation and durable cut publication.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_substrate::{LogError, LogPosition};

use super::super::super::node::PreparedTrim;
use super::super::state::poisoned;
use super::{
    JournalBases, JournalTrimGuard, MAX_BASE_PARTITIONS, PartitionWriter, ScanCheck,
    SealedFoldTarget,
};

impl PartitionWriter {
    pub(super) fn finish_sealed_fold_target(
        &mut self,
        slot: u64,
        target: Option<SealedFoldTarget>,
        check: &ScanCheck<'_>,
    ) -> Result<Option<SealedFoldTarget>, LogError> {
        if let Some(SealedFoldTarget::Ready(point)) = target {
            self.journal.verify_trim_segments(check)?;
            let published = self.published.read().map_err(|_| poisoned())?;
            let state = published.partition(slot)?;
            if point.position <= state.base.position
                || state.point_at(point.position) != Some(point)
            {
                return Ok(None);
            }
        }
        Ok(target)
    }

    pub(super) fn finish_fold_targets(
        &mut self,
        bases: Option<JournalBases>,
        check: &ScanCheck<'_>,
    ) -> Result<Option<JournalBases>, LogError> {
        if bases.is_some() {
            self.journal.verify_trim_segments(check)?;
        }
        Ok(bases)
    }

    pub(super) fn check_trim_health(&self) -> Result<(), LogError> {
        self.published
            .read()
            .map_err(|_| poisoned())?
            .check_healthy()
    }

    pub(super) fn reclaim_trim(
        &mut self,
        prepared: Option<PreparedTrim>,
        guard: Option<&JournalTrimGuard>,
        check: &ScanCheck<'_>,
    ) -> Result<Option<NonZeroU64>, LogError> {
        self.validate_attached_promises(check)?;
        let Some(prepared) = prepared else {
            return Ok(None);
        };
        if let Some(guard) = guard
            && !self.confirms_trim_guard(guard, &prepared)?
        {
            return Ok(None);
        }
        self.mark_replay_changes(prepared.uses_cut.iter().copied())?;
        let result = self
            .journal
            .commit_live_cut(&prepared, check)
            .and_then(|sequence| {
                self.publish_cut(prepared.plan.bases(), &prepared.uses_cut)?;
                Ok(Some(sequence))
            });
        if let Err(error) = &result {
            if matches!(error, LogError::Corrupt(_)) {
                self.fault(error);
            } else {
                self.publish_journal_fault(error);
            }
        }
        self.mark_replay_changes(std::iter::empty())?;
        result
    }

    fn validate_attached_promises(&self, check: &ScanCheck<'_>) -> Result<(), LogError> {
        check()?;
        let published = self.published.read().map_err(|_| poisoned())?;
        if published.partitions.len() > MAX_BASE_PARTITIONS {
            return Err(LogError::Io(
                "shared journal trim attached-partition budget exceeded".into(),
            ));
        }
        for (&slot, partition) in &published.partitions {
            check()?;
            if self.journal.load_replica_meta(slot)? != partition.state.meta {
                return Err(LogError::Corrupt(format!(
                    "durable replica promise disagrees with attached partition {slot}"
                )));
            }
        }
        Ok(())
    }

    fn publish_cut(&self, bases: &JournalBases, uses_cut: &[u64]) -> Result<(), LogError> {
        // Drop reclaimed payloads after releasing the lock shared with readers.
        let mut retired = Vec::new();
        let mut published = self.published.write().map_err(|_| poisoned())?;
        for (&slot, journal_base) in bases.partitions() {
            if uses_cut.binary_search(&slot).is_err() {
                continue;
            }
            let Some(partition) = published.partitions.get_mut(&slot) else {
                continue;
            };
            let state = &mut partition.state;
            let base = journal_base.point;
            if state.point_at(base.position) != Some(base) {
                let reason = format!("confirmed trim does not match live partition {slot}");
                published.fault = Some(reason.clone());
                return Err(LogError::Corrupt(reason));
            }
            if state.base != base {
                let retained = base
                    .position
                    .0
                    .checked_add(1)
                    .map_or_else(BTreeMap::new, |next| {
                        state.entries.split_off(&LogPosition(next))
                    });
                retired.push(std::mem::replace(&mut state.entries, retained));
            }
            state.base = base;
            state.replay_context = bases.replay_context(slot).cloned();
        }
        Ok(())
    }
}
