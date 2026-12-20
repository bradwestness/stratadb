//! Binds a single-partition cut to the history used to collect its evidence.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_substrate::{Epoch, LogError, LogPoint, LogReplayAnchor};

use super::super::state::{missing_partition, poisoned};
use super::{JournalTrimPlan, PartitionWriter, PreparedTrim};
use crate::journal::shared_segment::PartitionJournal;

/// Process-local guard for the partition history used to verify a physical cut.
#[derive(Clone, Debug)]
pub struct JournalTrimGuard {
    slot: u64,
    epoch: Epoch,
    anchor: LogReplayAnchor,
    history_revision: u64,
}

impl JournalTrimGuard {
    /// The replay anchor observed together with the history revision.
    #[must_use]
    pub fn replay_anchor(&self) -> &LogReplayAnchor {
        &self.anchor
    }
}

impl PartitionJournal {
    /// Captures the confirmed history before collecting any evidence for a guarded cut.
    /// Returns `None` if the expected promise is absent or a promise, reset, or cut
    /// is being published for this partition.
    pub fn capture_trim_guard(
        &self,
        owner_epoch: Epoch,
    ) -> Result<Option<JournalTrimGuard>, LogError> {
        let slot = self.partition_id();
        let published = self.runtime.published.read().map_err(|_| poisoned())?;
        published.check_healthy()?;
        let partition = published
            .partitions
            .get(&slot)
            .ok_or_else(|| missing_partition(slot))?;
        if published.writing_meta == Some(slot)
            || published.changing_replay.contains(&slot)
            || !partition.has_promise(owner_epoch)
        {
            return Ok(None);
        }
        Ok(Some(JournalTrimGuard {
            slot,
            epoch: owner_epoch,
            anchor: partition.replay_anchor(),
            history_revision: partition.history_revision(),
        }))
    }

    /// Reclaims a single-partition cut using a guard captured before collecting
    /// the archive, fold, and retry expiration evidence for the frontier.
    ///
    /// The plan must carry the verified context at the new base and preserve
    /// every other partition's committed base and context. The writer checks
    /// the attachment, promise, and history in queue order before publication.
    /// Returns `None` if the guard became stale or the oldest segment cannot be
    /// reclaimed using this partition's evidence. Suffix extensions preserve the
    /// guard. The caller must verify external ownership and archive prerequisites.
    pub async fn reclaim_oldest_guarded(
        &self,
        frontier: LogPoint,
        plan: JournalTrimPlan,
        guard: &JournalTrimGuard,
    ) -> Result<Option<NonZeroU64>, LogError> {
        let slot = self.partition_id();
        if guard.slot != slot {
            return Ok(None);
        }
        self.trimmer()
            .reclaim_ordered(
                BTreeMap::from([(slot, frontier)]),
                plan,
                Some(guard.clone()),
            )
            .await
    }
}

impl PartitionWriter {
    pub(super) fn confirms_trim_guard(
        &self,
        guard: &JournalTrimGuard,
        prepared: &PreparedTrim,
    ) -> Result<bool, LogError> {
        let bases = prepared.plan.bases();
        if prepared.uses_cut.binary_search(&guard.slot).is_err()
            || bases
                .partitions()
                .get(&guard.slot)
                .is_none_or(|base| base.point.position <= guard.anchor.base.point.position)
            || !self.journal.preserves_other_trim_bases(bases, guard.slot)?
        {
            return Ok(false);
        }
        let published = self.published.read().map_err(|_| poisoned())?;
        Ok(published
            .partitions
            .get(&guard.slot)
            .is_some_and(|partition| {
                partition.matches_replay_authority(guard.epoch, &guard.anchor)
                    && partition.history_revision() == guard.history_revision
            }))
    }
}
