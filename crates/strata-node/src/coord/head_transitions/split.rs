//! [`PartitionHead`] constructors and state transitions for metadata-only partition splits (`I7`).

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::Epoch;

use crate::coord::error::CoordError;
use crate::coord::head::PartitionHead;
use crate::coord::metadata::{
    KeyRangeHex, OwnerHistoryEntry, PartitionState, RetentionClass, TierProfile,
};
use crate::coord::split_meta::{SplitIntent, SplitLineage, SplitResultMeta};

use super::next_revision;

impl PartitionHead {
    /// Constructs an initial unactivated head for a split child partition starting at
    /// `initial_epoch` (`parent.epoch + 1`) so child document versions stay strictly greater
    /// than all inherited parent SST versions across cascading splits.
    #[allow(clippy::too_many_arguments)]
    pub fn initial_split_child(
        child_partition_id: impl Into<String>,
        generation: u64,
        initial_epoch: Epoch,
        owner: impl Into<String>,
        replicas: BTreeSet<String>,
        tier_profile: TierProfile,
        retention_class: RetentionClass,
        range: KeyRangeHex,
        lineage: SplitLineage,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        let partition_id = child_partition_id.into();
        let owner = owner.into();
        let degraded = tier_profile == TierProfile::Full && replicas.len() == 1;
        let target_rf = u8::try_from(replicas.len().clamp(1, 3)).unwrap_or(2);
        let mut owner_history = BTreeMap::new();
        owner_history.insert(
            initial_epoch.0,
            OwnerHistoryEntry::new(initial_epoch, owner.clone()),
        );
        let head = Self {
            partition_id,
            generation,
            epoch: initial_epoch,
            revision: 1,
            write_nonce,
            owner,
            owner_node_epoch: 0,
            replicas,
            learners: BTreeSet::new(),
            target_rf,
            degraded,
            activated: false,
            sealed_recovery_required: false,
            sealed_recovery_anchor: None,
            archived_journal_cut: None,
            tier_profile,
            retention_class,
            state: PartitionState::Active,
            standby: BTreeSet::new(),
            fresh_members: Vec::new(),
            followers: Vec::new(),
            range: Some(range),
            split_intent: None,
            split_result: None,
            split_lineage: Some(Box::new(lineage)),
            owner_history,
            history_checkpoint: None,
            staged_a5_checkpoint_epoch: None,
            shared_a5_since_epoch: None,
            archive_fence: None,
            prev_quorum: None,
            folded_handoff_epoch: None,
            updated_at_ms: 0,
        };
        head.validate()?;
        Ok(head)
    }

    /// Records or updates an in-progress split intent on an `Active` parent partition head.
    pub fn next_mark_split_intent(
        &self,
        intent: SplitIntent,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.split_intent = Some(Box::new(intent));
        next.validate()?;
        Ok(next)
    }

    /// Clears a pre-`Seal` split intent when aborting a split before its point of no return.
    pub fn next_clear_split_intent(&self, write_nonce: u64) -> Result<Self, CoordError> {
        self.require_active_state()?;
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.split_intent = None;
        next.validate()?;
        Ok(next)
    }

    /// Marks the parent partition head terminally `Split` with its committed split summary (`I7`).
    pub fn next_mark_split_complete(
        &self,
        result: SplitResultMeta,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.state = PartitionState::Split;
        next.split_intent = None;
        next.split_result = Some(Box::new(result));
        next.validate()?;
        Ok(next)
    }
}
