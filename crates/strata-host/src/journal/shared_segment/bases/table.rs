//! Replay points and bounded caller-provided metadata at a sealed boundary.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{LogError, LogPoint, LogRecoveryCheckpoint, MAX_LOG_REPLAY_CONTEXT_BYTES};

use super::codec;

/// State needed to resume replay for a partition after a sealed prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournalBase {
    /// The partition's last log point at the end of the covered prefix.
    pub point: LogPoint,
    /// The latest recovery checkpoint at that boundary, if one survives.
    pub checkpoint: Option<LogRecoveryCheckpoint>,
}

/// A snapshot of partition bases at one physical boundary in the shared journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalBases {
    sealed_through: NonZeroU64,
    partitions: BTreeMap<u64, JournalBase>,
    requires_replay_context: bool,
    replay_contexts: BTreeMap<u64, Bytes>,
}

pub(in crate::journal::shared_segment) const MAX_BASE_PARTITIONS: usize = 65_536;

impl JournalBases {
    /// Builds a table for a sealed sequence and its preceding segments.
    ///
    /// The caller establishes each partition's base by processing the covered
    /// records in journal order, including resets and truncations.
    pub fn new(
        sealed_through: NonZeroU64,
        partitions: BTreeMap<u64, JournalBase>,
    ) -> Result<Self, LogError> {
        if sealed_through.get() == u64::MAX {
            return Err(codec::invalid("sealed sequence leaves no successor"));
        }
        if partitions.len() > MAX_BASE_PARTITIONS {
            return Err(codec::invalid("too many partition rows"));
        }
        if partitions.values().any(|base| !valid_point(base.point)) {
            return Err(codec::invalid("invalid partition base point"));
        }
        Ok(Self {
            sealed_through,
            partitions,
            requires_replay_context: false,
            replay_contexts: BTreeMap::new(),
        })
    }

    /// Inclusive sequence boundary covered by this table.
    #[must_use]
    pub const fn sealed_through(&self) -> NonZeroU64 {
        self.sealed_through
    }

    /// Bases indexed by numeric partition slot.
    #[must_use]
    pub const fn partitions(&self) -> &BTreeMap<u64, JournalBase> {
        &self.partitions
    }

    /// Attaches bounded opaque state to this partition's exact nonzero base.
    /// The caller verifies the context and its meaning before reclaiming the segment.
    pub(in crate::journal::shared_segment) fn set_replay_context(
        &mut self,
        partition: u64,
        point: LogPoint,
        context: &[u8],
    ) -> Result<(), LogError> {
        if context.is_empty() || context.len() > MAX_LOG_REPLAY_CONTEXT_BYTES {
            return Err(codec::invalid("invalid replay context size"));
        }
        if point.position.0 == 0
            || self.partitions.get(&partition).map(|base| base.point) != Some(point)
        {
            return Err(codec::invalid(
                "replay context does not match a nonzero partition base",
            ));
        }
        self.replay_contexts
            .insert(partition, Bytes::copy_from_slice(context));
        self.require_replay_context();
        Ok(())
    }

    /// Returns a partition's opaque state at this table's exact replay point.
    #[must_use]
    pub fn replay_context(&self, partition: u64) -> Option<&Bytes> {
        self.replay_contexts.get(&partition)
    }

    pub(super) fn replay_contexts(&self) -> &BTreeMap<u64, Bytes> {
        &self.replay_contexts
    }

    pub(in crate::journal::shared_segment) fn require_replay_context(&mut self) {
        self.requires_replay_context = true;
    }

    pub(in crate::journal::shared_segment) fn requires_replay_context(&self) -> bool {
        self.requires_replay_context
    }

    pub(in crate::journal::shared_segment) fn covers_replay_contexts(&self) -> bool {
        self.partitions.iter().all(|(&partition, base)| {
            base.point.position.0 == 0 || self.replay_contexts.contains_key(&partition)
        })
    }

    pub(in crate::journal::shared_segment) fn preserves_carried_contexts(
        &self,
        planned: &Self,
    ) -> bool {
        planned
            .replay_contexts
            .iter()
            .all(|(&slot, context)| self.replay_context(slot) == Some(context))
    }

    pub(in crate::journal::shared_segment) fn carry_forward(
        self,
        previous: &Self,
    ) -> Result<Self, LogError> {
        let mut partitions = previous.partitions.clone();
        partitions.extend(self.partitions.iter().map(|(&slot, &base)| (slot, base)));
        if partitions.len() > MAX_BASE_PARTITIONS {
            return Err(LogError::Io(
                "shared journal trim exceeds the partition base row budget".into(),
            ));
        }
        let mut replay_contexts = previous.replay_contexts.clone();
        // A partition in this segment may have reset to the same numeric point.
        // Only partitions absent from the cut can inherit their old context.
        replay_contexts.retain(|slot, _| !self.partitions.contains_key(slot));
        replay_contexts.extend(self.replay_contexts);
        let mut table = Self::new(self.sealed_through, partitions)?;
        table.requires_replay_context =
            self.requires_replay_context || previous.requires_replay_context;
        table.replay_contexts = replay_contexts;
        Ok(table)
    }
}

fn valid_point(point: LogPoint) -> bool {
    (point.position.0 == 0) == (point.epoch.0 == 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn carrying_forward_too_many_bases_is_a_budget_error() {
        let base = JournalBase {
            point: LogPoint::default(),
            checkpoint: None,
        };
        let previous = JournalBases::new(
            NonZeroU64::MIN,
            (0..MAX_BASE_PARTITIONS as u64)
                .map(|slot| (slot, base))
                .collect(),
        )
        .unwrap();
        let next = JournalBases::new(
            NonZeroU64::MIN.saturating_add(1),
            BTreeMap::from([(MAX_BASE_PARTITIONS as u64, base)]),
        )
        .unwrap();
        assert!(matches!(
            next.carry_forward(&previous),
            Err(LogError::Io(_))
        ));
    }
}
