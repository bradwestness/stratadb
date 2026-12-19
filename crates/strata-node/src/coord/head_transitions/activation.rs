//! Publish an epoch barrier and its A5 archive mode together.

use std::num::NonZeroU64;

use strata_substrate::LogPosition;

use crate::coord::A5ArchiveMode;

use super::{CoordError, PartitionHead, next_revision};

impl PartitionHead {
    /// Returns the current activation's published A5 archive mode.
    #[must_use]
    pub fn a5_archive_mode(&self) -> A5ArchiveMode {
        self.owner_history
            .get(&self.epoch.0)
            .map_or(A5ArchiveMode::Legacy, |entry| entry.a5_archive_mode)
    }

    /// Returns a transition marking the current epoch activated after barrier commit (`A4`).
    pub fn next_activate(&self, write_nonce: u64) -> Result<Self, CoordError> {
        self.next_activate_at(write_nonce, None)
    }

    /// Returns a transition marking the current epoch activated and recording `first_position`
    /// on `owner_history[epoch]` (`specs/formats.md` §5.2).
    pub fn next_activate_at(
        &self,
        write_nonce: u64,
        barrier_pos: Option<LogPosition>,
    ) -> Result<Self, CoordError> {
        self.activate(write_nonce, barrier_pos, None, None)
    }

    pub(crate) fn next_activate_with_node_epoch(
        &self,
        write_nonce: u64,
        barrier_pos: Option<LogPosition>,
        node_epoch: Option<NonZeroU64>,
        mode: A5ArchiveMode,
    ) -> Result<Self, CoordError> {
        if mode.requires_shared_receipt() && (!self.degraded || barrier_pos.is_none()) {
            return Err(CoordError::InvalidTransition(
                "staged A5 requires a degraded activation barrier".into(),
            ));
        }
        self.activate(
            write_nonce,
            barrier_pos,
            node_epoch,
            self.degraded.then_some(mode),
        )
    }

    fn activate(
        &self,
        write_nonce: u64,
        barrier_pos: Option<LogPosition>,
        node_epoch: Option<NonZeroU64>,
        archive_mode: Option<A5ArchiveMode>,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if self.activated {
            return Err(CoordError::InvalidTransition(format!(
                "epoch {} is already activated",
                self.epoch.0
            )));
        }
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.activated = true;
        next.sealed_recovery_required = false;
        next.sealed_recovery_anchor = None;
        next.prev_quorum = None;
        if let Some(pos) = barrier_pos
            && let Some(entry) = next.owner_history.get_mut(&next.epoch.0)
        {
            entry.first_position = Some(pos);
            if let Some(mode) = archive_mode {
                entry.last_position = Some(pos);
                entry.a5_archive_mode = mode;
            }
            if let Some(node_epoch) = node_epoch {
                entry.node_epoch = node_epoch.get();
                next.owner_node_epoch = node_epoch.get();
            }
        }
        next.validate()?;
        Ok(next)
    }
}
