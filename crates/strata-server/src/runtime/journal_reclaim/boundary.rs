//! Selects the journal positions a running archive mode can reclaim.

use strata_node::TierProfile;
use strata_node::coord::{A5ArchiveMode, PartitionHead, PartitionState};
use strata_substrate::LogPosition;

use crate::config::JournalReclaim;
use crate::grpc::ServerContext;

use super::ReclaimMode;

#[derive(Clone, Copy)]
pub(in crate::runtime) enum ReclaimBoundary {
    Legacy,
    BeforeBarrier(LogPosition),
}

impl ReclaimBoundary {
    pub(super) fn for_head(head: &PartitionHead) -> Option<Self> {
        if !head.degraded || head.shared_a5_since_epoch.is_some() || head.sealed_recovery_required {
            return None;
        }
        match head.a5_archive_mode() {
            A5ArchiveMode::Legacy => Some(Self::Legacy),
            A5ArchiveMode::Staged => head
                .owner_history
                .get(&head.epoch.0)
                .and_then(|activation| activation.first_position)
                .map(Self::BeforeBarrier),
            A5ArchiveMode::Shared => None,
        }
    }

    pub(in crate::runtime) fn for_context(
        ctx: &ServerContext,
        head: &PartitionHead,
    ) -> Option<Self> {
        if ctx.shared_only_a5 {
            return None;
        }
        let boundary = Self::for_head(head)?;
        let allowed = match boundary {
            Self::Legacy => ctx.staged_a5.is_none() && ctx.bootstrap_archive.is_none(),
            Self::BeforeBarrier(_) => {
                ctx.staged_a5_journal_reclaim == JournalReclaim::Enabled
                    && matches!(
                        ReclaimMode::for_context(ctx),
                        Some(ReclaimMode::Filesystem(_))
                    )
                    && ctx
                        .staged_a5
                        .as_ref()
                        .is_some_and(|streams| streams.includes(head))
            }
        };
        allowed.then_some(boundary)
    }

    pub(in crate::runtime) fn permits(self, cut: LogPosition) -> bool {
        match self {
            Self::Legacy => true,
            Self::BeforeBarrier(barrier) => cut < barrier,
        }
    }
}

pub(super) fn active_full_owner(head: &PartitionHead) -> bool {
    head.state == PartitionState::Active
        && head.tier_profile == TierProfile::Full
        && head.owner_node_epoch != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_cut_must_precede_the_current_activation_barrier() {
        let boundary = ReclaimBoundary::BeforeBarrier(LogPosition(42));
        assert!(boundary.permits(LogPosition(41)));
        assert!(!boundary.permits(LogPosition(42)));
        assert!(!boundary.permits(LogPosition(43)));
    }
}
