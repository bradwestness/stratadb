//! Selects the journal positions a running archive mode can reclaim.

use strata_node::TierProfile;
pub(in crate::runtime) use strata_node::coord::ArchivedJournalCutBoundary as ReclaimBoundary;
use strata_node::coord::{PartitionHead, PartitionState};

use crate::config::JournalReclaim;
use crate::grpc::ServerContext;

use super::ReclaimMode;

pub(in crate::runtime) fn reclaim_boundary(
    ctx: &ServerContext,
    head: &PartitionHead,
) -> Option<ReclaimBoundary> {
    if ctx.shared_only_a5 && !head.uses_shared_a5() {
        return None;
    }
    let boundary = head.local_journal_cut_boundary()?;
    if !head.degraded {
        return (matches!(
            ReclaimMode::for_context(ctx),
            Some(ReclaimMode::Filesystem(_))
        ) && ctx.staged_a5.is_none()
            && ctx.bootstrap_archive.is_none())
        .then_some(boundary);
    }
    let allowed = match boundary {
        ReclaimBoundary::Legacy => ctx.staged_a5.is_none() && ctx.bootstrap_archive.is_none(),
        ReclaimBoundary::BeforeBarrier(_) => {
            ctx.staged_a5_journal_reclaim == JournalReclaim::Enabled
                && ReclaimMode::for_context(ctx).is_some()
                && ctx
                    .staged_a5
                    .as_ref()
                    .is_some_and(|streams| streams.includes(head))
        }
    };
    allowed.then_some(boundary)
}

pub(super) fn active_full_owner(head: &PartitionHead) -> bool {
    head.state == PartitionState::Active
        && head.tier_profile == TierProfile::Full
        && head.owner_node_epoch != 0
}
