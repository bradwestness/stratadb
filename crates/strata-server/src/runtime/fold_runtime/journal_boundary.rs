//! Selects an exact fold endpoint for the oldest eligible shared journal segment.

use std::future::Future;
use std::time::Duration;

use strata_host::PartitionJournal;
use strata_host::journal::shared_segment::SealedFoldTarget;
use strata_node::doc::{CommittedFold, FoldError};
use strata_node::repl::ReplError;
use strata_substrate::{Env, LogError, LogPoint, LogPosition};

use crate::env::ConfiguredLogDevice;
use crate::grpc::ServerContext;

use super::super::journal_reclaim::{
    ReclaimBoundary, ReclaimMode, reclaim_boundary, supports_archived_trim,
};

pub(super) const OBSERVATION_BUDGET: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
pub(super) enum FoldBoundary {
    Unrestricted,
    Pending,
    Cut(LogPoint),
}

pub(super) async fn oldest_fold_boundary(
    ctx: &ServerContext,
    fold: &CommittedFold,
    folded_through: LogPosition,
) -> Result<FoldBoundary, FoldError> {
    let Some(ConfiguredLogDevice::Shared(log)) = ctx.env.log_device() else {
        return Ok(FoldBoundary::Unrestricted);
    };
    let Some(boundary) = reclaim_boundary(ctx, fold.head()) else {
        return Ok(FoldBoundary::Unrestricted);
    };
    if !boundary.permits(folded_through) {
        return Ok(FoldBoundary::Unrestricted);
    }
    let live = ReclaimMode::for_context(ctx).is_some() && supports_archived_trim(ctx, fold.head());
    observe_with_budget(
        &ctx.partition_id,
        observe_boundary(ctx, fold, log, folded_through, boundary, live),
    )
    .await
}

async fn observe_with_budget(
    partition: &str,
    observation: impl Future<Output = Result<FoldBoundary, FoldError>>,
) -> Result<FoldBoundary, FoldError> {
    // Dropping a slow observation closes the scan's reply channel and lets the
    // journal release its maintenance permit at the next cancellation check.
    match tokio::time::timeout(OBSERVATION_BUDGET, observation).await {
        Ok(Ok(boundary)) => Ok(boundary),
        Ok(Err(error)) if !observation_unavailable(&error) => Err(error),
        Ok(Err(error)) => {
            tracing::debug!(%error, %partition, "fold boundary lookup deferred");
            Ok(FoldBoundary::Pending)
        }
        Err(_) => {
            tracing::debug!(%partition, "fold boundary lookup timed out");
            Ok(FoldBoundary::Pending)
        }
    }
}

async fn observe_boundary(
    ctx: &ServerContext,
    fold: &CommittedFold,
    log: &PartitionJournal,
    folded_through: LogPosition,
    boundary: ReclaimBoundary,
    live: bool,
) -> Result<FoldBoundary, FoldError> {
    let applied = fold.applied_point(ctx.env.as_ref()).await?;
    let trimmer = log.trimmer();
    let trimmer = if live {
        trimmer.for_live_maintenance()
    } else {
        trimmer
    };
    let target = trimmer
        .sealed_fold_target(log.partition_id(), applied, folded_through)
        .await
        .map_err(ReplError::from)?;
    Ok(match target {
        SealedFoldTarget::Pending => FoldBoundary::Pending,
        SealedFoldTarget::Ready(point) if boundary.permits(point.position) => {
            FoldBoundary::Cut(point)
        }
        SealedFoldTarget::NoCandidate | SealedFoldTarget::Ready(_) => FoldBoundary::Unrestricted,
    })
}

fn observation_unavailable(error: &FoldError) -> bool {
    matches!(
        error,
        FoldError::Replica(
            ReplError::ReplayAnchorChanged
                | ReplError::Log(LogError::Io(_) | LogError::ReplayAnchorChanged)
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_slow_boundary_observation_becomes_pending() {
        let start = tokio::time::Instant::now();
        let result = observe_with_budget("p0", std::future::pending())
            .await
            .unwrap();
        assert!(matches!(result, FoldBoundary::Pending));
        assert!(start.elapsed() >= OBSERVATION_BUDGET);
    }
}
