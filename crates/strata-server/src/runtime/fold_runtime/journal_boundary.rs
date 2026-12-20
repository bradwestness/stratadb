//! Selects an exact fold endpoint for the oldest eligible shared journal segment.

use std::future::Future;
use std::time::Duration;

use strata_host::PartitionJournal;
use strata_host::journal::shared_segment::SealedFoldTarget;
use strata_node::coord::A5ArchiveMode;
use strata_node::doc::{CommittedFold, FoldError};
use strata_node::repl::ReplError;
use strata_substrate::{Env, LogError, LogPoint, LogPosition};

use crate::env::ConfiguredLogDevice;
use crate::grpc::ServerContext;

const OBSERVATION_BUDGET: Duration = Duration::from_secs(2);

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
    if !supports_archived_trim(ctx, fold) {
        return Ok(FoldBoundary::Unrestricted);
    }
    observe_with_budget(
        &ctx.partition_id,
        observe_boundary(ctx, fold, log, folded_through),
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
) -> Result<FoldBoundary, FoldError> {
    let applied = fold.applied_point(ctx.env.as_ref()).await?;
    let target = log
        .trimmer()
        .sealed_fold_target(log.partition_id(), applied, folded_through)
        .await
        .map_err(ReplError::from)?;
    Ok(match target {
        SealedFoldTarget::NoCandidate => FoldBoundary::Unrestricted,
        SealedFoldTarget::Pending => FoldBoundary::Pending,
        SealedFoldTarget::Ready(point) => FoldBoundary::Cut(point),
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

fn supports_archived_trim(ctx: &ServerContext, fold: &CommittedFold) -> bool {
    let head = fold.head();
    head.degraded
        && head.a5_archive_mode() == A5ArchiveMode::Legacy
        && head.shared_a5_since_epoch.is_none()
        && !head.sealed_recovery_required
        && ctx.staged_a5.is_none()
        && !ctx.shared_only_a5
        && ctx.bootstrap_archive.is_none()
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
