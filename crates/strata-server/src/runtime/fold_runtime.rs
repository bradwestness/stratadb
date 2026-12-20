//! Publishes committed-prefix folds outside the owner mutex and installs them under it.

mod journal_boundary;
mod schedule;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::TierProfile;
use strata_node::doc::{CommittedFold, FoldAdoption, FoldError, PartitionDocumentStore};
use strata_node::repl::ReplError;
use strata_node::sst::manifest::{ManifestError, ManifestScope, ManifestStore};
use strata_substrate::{Clock, Env, Epoch, LogPosition};
use tokio::sync::{Mutex, MutexGuard};

use crate::env::ServerEnv;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::base_adoption::{self, OwnerStore, PublishedBase};
use journal_boundary::{FoldBoundary, oldest_fold_boundary};
use schedule::{FoldBase, FoldSchedule, Limits};

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const RETRY_DELAY: Duration = Duration::from_secs(1);

pub(super) async fn run(ctx: &ServerContext, publication: &Mutex<()>) -> Result<()> {
    if ctx.env.log_device().is_none() {
        return Ok(());
    }
    let mut shutdown = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {}
        () = run_live(ctx, publication, Limits::default()) => {}
    }
    Ok(())
}

async fn run_live(ctx: &ServerContext, publication: &Mutex<()>, limits: Limits) {
    let mut worker = Worker::default();
    loop {
        let delay = match worker.tick(ctx, publication, limits).await {
            Ok(())
                if worker.blocked_base.is_some()
                    || worker.boundary_retry == BoundaryRetry::ObserveAgain =>
            {
                RETRY_DELAY
            }
            Ok(()) => POLL_INTERVAL,
            Err(error) => {
                tracing::warn!(%error, partition = %ctx.partition_id, "memtable fold will retry");
                RETRY_DELAY
            }
        };
        ctx.env.clock().sleep(delay).await;
    }
}

#[derive(Default)]
struct Worker {
    owner: Option<(OwnerStore, Epoch)>,
    schedule: Option<FoldSchedule>,
    pending: Option<CommittedFold>,
    pending_adoption: Option<PublishedBase>,
    blocked_base: Option<BlockedFold>,
    boundary_retry: BoundaryRetry,
}

#[derive(Debug, PartialEq, Eq)]
struct BlockedFold {
    base_version: u64,
    fallback_through: Option<LogPosition>,
}

#[derive(Default, PartialEq, Eq)]
enum BoundaryRetry {
    #[default]
    None,
    ObserveAgain,
    // Also retained while the unrestricted fallback is queued for publication.
    Unrestricted,
}

impl Worker {
    async fn tick(
        &mut self,
        ctx: &ServerContext,
        publication: &Mutex<()>,
        limits: Limits,
    ) -> Result<(), FoldError> {
        let Some((owner, fold)) = self.observe(ctx).await? else {
            *self = Self::default();
            return Ok(());
        };
        let scope = fold.scope()?;
        let through = fold.through();
        if self.pending.is_none() {
            self.capture_if_due(ctx, &scope, fold, limits).await?;
        }
        if self.publish_turn(ctx, publication, &owner, through).await? {
            self.resume_adoption(ctx, &owner, owner.lock().await)
                .await?;
        }
        Ok(())
    }

    async fn publish_turn(
        &mut self,
        ctx: &ServerContext,
        publication: &Mutex<()>,
        owner: &OwnerStore,
        through: LogPosition,
    ) -> Result<bool, FoldError> {
        let Some(pending) = self.pending.as_mut() else {
            return Ok(false);
        };
        let _permit = publication.lock().await;
        if !base_adoption::is_active(ctx, owner).await {
            *self = Self::default();
            return Ok(false);
        }
        let through =
            if pending.is_cut_limited() || self.boundary_retry == BoundaryRetry::Unrestricted {
                let Some(bound) = pending.refresh_bound(&*owner.lock().await) else {
                    *self = Self::default();
                    return Ok(false);
                };
                through.max(bound)
            } else {
                through
            };
        self.publish_pending(ctx, owner, through).await
    }

    async fn observe(
        &mut self,
        ctx: &ServerContext,
    ) -> Result<Option<(OwnerStore, CommittedFold)>, FoldError> {
        let Some(owner) = ctx.owner_store().await else {
            return Ok(None);
        };
        let documents = owner.lock().await;
        let head = documents.owner().head();
        let promise = documents.owner().local_replica().watch_promise();
        if head.tier_profile != TierProfile::Full
            || head.owner_node_epoch == 0
            || head.epoch != *promise.borrow()
        {
            return Ok(None);
        }
        let Some(fold) = documents.capture_fold() else {
            return Ok(None);
        };
        self.select_owner(&owner, head.epoch);
        // Keep our turn in the owner queue through local installation.
        self.resume_adoption(ctx, &owner, documents).await?;
        Ok(Some((owner, fold)))
    }

    async fn capture_if_due(
        &mut self,
        ctx: &ServerContext,
        scope: &ManifestScope,
        fold: CommittedFold,
        limits: Limits,
    ) -> Result<(), FoldError> {
        let env = ctx.env.as_ref();
        let through = fold.through();
        if !self.refresh_schedule(env, scope, through).await? {
            return Ok(());
        }
        let Some(schedule) = &mut self.schedule else {
            return Ok(());
        };
        let now = env.clock().now();
        if !schedule.observe(through, now) {
            return Ok(());
        }
        if !schedule.due(now, limits) {
            schedule.add(fold.measure_next(env, schedule.measured()).await?);
        }
        if schedule.due(now, limits) {
            let boundary = if self.boundary_retry == BoundaryRetry::Unrestricted {
                FoldBoundary::Unrestricted
            } else {
                oldest_fold_boundary(ctx, &fold, schedule.folded_through()).await?
            };
            self.capture_boundary(fold, boundary)?;
        }
        Ok(())
    }

    fn capture_boundary(
        &mut self,
        fold: CommittedFold,
        boundary: FoldBoundary,
    ) -> Result<(), FoldError> {
        self.pending = Some(match boundary {
            FoldBoundary::Pending if self.boundary_retry == BoundaryRetry::None => {
                self.boundary_retry = BoundaryRetry::ObserveAgain;
                return Ok(());
            }
            FoldBoundary::Cut(point) => fold.limit_to_cut(point)?,
            FoldBoundary::Pending | FoldBoundary::Unrestricted => fold,
        });
        if self.boundary_retry == BoundaryRetry::ObserveAgain {
            self.boundary_retry = BoundaryRetry::None;
        }
        Ok(())
    }

    async fn refresh_schedule(
        &mut self,
        env: &ServerEnv,
        scope: &ManifestScope,
        through: LogPosition,
    ) -> Result<bool, FoldError> {
        if let Some(blocked) = &self.blocked_base {
            let base = load_base(env, scope).await?;
            if base.version <= blocked.base_version {
                if blocked
                    .fallback_through
                    .is_none_or(|failed| through <= failed)
                {
                    return Ok(false);
                }
                self.boundary_retry = BoundaryRetry::Unrestricted;
            } else if let Some(schedule) = &mut self.schedule {
                schedule.advance(base, through);
            }
            self.blocked_base = None;
        }
        if self.schedule.is_none() {
            self.schedule = Some(FoldSchedule::at(load_base(env, scope).await?));
        }
        Ok(true)
    }

    fn select_owner(&mut self, owner: &OwnerStore, epoch: Epoch) {
        if self
            .owner
            .as_ref()
            .is_none_or(|(old, old_epoch)| *old_epoch != epoch || !Arc::ptr_eq(old, owner))
        {
            *self = Self {
                owner: Some((Arc::clone(owner), epoch)),
                ..Self::default()
            };
        }
    }

    async fn publish_pending(
        &mut self,
        ctx: &ServerContext,
        owner: &OwnerStore,
        through: LogPosition,
    ) -> Result<bool, FoldError> {
        let Some(pending) = self.pending.as_ref() else {
            return Ok(false);
        };
        match pending
            .publish_for_adoption_with_owner(ctx.env.as_ref(), owner)
            .await
        {
            Ok(Some(folded)) => {
                if let Some(schedule) = &mut self.schedule {
                    schedule.advance(
                        FoldBase {
                            version: folded.version(),
                            applied: folded.applied(),
                        },
                        through,
                    );
                }
                self.clear_pending();
                self.pending_adoption = Some(folded);
                Ok(true)
            }
            Ok(None) => {
                self.schedule = None;
                self.clear_pending();
                Ok(false)
            }
            Err(
                error @ (FoldError::CutMissingReplay(_)
                | FoldError::CutRequiresLegacyRebuild(_)
                | FoldError::CutPreflightAdvanced),
            ) => {
                tracing::debug!(%error, partition = %ctx.partition_id, "retrying fold without a journal cut");
                self.clear_pending();
                self.boundary_retry = BoundaryRetry::Unrestricted;
                Ok(false)
            }
            Err(FoldError::ManifestPreflightTooLarge {
                base_version,
                limit,
            }) => {
                let capped = pending.is_cut_limited();
                let fallback_through =
                    (self.boundary_retry == BoundaryRetry::Unrestricted).then(|| pending.through());
                self.clear_pending();
                if capped {
                    // Later writes can change the table bounds and shrink the manifest.
                    self.boundary_retry = BoundaryRetry::Unrestricted;
                    return Ok(false);
                }
                self.blocked_base = Some(BlockedFold {
                    base_version,
                    fallback_through,
                });
                tracing::warn!(
                    partition = %ctx.partition_id, base_version, limit, ?fallback_through,
                    "memtable fold exceeded the manifest size limit"
                );
                Ok(false)
            }
            Err(FoldError::CutOwnerChanged) => {
                *self = Self::default();
                Ok(false)
            }
            Err(error) => {
                self.reconcile_failure(&ctx.env, &error).await?;
                Err(error)
            }
        }
    }

    async fn resume_adoption(
        &mut self,
        ctx: &ServerContext,
        owner: &OwnerStore,
        documents: MutexGuard<'_, PartitionDocumentStore>,
    ) -> Result<(), FoldError> {
        let Some(folded) = &self.pending_adoption else {
            return Ok(());
        };
        let outcome = base_adoption::resume(ctx, owner, documents, folded).await?;
        if matches!(outcome, FoldAdoption::Installed | FoldAdoption::Rejected) {
            self.pending_adoption = None;
        }
        if outcome == FoldAdoption::Rejected {
            self.schedule = None;
        }
        Ok(())
    }

    async fn reconcile_failure(
        &mut self,
        env: &ServerEnv,
        error: &FoldError,
    ) -> Result<(), FoldError> {
        let superseded = match error {
            FoldError::Manifest(ManifestError::Conflict | ManifestError::Fenced(_))
            | FoldError::Replica(ReplError::Fenced { .. } | ReplError::EpochNotActivated { .. })
            | FoldError::CutChanged(_) => true,
            FoldError::Manifest(ManifestError::Ambiguous(_)) => match &self.pending {
                Some(pending) => pending.reservation_superseded(env).await?,
                None => false,
            },
            _ => false,
        };
        if superseded {
            self.clear_pending();
            self.schedule = None;
        }
        Ok(())
    }

    fn clear_pending(&mut self) {
        self.pending = None;
        self.boundary_retry = BoundaryRetry::None;
    }
}

async fn load_base(env: &ServerEnv, scope: &ManifestScope) -> Result<FoldBase, FoldError> {
    let base = ManifestStore::new(env, scope.clone())?
        .load_current()
        .await?;
    Ok(base.map_or_else(FoldBase::default, |current| FoldBase {
        version: current.manifest_version,
        applied: current.applied_position,
    }))
}

#[cfg(test)]
pub(super) mod tests;
