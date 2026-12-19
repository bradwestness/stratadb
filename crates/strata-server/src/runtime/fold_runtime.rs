//! Publishes committed-prefix folds outside the owner mutex and installs them under it.

mod schedule;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::TierProfile;
use strata_node::doc::{
    CommittedFold, FoldAdoption, FoldError, PartitionDocumentStore, PublishedFold,
};
use strata_node::repl::ReplError;
use strata_node::sst::manifest::{ManifestError, ManifestScope, ManifestStore};
use strata_substrate::{Clock, Env, Epoch, LogPosition};
use tokio::sync::{Mutex, MutexGuard};

use crate::env::{ConfiguredObjectStore, ServerEnv};
use crate::grpc::{ServerContext, wait_for_shutdown};

use schedule::{FoldBase, FoldSchedule, Limits};

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const RETRY_DELAY: Duration = Duration::from_secs(1);

pub(super) async fn run(ctx: &ServerContext) -> Result<()> {
    if ctx.env.log_device().is_none() {
        return Ok(());
    }
    let mut shutdown = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {}
        () = run_live(ctx, Limits::default()) => {}
    }
    Ok(())
}

async fn run_live(ctx: &ServerContext, limits: Limits) {
    let mut worker = Worker::default();
    loop {
        let delay = match worker.tick(ctx, limits).await {
            Ok(()) if worker.blocked_base.is_some() => RETRY_DELAY,
            Ok(()) => POLL_INTERVAL,
            Err(error) => {
                tracing::warn!(%error, partition = %ctx.partition_id, "memtable fold will retry");
                RETRY_DELAY
            }
        };
        ctx.env.clock().sleep(delay).await;
    }
}

type OwnerStore = Arc<Mutex<PartitionDocumentStore>>;

#[derive(Default)]
struct Worker {
    owner: Option<(OwnerStore, Epoch)>,
    schedule: Option<FoldSchedule>,
    pending: Option<CommittedFold>,
    pending_adoption: Option<PublishedFold<ConfiguredObjectStore>>,
    blocked_base: Option<u64>,
}

impl Worker {
    async fn tick(&mut self, ctx: &ServerContext, limits: Limits) -> Result<(), FoldError> {
        let Some((owner, fold)) = self.observe(ctx).await? else {
            *self = Self::default();
            return Ok(());
        };
        let scope = fold.scope()?;
        let through = fold.through();
        if self.pending.is_none() {
            self.capture_if_due(&ctx.env, &scope, fold, limits).await?;
        }
        if self.publish_pending(ctx, through).await? {
            self.resume_adoption(ctx, &owner, owner.lock().await)
                .await?;
        }
        Ok(())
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
        if head.tier_profile != TierProfile::Full || head.owner_node_epoch == 0 {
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
        env: &ServerEnv,
        scope: &ManifestScope,
        fold: CommittedFold,
        limits: Limits,
    ) -> Result<(), FoldError> {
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
            self.pending = Some(fold);
        }
        Ok(())
    }

    async fn refresh_schedule(
        &mut self,
        env: &ServerEnv,
        scope: &ManifestScope,
        through: LogPosition,
    ) -> Result<bool, FoldError> {
        if let Some(blocked) = self.blocked_base {
            let base = load_base(env, scope).await?;
            if base.version <= blocked {
                return Ok(false);
            }
            self.blocked_base = None;
            if let Some(schedule) = &mut self.schedule {
                schedule.advance(base, through);
            }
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
        through: LogPosition,
    ) -> Result<bool, FoldError> {
        let Some(pending) = self.pending.as_ref() else {
            return Ok(false);
        };
        match pending.publish_for_adoption(ctx.env.as_ref()).await {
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
                self.pending = None;
                self.pending_adoption = Some(folded);
                Ok(true)
            }
            Ok(None) => {
                self.schedule = None;
                self.pending = None;
                Ok(false)
            }
            Err(FoldError::ManifestPreflightTooLarge {
                base_version,
                limit,
            }) => {
                self.pending = None;
                self.blocked_base = Some(base_version);
                tracing::warn!(
                    partition = %ctx.partition_id, base_version, limit,
                    "memtable folding suspended until the visible manifest changes"
                );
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
        mut documents: MutexGuard<'_, PartitionDocumentStore>,
    ) -> Result<(), FoldError> {
        if self.adopt_pending(ctx, owner, &mut documents)? != FoldAdoption::NeedsResync {
            return Ok(());
        }
        drop(documents);
        if let Some(folded) = &self.pending_adoption {
            folded.resync_replica(ctx.env.as_ref()).await?;
            self.adopt_pending(ctx, owner, &mut *owner.lock().await)?;
        }
        Ok(())
    }

    fn adopt_pending(
        &mut self,
        ctx: &ServerContext,
        owner: &OwnerStore,
        documents: &mut PartitionDocumentStore,
    ) -> Result<FoldAdoption, FoldError> {
        let Some(folded) = &self.pending_adoption else {
            return Ok(FoldAdoption::Retry);
        };
        let Ok(active) = ctx.store.try_read() else {
            return Ok(FoldAdoption::Retry);
        };
        let outcome = if active
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, owner))
        {
            folded.try_adopt(ctx.env.as_ref(), documents)?
        } else {
            FoldAdoption::Rejected
        };
        if matches!(outcome, FoldAdoption::Installed | FoldAdoption::Rejected) {
            self.pending_adoption = None;
        }
        if outcome == FoldAdoption::Rejected {
            self.schedule = None;
        }
        Ok(outcome)
    }

    async fn reconcile_failure(
        &mut self,
        env: &ServerEnv,
        error: &FoldError,
    ) -> Result<(), FoldError> {
        let superseded = match error {
            FoldError::Manifest(ManifestError::Conflict | ManifestError::Fenced(_))
            | FoldError::Replica(ReplError::Fenced { .. } | ReplError::EpochNotActivated { .. }) => {
                true
            }
            FoldError::Manifest(ManifestError::Ambiguous(_)) => match &self.pending {
                Some(pending) => pending.reservation_superseded(env).await?,
                None => false,
            },
            _ => false,
        };
        if superseded {
            self.pending = None;
            self.schedule = None;
        }
        Ok(())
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
mod tests;
