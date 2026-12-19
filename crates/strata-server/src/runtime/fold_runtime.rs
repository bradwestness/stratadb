//! Runs one committed-prefix fold at a time outside the owner mutex.

mod schedule;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use strata_node::TierProfile;
use strata_node::doc::{CommittedFold, FoldError, PartitionDocumentStore};
use strata_node::repl::ReplError;
use strata_node::sst::manifest::{ManifestError, ManifestScope, ManifestStore};
use strata_substrate::{Clock, Env, Epoch, LogPosition};
use tokio::sync::Mutex;

use crate::env::ServerEnv;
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

struct Observation {
    store: OwnerStore,
    epoch: Epoch,
    fold: CommittedFold,
}

impl Observation {
    async fn capture(ctx: &ServerContext) -> Option<Self> {
        let store = ctx.owner_store().await?;
        let guard = store.lock().await;
        let head = guard.owner().head();
        if head.tier_profile != TierProfile::Full || head.owner_node_epoch == 0 {
            return None;
        }
        Some(Self {
            store: Arc::clone(&store),
            epoch: head.epoch,
            fold: guard.capture_fold()?,
        })
    }
}

#[derive(Default)]
struct Worker {
    owner: Option<(OwnerStore, Epoch)>,
    schedule: Option<FoldSchedule>,
    pending: Option<CommittedFold>,
    blocked_base: Option<u64>,
}

impl Worker {
    async fn tick(&mut self, ctx: &ServerContext, limits: Limits) -> Result<(), FoldError> {
        let Some(observed) = Observation::capture(ctx).await else {
            *self = Self::default();
            return Ok(());
        };
        self.select_owner(&observed);
        let scope = observed.fold.scope()?;
        let through = observed.fold.through();
        if self.pending.is_none() {
            self.capture_if_due(&ctx.env, &scope, observed.fold, limits)
                .await?;
        }
        self.publish_pending(ctx, through).await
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

    fn select_owner(&mut self, observed: &Observation) {
        if self.owner.as_ref().is_none_or(|(old, epoch)| {
            *epoch != observed.epoch || !Arc::ptr_eq(old, &observed.store)
        }) {
            *self = Self {
                owner: Some((Arc::clone(&observed.store), observed.epoch)),
                ..Self::default()
            };
        }
    }

    async fn publish_pending(
        &mut self,
        ctx: &ServerContext,
        through: LogPosition,
    ) -> Result<(), FoldError> {
        let Some(pending) = self.pending.as_ref() else {
            return Ok(());
        };
        match pending.publish(ctx.env.as_ref()).await {
            Ok(Some(snapshot)) => {
                if let Some(schedule) = &mut self.schedule {
                    schedule.advance(
                        FoldBase {
                            version: snapshot.current.manifest_version,
                            applied: snapshot.current.applied_position,
                        },
                        through,
                    );
                }
                self.pending = None;
                Ok(())
            }
            Ok(None) => {
                self.schedule = None;
                self.pending = None;
                Ok(())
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
                Ok(())
            }
            Err(error) => {
                self.reconcile_failure(&ctx.env, &error).await?;
                Err(error)
            }
        }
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
