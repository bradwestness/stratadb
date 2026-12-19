//! Compacts SSTs for the current full-profile owner and installs the replacement base.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::TierProfile;
use strata_node::coord::CoordError;
use strata_node::doc::{
    CommittedFold, DocumentCompaction, FoldAdoption, FoldError, PartitionDocumentStore,
    PreparedDocumentCompaction,
};
use strata_node::sst::manifest::{CompactionError, ManifestError};
use strata_substrate::{Clock, Env, Epoch};
use tokio::sync::{Mutex, MutexGuard};

use crate::env::ServerEnv;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::base_adoption::{self, OwnerStore, PublishedBase};

const POLL_INTERVAL: Duration = Duration::from_secs(1);
const PUBLICATION_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) async fn run(ctx: &ServerContext, publication: &Mutex<()>) -> Result<()> {
    if ctx
        .env
        .log_device_for_partition(&ctx.partition_id)
        .is_none()
    {
        return Ok(());
    }
    let mut shutdown = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {}
        () = run_live(ctx, publication) => {}
    }
    Ok(())
}

async fn run_live(ctx: &ServerContext, publication: &Mutex<()>) {
    let mut worker = Worker::default();
    loop {
        if let Err(error) = worker.tick(ctx, publication).await {
            tracing::warn!(%error, partition = %ctx.partition_id, "SST compaction will retry");
        }
        ctx.env.clock().sleep(POLL_INTERVAL).await;
    }
}

#[derive(Default)]
struct Worker<'a> {
    owner: Option<(OwnerStore, Epoch)>,
    checked_base: u64,
    pending: Option<DocumentCompaction<'a, ServerEnv>>,
    adoption: Option<PublishedBase>,
}

impl<'a> Worker<'a> {
    async fn tick(&mut self, ctx: &'a ServerContext, publication: &Mutex<()>) -> Result<()> {
        let Some(owner) = ctx.owner_store().await else {
            *self = Self::default();
            return Ok(());
        };
        let documents = owner.lock().await;
        let head = documents.owner().head();
        let promise = documents.owner().local_replica().watch_promise();
        if head.tier_profile != TierProfile::Full
            || head.owner_node_epoch == 0
            || head.epoch != *promise.borrow()
        {
            *self = Self::default();
            return Ok(());
        }
        let Some(capture) = documents.capture_fold() else {
            *self = Self::default();
            return Ok(());
        };
        self.select_owner(&owner, head.epoch);
        if self.adoption.is_some() {
            return Ok(self.resume_adoption(ctx, &owner, documents).await?);
        }
        let base = documents.base_manifest_version();
        drop(documents);
        let plan = self.prepare(ctx, &capture, base).await?;
        self.adoption = self.publish_turn(ctx, publication, &owner, plan).await?;
        if self.adoption.is_some() {
            self.resume_adoption(ctx, &owner, owner.lock().await)
                .await?;
        }
        Ok(())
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

    async fn prepare(
        &mut self,
        ctx: &'a ServerContext,
        capture: &CommittedFold,
        base: u64,
    ) -> Result<Option<PreparedDocumentCompaction<'a, ServerEnv>>, FoldError> {
        if self.pending.is_some() || base <= self.checked_base {
            return Ok(None);
        }
        // Overlapping rewrites leave replacement bytes in storage until lineage GC.
        let plan = capture
            .prepare_compaction_promotion(ctx.env.as_ref())
            .await?;
        if plan.is_none() {
            // Eligibility can only change with a new base.
            self.checked_base = base;
        }
        Ok(plan)
    }

    async fn publish_turn(
        &mut self,
        ctx: &ServerContext,
        publication: &Mutex<()>,
        owner: &OwnerStore,
        plan: Option<PreparedDocumentCompaction<'a, ServerEnv>>,
    ) -> Result<Option<PublishedBase>> {
        if self.pending.is_none() && plan.is_none() {
            return Ok(None);
        }
        let outcome = bounded_publication_turn(publication, async {
            if !base_adoption::is_active(ctx, owner).await {
                *self = Self::default();
                return Ok(None);
            }
            if let Some(plan) = plan {
                self.pending = Some(plan.reserve().await?);
            }
            self.publish().await
        })
        .await
        .context("SST compaction publication timed out")?;
        Ok(outcome?)
    }

    async fn publish(&mut self) -> Result<Option<PublishedBase>, FoldError> {
        let Some(pending) = &mut self.pending else {
            return Ok(None);
        };
        match pending.publish().await {
            Ok(published) => {
                self.pending = None;
                Ok(Some(published))
            }
            Err(error) => {
                if superseded(pending, &error).await? {
                    self.pending = None;
                }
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
        let Some(published) = &self.adoption else {
            return Ok(());
        };
        let outcome = base_adoption::resume(ctx, owner, documents, published).await?;
        if matches!(outcome, FoldAdoption::Installed | FoldAdoption::Rejected) {
            self.adoption = None;
        }
        Ok(())
    }
}

async fn bounded_publication_turn<T>(
    publication: &Mutex<()>,
    attempt: impl Future<Output = T>,
) -> Result<T, tokio::time::error::Elapsed> {
    let _permit = publication.lock().await;
    // A timed-out future releases the queue slot. The worker retains any acquired
    // reservation and its record of a publication CAS dispatched before cancellation.
    tokio::time::timeout(PUBLICATION_TIMEOUT, attempt).await
}

async fn superseded(
    pending: &DocumentCompaction<'_, ServerEnv>,
    error: &FoldError,
) -> Result<bool, FoldError> {
    let FoldError::Compaction(CompactionError::Manifest(error)) = error else {
        return Ok(false);
    };
    match error {
        ManifestError::Conflict
        | ManifestError::Fenced(_)
        | ManifestError::ReplicaPromise(_)
        | ManifestError::Coordination(
            CoordError::HeadNotFound(_) | CoordError::SupersededBoot { .. },
        ) => Ok(true),
        ManifestError::Ambiguous(_) => pending.reservation_superseded().await,
        _ => Ok(false),
    }
}

#[cfg(test)]
mod tests;
