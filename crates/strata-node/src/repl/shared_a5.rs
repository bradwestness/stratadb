//! Cuts over an activated protected owner to the shared archive for A5.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rand::RngCore;
use strata_substrate::{Env, Epoch, LogDevice, LogPoint, LogPosition, LogReplayAnchor, StoreError};
use tokio::sync::Mutex;

use crate::doc::JournalUploadQueue;

use crate::archive::{CheckpointRetentionPolicy, TakeoverSnapshot, previous_activation};
use crate::coord::head_store::cas_update_head_checked;
use crate::coord::{
    A5ArchiveMode, CoordError, HeadCasOutcome, PartitionHead, load_head_for_readback,
};
use crate::object_io::ArchiveReadback;

use super::archive_commit::StagedArchiveScope;
use super::degraded::verify_authority;
use super::recovery_anchor::verify_startup_claim_checkpoint;
use super::replica_replay::with_cutover_anchor;
use super::{PartitionOwner, ReplError, staged_authority};

impl PartitionOwner {
    /// Sets the retention policy for proving a reclaimed cut before switching to shared A5.
    /// Without this configuration only the head's retention class is trusted for that proof.
    #[must_use]
    pub fn with_cutover_retention(mut self, policy: Arc<CheckpointRetentionPolicy>) -> Self {
        self.cutover_retention = Some(policy);
        self
    }

    /// Enables shared-only A5 after the first staged activation proves the journal prefix.
    ///
    /// Run this queue independently of the owner, with a continuously protected
    /// primary store and matching journal and boot. Every eligible reader and writer
    /// must support the shared A5 head format before using this option.
    ///
    /// # Errors
    /// Fails if the local replica is fenced or the activation barrier has been released for trim.
    pub async fn with_shared_a5_archive(
        mut self,
        queue: Arc<Mutex<JournalUploadQueue>>,
    ) -> Result<Self, ReplError> {
        self.attach_shared_a5_archive(queue).await?;
        Ok(self)
    }

    pub(crate) async fn attach_shared_a5_archive(
        &mut self,
        queue: Arc<Mutex<JournalUploadQueue>>,
    ) -> Result<(), ReplError> {
        self.configure_staged_archive(
            staged_authority::StagedArchive::Protected {
                queue,
                enable_shared_a5: true,
            },
            self.head.epoch,
        )
        .await
    }

    pub(super) async fn enable_configured_shared_a5<E: Env>(
        &mut self,
        env: &E,
    ) -> Result<(), ReplError> {
        if self.head.degraded
            && !self.head.uses_shared_a5()
            && self
                .staged_archive
                .as_ref()
                .is_some_and(staged_authority::StagedArchive::enables_shared_a5)
        {
            // A staged head is already durable, but serving must wait for
            // cutover even if this recovery attempt errors or is cancelled.
            self.set_ready(false);
            let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
            self.check_local_not_fenced(log).await?;
            Box::pin(self.cut_over_shared_a5(env, log)).await?;
            self.set_ready(true);
        }
        Ok(())
    }

    pub(super) async fn verify_shared_successor<E: Env>(
        &self,
        env: &E,
        proposed: &PartitionHead,
    ) -> Result<(), ReplError> {
        let epoch = proposed.epoch;
        let archive = self
            .staged_archive
            .as_ref()
            .ok_or(ReplError::StagedArchiveRequired { epoch })?;
        let boot = env
            .local_node_epoch(&self.node_id)
            .filter(|boot| {
                proposed.owner_node_epoch == 0 || boot.get() == proposed.owner_node_epoch
            })
            .ok_or(ReplError::ActivationIncarnation { epoch })?;
        staged_authority::verify_admission(
            env,
            archive.queue(),
            proposed,
            &self.node_id,
            boot,
            Some(epoch),
        )
        .await
    }

    pub(super) async fn verify_shared_regrow_fallback<E: Env>(
        &self,
        env: &E,
        proposed: &PartitionHead,
        watermark: LogPoint,
    ) -> Result<(), ReplError> {
        let epoch = self.head.epoch;
        let boot = env
            .local_node_epoch(&self.node_id)
            .filter(|boot| boot.get() == self.head.owner_node_epoch)
            .ok_or(ReplError::ActivationIncarnation { epoch })?;
        let archive = self
            .staged_archive
            .as_ref()
            .ok_or(ReplError::StagedArchiveRequired { epoch })?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let promised_epoch = self.local_replica.fence_epoch(log, epoch).await?;
        if promised_epoch > epoch {
            return Err(ReplError::Fenced { promised_epoch });
        }
        require_durable_watermark(log, watermark, epoch).await?;
        staged_authority::verify_admission(
            env,
            archive.queue(),
            proposed,
            &self.node_id,
            boot,
            Some(proposed.epoch),
        )
        .await
    }

    pub(super) async fn verify_pending_shared_regrow_prefix<E: Env>(
        &self,
        env: &E,
        log: &E::Log,
    ) -> Result<(), ReplError> {
        let head = &self.head;
        let missing = || CoordError::SealedRecoveryRequired { epoch: head.epoch };
        let previous = previous_activation(env.primary_store(), head)
            .await?
            .filter(|entry| {
                entry.a5_archive_mode == A5ArchiveMode::Shared
                    && entry.node_id == head.owner
                    && entry.node_epoch == head.owner_node_epoch
            })
            .ok_or_else(missing)?;
        let position = previous
            .last_position
            .filter(|position| position.0.checked_add(1) == Some(head.pending_archive_next_seq()))
            .ok_or_else(missing)?;
        require_durable_watermark(
            log,
            LogPoint {
                position,
                epoch: previous.partition_epoch,
            },
            head.epoch,
        )
        .await
    }

    /// Irreversibly switches degraded A5 commits to verified shared receipts.
    ///
    /// The owner must have a protected staged uploader, and the caller must
    /// keep the primary stream protected continuously. All eligible
    /// readers and writers must understand the shared revision before enabling it.
    /// Returns whether this call published the cutover.
    pub async fn enable_shared_a5<E: Env>(&mut self, env: &E) -> Result<bool, ReplError> {
        self.require_ready_not_fenced(env).await?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        self.cut_over_shared_a5(env, log).await
    }

    async fn cut_over_shared_a5<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<bool, ReplError> {
        let target = self.commit_index;
        let latest =
            verify_authority(env, &self.head, &self.node_id, target, self.store_check()).await;
        let (head, token) = self.map_fenced(latest)?;
        let archive = self
            .staged_archive
            .as_ref()
            .filter(|archive| archive.requires_binding())
            .cloned()
            .ok_or(ReplError::StagedArchiveRequired { epoch: head.epoch })?;
        verify_cutover_prefix(&head, target, self.local_replica.last_point().await)?;
        let next = if head.uses_shared_a5() {
            None
        } else {
            Some(head.next_enable_shared_a5(env.with_rng(RngCore::next_u64))?)
        };
        self.set_head(head, token);
        let verified = Box::pin(self.verify_staged_archive(env, &archive, target)).await;
        let scope = self.map_fenced(verified)?;
        let Some(next) = next else {
            StagedArchiveScope::verify_boot(Some(scope), env, &self.node_id).await?;
            return Ok(false);
        };
        let anchor = self.verify_archived_cutover_base(env, log).await?;
        self.publish_shared_cutover(env, log, &next, scope, anchor.as_ref())
            .await
    }

    async fn verify_archived_cutover_base<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<Option<LogReplayAnchor>, ReplError> {
        let checkpoint = self
            .local_replica
            .reclaimed_cutover_checkpoint(log, &self.head)
            .await;
        let Some((anchor, cut)) = self.map_fenced(checkpoint)? else {
            return Ok(None);
        };
        let readback =
            ArchiveReadback::new(env.primary_store(), env.clock(), Duration::from_secs(10));
        let default;
        let policy = if let Some(policy) = self.cutover_retention.as_deref() {
            policy
        } else {
            default =
                CheckpointRetentionPolicy::new([self.head.retention_class].into(), BTreeMap::new());
            &default
        };
        let snapshot =
            TakeoverSnapshot::from_claim(&readback, self.head.clone(), self.head_token.clone())
                .with_checkpoint_retention(Some(policy));
        if let Err(err) =
            verify_startup_claim_checkpoint(log, &self.local_replica, &snapshot, &cut, &cut).await
        {
            self.check_local_not_fenced(log).await?;
            let (head, token) = load_head_for_readback(&readback, &self.head.partition_id).await?;
            if token != self.head_token {
                self.set_ready(false);
                return Err(CoordError::EpochConflict {
                    current: head.epoch,
                    current_owner: head.owner,
                }
                .into());
            }
            return Err(if err.is_store_outage() {
                ReplError::Store(StoreError::Unavailable(err.to_string()))
            } else {
                ReplError::SharedCutoverArchive(Box::new(err))
            });
        }
        Ok(Some(anchor))
    }

    async fn publish_shared_cutover<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        next: &PartitionHead,
        scope: StagedArchiveScope,
        reclaimed: Option<&LogReplayAnchor>,
    ) -> Result<bool, ReplError> {
        let token = self.head_token.clone();
        let outcome = cas_update_head_checked(env.primary_store(), &token, next, async || {
            self.check_local_not_fenced(log).await?;
            StagedArchiveScope::verify_boot(Some(scope), env, &self.node_id).await?;
            if let Some(expected) = reclaimed {
                let verified = verify_cutover_anchor(log, self.head.epoch, expected).await;
                self.map_fenced(verified)?;
            }
            Ok::<(), ReplError>(())
        })
        .await;
        match outcome {
            Ok(HeadCasOutcome::Committed { head, token }) => {
                self.set_head(head, token);
                Ok(true)
            }
            Ok(HeadCasOutcome::Conflict { current, .. }) => {
                self.set_ready(false);
                Err(CoordError::EpochConflict {
                    current: current.epoch,
                    current_owner: current.owner,
                }
                .into())
            }
            Err(err @ ReplError::Coord(CoordError::AmbiguousWrite(_))) => {
                // Reconcile the authoritative mode before staging another mutation.
                self.set_ready(false);
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}

pub(super) async fn verify_cutover_anchor(
    log: &impl LogDevice,
    epoch: Epoch,
    expected: &LogReplayAnchor,
) -> Result<(), ReplError> {
    with_cutover_anchor(log, epoch, |live| {
        if live.as_ref() == Some(expected) {
            Ok(())
        } else {
            Err(ReplError::ReplayAnchorChanged)
        }
    })
    .await
}

async fn require_durable_watermark(
    log: &impl LogDevice,
    watermark: LogPoint,
    epoch: Epoch,
) -> Result<(), ReplError> {
    if !log
        .read(watermark.position, 1)
        .await?
        .first()
        .is_some_and(|entry| entry.position == watermark.position && entry.epoch == watermark.epoch)
    {
        return Err(CoordError::SealedRecoveryRequired { epoch }.into());
    }
    Ok(())
}

fn verify_cutover_prefix(
    head: &PartitionHead,
    committed: LogPosition,
    local: LogPoint,
) -> Result<(), CoordError> {
    if head.acknowledged_a5_position() != Some(committed)
        || local.epoch != head.epoch
        || local.position != committed
    {
        return Err(CoordError::InvalidTransition(
            "shared archive cutover requires the exact committed local prefix".into(),
        ));
    }
    Ok(())
}
