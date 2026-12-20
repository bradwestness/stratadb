//! Synchronous staging of degraded journal entries before A5 publication.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{Clock, Env, Epoch, LogEntry, LogPoint, LogPosition};
use tokio::sync::Mutex;

use super::degraded::{upload_degraded_range, verify_authority, verify_degraded_authority};
use super::staged_authority::StagedArchive;
use super::stle::journal_metadata;
use super::{PartitionOwner, ReplError};
use crate::coord::liveness::require_current_boot;
use crate::coord::{A5ArchiveMode, CoordError, PartitionHead, RetentionClass};
use crate::doc::{ArchiveJournal, DocError, JournalUploadError, JournalUploadQueue};

const STAGED_ARCHIVE_BUDGET: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
pub(super) struct StagedArchiveScope {
    generation: u64,
    retention_class: RetentionClass,
    shared_only: bool,
    boot: NonZeroU64,
    check_boot: bool,
}

impl StagedArchiveScope {
    pub(super) fn publication_mode(scope: Option<Self>) -> A5ArchiveMode {
        match scope {
            Some(Self {
                shared_only: true, ..
            }) => A5ArchiveMode::Shared,
            Some(_) => A5ArchiveMode::Staged,
            None => A5ArchiveMode::Legacy,
        }
    }

    fn for_head<E: Env>(
        env: &E,
        head: &PartitionHead,
        check_boot: bool,
    ) -> Result<Self, ReplError> {
        let boot = env
            .local_node_epoch(&head.owner)
            .ok_or(ReplError::ActivationIncarnation { epoch: head.epoch })?;
        let scope = Self {
            generation: head.generation,
            retention_class: head.retention_class,
            shared_only: head.uses_shared_a5(),
            boot,
            check_boot,
        };
        if scope.matches(head) {
            Ok(scope)
        } else {
            Err(ReplError::ActivationIncarnation { epoch: head.epoch })
        }
    }

    pub(super) async fn verify_boot<E: Env>(
        scope: Option<Self>,
        env: &E,
        node_id: &str,
    ) -> Result<(), CoordError> {
        if let Some(Self {
            boot,
            check_boot: true,
            ..
        }) = scope
        {
            require_current_boot(env.primary_store(), node_id, boot).await?;
        }
        Ok(())
    }

    pub(super) fn matches(self, head: &PartitionHead) -> bool {
        head.degraded
            && self.generation == head.generation
            && self.retention_class == head.retention_class
            && self.shared_only == head.uses_shared_a5()
            && (head.owner_node_epoch == self.boot.get()
                || !head.activated && head.owner_node_epoch == 0)
    }
}

impl PartitionOwner {
    pub(super) fn require_staged_archive_mode(&self) -> Result<(), ReplError> {
        require_archive_mode(&self.head, self.staged_archive.is_some())
    }

    pub(super) async fn degraded_read_index<E: Env>(
        &mut self,
        env: &E,
    ) -> Result<LogPosition, ReplError> {
        let target = self.commit_index;
        let result = verify_degraded_authority(env, &self.head, &self.node_id, target).await;
        let (current, _) = self.map_fenced(result)?;
        self.verify_owner_boot(env, current.owner_node_epoch)
            .await?;
        require_archive_mode(&current, self.staged_archive.is_some())?;
        if current.acknowledged_a5_position() > Some(target) {
            self.set_ready(false);
            return Err(ReplError::EpochNotActivated {
                epoch: self.head.epoch,
            });
        }
        Ok(target)
    }

    pub(super) async fn verify_owner_boot<E: Env>(
        &mut self,
        env: &E,
        owner_node_epoch: u64,
    ) -> Result<(), ReplError> {
        let Some(boot) = NonZeroU64::new(self.head.owner_node_epoch) else {
            return Ok(());
        };
        if owner_node_epoch != boot.get()
            || env
                .local_node_epoch(&self.node_id)
                .is_some_and(|local| local != boot)
        {
            self.step_down();
            return Err(ReplError::SteppedDown);
        }
        let result = require_current_boot(env.primary_store(), &self.node_id, boot).await;
        self.map_fenced(result.map_err(ReplError::from))
    }

    /// Requires a staged segment receipt before degraded activation and A5 commits.
    /// Use the partition's existing journal queue in its continuously protected primary stream.
    /// The collector and uploader must make progress independently of the partition owner.
    /// Legacy A5 objects remain part of this commit path for restart compatibility.
    ///
    /// # Errors
    /// Fails if the local replica is fenced or the activation barrier has been released for trim.
    pub async fn with_staged_archive(
        mut self,
        queue: Arc<Mutex<JournalUploadQueue>>,
    ) -> Result<Self, ReplError> {
        self.attach_staged_archive(queue).await?;
        Ok(self)
    }

    pub(crate) async fn attach_staged_archive(
        &mut self,
        queue: Arc<Mutex<JournalUploadQueue>>,
    ) -> Result<(), ReplError> {
        self.configure_staged_archive(StagedArchive::Configured(queue), self.head.epoch)
            .await
    }

    /// Attaches a staged queue for startup. A new boot reserves the successor epoch
    /// so it can stage its new barrier even if the previous barrier was reclaimed.
    /// The current boot can reuse a queue that covers an adopted staged cut.
    ///
    /// # Errors
    /// Fails if startup cannot reserve its activation barrier for staging.
    pub async fn with_startup_archive<E: Env>(
        mut self,
        env: &E,
        queue: Arc<Mutex<JournalUploadQueue>>,
        shared_only: bool,
    ) -> Result<Self, ReplError> {
        let epoch = if self.restart_boot(env).is_some() {
            Epoch(
                self.head
                    .epoch
                    .0
                    .checked_add(1)
                    .ok_or_else(|| CoordError::InvalidTransition("epoch overflow".into()))?,
            )
        } else {
            self.head.epoch
        };
        let archive = if shared_only {
            StagedArchive::Protected {
                queue,
                enable_shared_a5: true,
            }
        } else {
            StagedArchive::Configured(queue)
        };
        // An admitted trim can publish before this controller observes the new base.
        if epoch == self.head.epoch
            && self.head.activated
            && self.head.a5_archive_mode() == A5ArchiveMode::Staged
        {
            let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
            self.local_replica.resync(log).await?;
        }
        let cut = self.local_replica.replay_base().await;
        if let Some(barrier) = self.head.covered_staged_activation_barrier(cut)
            && epoch == self.head.epoch
        {
            self.protect_reclaimed_staged_archive(env, &archive, barrier, cut)
                .await?;
            self.staged_archive = Some(archive);
            self.staged_archive_min_epoch = epoch;
        } else {
            self.configure_staged_archive(archive, epoch).await?;
        }
        Ok(self)
    }

    pub(super) async fn protect_reclaimed_staged_archive(
        &self,
        env: &impl Env,
        archive: &StagedArchive,
        barrier: LogPoint,
        cut: LogPoint,
    ) -> Result<(), ReplError> {
        let boot = StagedArchiveScope::for_head(env, &self.head, true)?.boot;
        require_current_boot(env.primary_store(), &self.node_id, boot).await?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let queue = archive.queue().lock().await;
        queue
            .verify_bound_cut(env, &self.head, cut)
            .map_err(|err| ReplError::StagedArchiveAdmission(Box::new(err)))?;
        self.local_replica
            .protect_reclaimed_staged_barrier(log, &self.head, barrier.position, cut)
            .await
    }

    pub(super) async fn configure_staged_archive(
        &mut self,
        archive: StagedArchive,
        epoch: Epoch,
    ) -> Result<(), ReplError> {
        self.local_replica
            .protect_staged_archive_barrier(&self.head, epoch)
            .await?;
        self.staged_archive = Some(archive);
        self.staged_archive_min_epoch = epoch;
        Ok(())
    }

    pub(super) fn require_staged_archive_admission(
        &self,
        local_tip: LogPosition,
        entries: &[LogEntry],
    ) -> Result<(), ReplError> {
        self.require_staged_archive_mode()?;
        if self.staged_archive.is_none() {
            return Ok(());
        }
        if self.head.degraded && local_tip > self.commit_index {
            return Err(ReplError::QuorumFailed {
                position: local_tip,
                reason: "staged archive prefix requires reconciliation before the next append"
                    .into(),
            });
        }
        // Check the journal metadata before persisting data, including at RF 2
        // where a later shrink can stage these same entries.
        for entry in entries {
            journal_metadata(entry).map_err(|err| {
                ReplError::InvalidRequest(format!(
                    "mutation at position {} cannot be archived: {err}",
                    entry.position.0
                ))
            })?;
        }
        Ok(())
    }

    /// Publishes the uploaded prefix under the same head version that a takeover
    /// must supersede. A claimant using an earlier scan must lose its CAS.
    pub(super) async fn upload_and_acknowledge_degraded<E: Env>(
        &mut self,
        env: &E,
        position: LogPosition,
    ) -> Result<Option<StagedArchiveScope>, ReplError> {
        let generation = self.head.generation;
        let incarnation = self.head.owner_node_epoch;
        let stage_scope = {
            let upload = self.upload_and_verify_degraded(env, position).await?;
            if let Some(scope) = upload.stage_scope {
                self.set_head(upload.head, upload.token);
                if !scope.matches(&self.head) {
                    self.set_ready(false);
                    return Err(CoordError::InvalidTransition(
                        "A5 acknowledgement belongs to a different staged archive stream".into(),
                    )
                    .into());
                }
            }
            upload.stage_scope
        };
        if self.head.acknowledged_a5_position() < Some(position) {
            self.record_a5_attempt(env, position);
        }
        let node_id = self.node_id.clone();
        let verify_receipt = |head: &PartitionHead| {
            verify_a5_receipt_scope(head, generation, incarnation, stage_scope)
        };
        self.cas_same_epoch_head_update(
            env,
            |head| {
                verify_receipt(head).is_ok() && head.acknowledged_a5_position() >= Some(position)
            },
            |head, nonce| {
                verify_receipt(head)?;
                head.next_acknowledge_a5(nonce, position)
            },
            || StagedArchiveScope::verify_boot(stage_scope, env, &node_id),
        )
        .await?;
        if stage_scope.is_some() && self.head.acknowledged_a5_position() > Some(position) {
            self.set_ready(false);
        }
        Ok(stage_scope)
    }

    pub(super) async fn upload_and_verify_degraded<E: Env>(
        &mut self,
        env: &E,
        target_pos: LogPosition,
    ) -> Result<VerifiedDegradedUpload, ReplError> {
        self.require_staged_archive_mode()?;
        let stage_scope = if let Some(queue) = &self.staged_archive {
            let staged = Box::pin(self.verify_staged_archive(env, queue, target_pos)).await;
            Some(self.map_fenced(staged)?)
        } else {
            None
        };
        let check = self.store_check();
        if !self.head.uses_shared_a5() {
            let upload_res = upload_degraded_range(
                env,
                &self.head.partition_id,
                self.head.epoch,
                &self.local_replica,
                &mut self.degraded_uploaded_pos,
                target_pos,
                check,
            )
            .await;
            self.map_fenced(upload_res)?;
        }
        if stage_scope.is_some() {
            let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
            self.check_local_not_fenced(log).await?;
        }
        let post = verify_authority(env, &self.head, &self.node_id, target_pos, check).await;
        let (head, token) = self.map_fenced(post)?;
        require_archive_mode(&head, stage_scope.is_some())?;
        Ok(VerifiedDegradedUpload {
            stage_scope,
            head,
            token,
        })
    }

    pub(super) async fn stage_activation<E: Env>(
        &mut self,
        env: &E,
        barrier: LogPosition,
    ) -> Result<Option<StagedArchiveScope>, ReplError> {
        if !self.head.degraded {
            return Ok(None);
        }
        let upload = self.upload_and_verify_degraded(env, barrier).await?;
        if barrier.0 > self.commit_index.0.saturating_add(1) {
            self.record_a5_attempt(env, barrier);
        }
        Ok(upload.stage_scope)
    }

    pub(super) async fn verify_staged_archive<E: Env>(
        &self,
        env: &E,
        archive: &StagedArchive,
        target_pos: LogPosition,
    ) -> Result<StagedArchiveScope, ReplError> {
        if self.head.epoch < self.staged_archive_min_epoch {
            return Err(ReplError::EpochNotActivated {
                epoch: self.staged_archive_min_epoch,
            });
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let binding = archive.requires_binding() || self.head.uses_shared_a5();
        let scope = StagedArchiveScope::for_head(env, &self.head, binding)?;
        // Activation publishes the boot stamp along with the new barrier for an initial claim.
        let mut head = self.head.clone();
        head.owner_node_epoch = scope.boot.get();
        let barrier = if head.activated {
            head.owner_history
                .get(&head.epoch.0)
                .and_then(|entry| entry.first_position)
                .ok_or(ReplError::EpochNotActivated { epoch: head.epoch })?
        } else {
            target_pos
        };
        let target = LogPoint {
            epoch: head.epoch,
            position: target_pos,
        };
        let source = ArchiveJournal::staged(&head, barrier, target)
            .map_err(|err| map_archive_failure(target_pos, err.into()))?;
        let upload = async {
            let mut queue = archive.queue().lock().await;
            if binding {
                queue.verify_takeover_stream(env, &head, &head.owner, scope.boot.get())?;
            }
            if queue
                .verify_resumed_staged(log, &self.local_replica, &head, barrier, &source)
                .await?
            {
                return Ok(());
            }
            let waiter = queue
                .queue_staged(log, &self.local_replica, &source)
                .await?;
            drop(queue);
            waiter.wait().await?;
            Ok(())
        };
        tokio::select! {
            biased;
            () = env.clock().sleep(STAGED_ARCHIVE_BUDGET) => Err(ReplError::StagedArchiveTimeout { position: target_pos }),
            result = upload => result.map(|()| scope).map_err(|err| map_archive_failure(target_pos, err)),
        }
    }
}

fn require_archive_mode(head: &PartitionHead, staged: bool) -> Result<(), ReplError> {
    if !staged && (head.uses_shared_a5() || head.a5_archive_mode().requires_shared_receipt()) {
        return Err(ReplError::StagedArchiveRequired { epoch: head.epoch });
    }
    Ok(())
}

fn verify_a5_receipt_scope(
    head: &PartitionHead,
    generation: u64,
    incarnation: u64,
    scope: Option<StagedArchiveScope>,
) -> Result<(), CoordError> {
    require_archive_mode(head, scope.is_some())
        .map_err(|err| CoordError::InvalidTransition(err.to_string()))?;
    if head.generation != generation || head.owner_node_epoch != incarnation {
        return Err(CoordError::InvalidTransition(
            "A5 acknowledgement belongs to a different owner incarnation".into(),
        ));
    }
    if scope.is_some_and(|scope| !scope.matches(head)) {
        return Err(CoordError::InvalidTransition(
            "A5 acknowledgement belongs to a different staged archive stream".into(),
        ));
    }
    Ok(())
}

pub(super) struct VerifiedDegradedUpload {
    pub(super) stage_scope: Option<StagedArchiveScope>,
    pub(super) head: PartitionHead,
    pub(super) token: strata_substrate::VersionToken,
}

fn map_archive_failure(position: LogPosition, error: JournalUploadError) -> ReplError {
    match error {
        JournalUploadError::Journal(DocError::Repl(err)) => err,
        err => ReplError::QuorumFailed {
            position,
            reason: format!("staged archive confirmation failed: {err}"),
        },
    }
}
