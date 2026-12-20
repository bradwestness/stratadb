//! Finalizes a degraded takeover after reconstructing its journal.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use rand::RngCore;
use strata_substrate::{Clock, Env, LogPoint, LogPosition, ObjectStore, VersionToken};

use crate::archive::{FencedReplayError, TakeoverSnapshot};
use crate::coord::head::SealedRecoveryAnchor;
use crate::coord::liveness::require_current_boot;
use crate::coord::takeover::confirm_takeover_fence;
use crate::coord::{A5ArchiveMode, CoordError, HeadCasOutcome, PartitionHead};

use super::archive_commit::StagedArchiveScope;
use super::degraded::verify_authority;
use super::failover::FencedTakeoverPlan;
use super::fenced_restore::{
    FencedRestoreError, FencedRestoreOutcome, VerifiedPrefix, preflight_restore,
    uses_planned_sources, verify_activation_uploads, write_restore,
};
use super::quorum_recovery::epoch_barrier_entry;
use super::{PartitionOwner, ReplError};
use super::{recovery_anchor, staged_authority};

impl PartitionOwner {
    pub(super) async fn activate_from_sealed_archive<E: Env>(
        &mut self,
        env: &E,
        recovery: &FencedTakeoverPlan<'_, E::PrimaryStore>,
        verified_prefix: Option<Arc<VerifiedPrefix>>,
        checkpoint: Option<SealedRecoveryAnchor>,
    ) -> Result<LogPosition, FencedRestoreError> {
        let node_epoch = env
            .local_node_epoch(&self.node_id)
            .filter(|epoch| epoch.get() == self.head.owner_node_epoch)
            .ok_or(FencedRestoreError::BootIncarnation)?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let (snapshot, prefix) = self
            .prepare_sealed_restore(env, recovery, log, verified_prefix, checkpoint)
            .await?;
        let outcome = write_restore(
            &snapshot,
            recovery.sources,
            &self.local_replica,
            log,
            &prefix,
        )
        .await?;
        verify_activation_uploads(&snapshot, &self.local_replica, outcome.barrier).await?;
        snapshot.verify_current().await?;
        prefix.verify_attachment(log)?;
        let mode = self
            .upload_sealed_barrier(env, log, outcome.barrier)
            .await?;

        // The sealed replay was verified for this exact head. Reusing it with
        // a refreshed token could activate a different recovery plan.
        let next = self
            .head
            .next_activate_with_node_epoch(
                env.with_rng(RngCore::next_u64),
                Some(outcome.barrier),
                Some(node_epoch),
                mode,
            )
            .map_err(ReplError::from)?;
        self.record_a5_attempt(env, outcome.barrier);
        self.commit_sealed_activation(env, &snapshot, &prefix, &next, node_epoch, outcome)
            .await?;
        self.finish_activation(outcome.barrier, outcome.archived_through.position)
            .await;
        Ok(outcome.barrier)
    }

    async fn commit_sealed_activation<E: Env>(
        &mut self,
        env: &E,
        snapshot: &TakeoverSnapshot<'_, E::PrimaryStore>,
        prefix: &VerifiedPrefix,
        next: &PartitionHead,
        node_epoch: NonZeroU64,
        outcome: FencedRestoreOutcome,
    ) -> Result<(), FencedRestoreError> {
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        match snapshot
            .commit_takeover_checked(next, async || {
                if self.protected_staged_queue().is_some() {
                    self.check_local_not_fenced(log).await?;
                    require_current_boot(env.primary_store(), &self.node_id, node_epoch).await?;
                }
                prefix.verify_activation_attachment(log, self.head.epoch)
            })
            .await
        {
            Ok(HeadCasOutcome::Committed { head, token }) => self.set_head(head, token),
            Ok(HeadCasOutcome::Conflict { .. }) => {
                return Err(FencedReplayError::HeadChanged.into());
            }
            Err(ReplError::Coord(CoordError::AmbiguousWrite(_)))
                if needs_sealed_activation_receipt(next)
                    && self.local_replica.replay_base().await.position.0 != 0 =>
            {
                let barrier = epoch_barrier_entry(&self.head, outcome.archived_through)?;
                let token = resolve_sealed_activation(snapshot, next, env.clock(), async || {
                    require_current_boot(env.primary_store(), &self.node_id, node_epoch).await?;
                    prefix
                        .verify_activation_barrier(log, &self.local_replica, &barrier)
                        .await
                })
                .await?;
                self.set_head(next.clone(), token);
            }
            Err(err) => return Err(err.into()),
        }
        prefix.verify_activation_attachment(log, self.head.epoch)?;
        Ok(())
    }

    async fn upload_sealed_barrier<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        barrier: LogPosition,
    ) -> Result<A5ArchiveMode, FencedRestoreError> {
        verify_authority(env, &self.head, &self.node_id, barrier, self.store_check()).await?;
        let uploaded = self.upload_and_verify_degraded(env, barrier).await?;
        if uploaded.stage_scope.is_some()
            && (uploaded.token != self.head_token || uploaded.head != self.head)
        {
            return Err(FencedReplayError::HeadChanged.into());
        }
        self.check_local_not_fenced(log).await?;
        Ok(StagedArchiveScope::publication_mode(uploaded.stage_scope))
    }

    pub(super) async fn prepare_sealed_restore<'a, E: Env>(
        &mut self,
        env: &'a E,
        recovery: &FencedTakeoverPlan<'a, E::PrimaryStore>,
        log: &E::Log,
        verified_prefix: Option<Arc<VerifiedPrefix>>,
        checkpoint: Option<SealedRecoveryAnchor>,
    ) -> Result<(TakeoverSnapshot<'a, E::PrimaryStore>, Arc<VerifiedPrefix>), FencedRestoreError>
    {
        let store = env.primary_store();
        let mut snapshot =
            TakeoverSnapshot::from_claim(store, self.head.clone(), self.head_token.clone())
                .with_checkpoint_retention(recovery.snapshot.checkpoint_retention);
        snapshot
            .checkpoint_plan
            .clone_from(&recovery.checkpoint_plan);
        snapshot.verify_current().await?;
        confirm_takeover_fence(store, &self.head)
            .await
            .map_err(ReplError::from)?;
        // An interrupted append may have reached disk before updating the replica cache.
        let promised_epoch = self.local_replica.sync_promised_epoch(log).await?;
        if promised_epoch > self.head.epoch {
            return Err(ReplError::Fenced { promised_epoch }.into());
        }
        let base = self.local_replica.replay_base().await;
        let reclaimed_base =
            (base.position.0 != 0 && uses_planned_sources(recovery.sources)).then_some(base);
        let checkpoint = match checkpoint {
            None if reclaimed_base.is_none() => {
                recovery_anchor::capture(log, &self.local_replica, &snapshot, recovery.anchor)
                    .await?
            }
            checkpoint => checkpoint,
        };
        let (prefix, uploaded) = preflight_restore(
            &snapshot,
            recovery.sources,
            &self.local_replica,
            log,
            recovery.anchor,
            true,
            verified_prefix,
        )
        .await?;
        if !self.head.uses_shared_a5() {
            prefix.require_legacy_coverage(uploaded)?;
        }
        self.verify_sealed_admission(env).await?;
        prefix
            .fence_checkpoint(
                log,
                &self.local_replica,
                &snapshot,
                self.head.epoch,
                checkpoint.as_ref(),
            )
            .await?;
        let snapshot = self
            .pin_restore_checkpoint(env, log, snapshot, &prefix, reclaimed_base, checkpoint)
            .await?;
        // Earlier uploads already back the reclaimed bytes that activation cannot re-upload.
        self.degraded_uploaded_pos = self.degraded_uploaded_pos.max(uploaded);
        Ok((snapshot, prefix))
    }

    async fn pin_restore_checkpoint<'a, E: Env>(
        &mut self,
        env: &'a E,
        log: &E::Log,
        snapshot: TakeoverSnapshot<'a, E::PrimaryStore>,
        prefix: &VerifiedPrefix,
        reclaimed_base: Option<LogPoint>,
        checkpoint: Option<SealedRecoveryAnchor>,
    ) -> Result<TakeoverSnapshot<'a, E::PrimaryStore>, FencedRestoreError> {
        let checkpoint = if checkpoint.is_none()
            && self.head.sealed_recovery_anchor.is_none()
            && let Some(base) = reclaimed_base
        {
            Some(
                prefix
                    .capture_reclaimed_checkpoint(log, &self.local_replica, &snapshot, base)
                    .await?,
            )
        } else {
            checkpoint
        };
        let needs_checkpoint = self.head.sealed_recovery_anchor.is_none() && checkpoint.is_some();
        if !self.head.sealed_recovery_required || needs_checkpoint {
            self.pin_sealed_claim(env, &snapshot, checkpoint).await?;
            let mut pinned = TakeoverSnapshot::from_claim(
                env.primary_store(),
                self.head.clone(),
                self.head_token.clone(),
            )
            .with_checkpoint_retention(snapshot.checkpoint_retention);
            pinned.checkpoint_plan = snapshot.checkpoint_plan;
            return Ok(pinned);
        }
        Ok(snapshot)
    }

    async fn verify_sealed_admission<E: Env>(&self, env: &E) -> Result<(), FencedRestoreError> {
        if let Some(queue) = self.protected_staged_queue() {
            let boot = env
                .local_node_epoch(&self.node_id)
                .filter(|boot| boot.get() == self.head.owner_node_epoch)
                .ok_or(FencedRestoreError::BootIncarnation)?;
            staged_authority::verify_admission(
                env,
                queue,
                &self.head,
                &self.node_id,
                boot,
                Some(self.head.epoch),
            )
            .await?;
        }
        Ok(())
    }

    async fn pin_sealed_claim<E: Env>(
        &mut self,
        env: &E,
        snapshot: &TakeoverSnapshot<'_, E::PrimaryStore>,
        checkpoint: Option<SealedRecoveryAnchor>,
    ) -> Result<(), FencedRestoreError> {
        // Preserve the boot stamp and pending floor. An ordinary replacement
        // must see the sealed requirement before replay can stage any entries.
        let mut next = self.head.clone();
        next.revision = next.revision.checked_add(1).ok_or_else(|| {
            ReplError::from(CoordError::InvalidTransition("revision overflow".into()))
        })?;
        next.write_nonce = env.with_rng(RngCore::next_u64);
        next.sealed_recovery_required = true;
        next.sealed_recovery_anchor = checkpoint.map(Box::new);
        match snapshot
            .commit_takeover_checked(&next, async || self.verify_sealed_admission(env).await)
            .await?
        {
            HeadCasOutcome::Committed { head, token } => {
                self.set_head(head, token);
                Ok(())
            }
            HeadCasOutcome::Conflict { .. } => Err(FencedReplayError::HeadChanged.into()),
        }
    }
}

fn needs_sealed_activation_receipt(next: &PartitionHead) -> bool {
    next.uses_shared_a5()
        || (next.a5_archive_mode() == A5ArchiveMode::Legacy && next.shared_a5_since_epoch.is_none())
}

async fn resolve_sealed_activation(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    next: &PartitionHead,
    clock: &impl Clock,
    verify: impl AsyncFn() -> Result<(), FencedRestoreError>,
) -> Result<VersionToken, FencedRestoreError> {
    // Keep the verified upload floor in this controller while the receipt is uncertain.
    // Reusing the original token and proposal also covers a delayed first PUT.
    loop {
        let result: Result<_, FencedRestoreError> = async {
            let (head, token) = match snapshot.commit_takeover_checked(next, &verify).await? {
                HeadCasOutcome::Committed { head, token }
                | HeadCasOutcome::Conflict {
                    current: head,
                    token,
                } => (head, token),
            };
            if &head != next {
                return Err(FencedReplayError::HeadChanged.into());
            }
            verify().await?;
            Ok(token)
        }
        .await;
        match result {
            Err(err) if err.is_store_outage() => clock.sleep(Duration::from_secs(1)).await,
            result => return result,
        }
    }
}
