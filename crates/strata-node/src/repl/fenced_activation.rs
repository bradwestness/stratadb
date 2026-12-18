//! Finalizes a degraded takeover after reconstructing its journal.

use std::sync::Arc;

use rand::RngCore;
use strata_substrate::{Env, LogPosition};

use crate::archive::{FencedReplayError, TakeoverSnapshot};
use crate::coord::head::SealedRecoveryAnchor;
use crate::coord::takeover::confirm_takeover_fence;
use crate::coord::{CoordError, HeadCasOutcome};

use super::degraded::verify_degraded_authority;
use super::failover::FencedTakeoverPlan;
use super::fenced_restore::{
    FencedRestoreError, VerifiedPrefix, preflight_restore, verify_activation_uploads, write_restore,
};
use super::recovery_anchor;
use super::{PartitionOwner, ReplError};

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
        verify_degraded_authority(env, &self.head, &self.node_id, outcome.barrier).await?;
        let _ = self
            .upload_and_verify_degraded(env, outcome.barrier)
            .await?;
        self.check_local_not_fenced(log).await?;

        // The sealed replay was verified for this exact head. Reusing it with
        // a refreshed token could activate a different recovery plan.
        let next = self
            .head
            .next_activate_with_node_epoch(
                env.with_rng(RngCore::next_u64),
                Some(outcome.barrier),
                Some(node_epoch),
            )
            .map_err(ReplError::from)?;
        self.record_a5_attempt(env, outcome.barrier);
        match snapshot
            .commit_takeover(&next)
            .await
            .map_err(ReplError::from)?
        {
            HeadCasOutcome::Committed { head, token } => {
                self.head = head;
                self.head_token = token;
            }
            HeadCasOutcome::Conflict { .. } => return Err(FencedReplayError::HeadChanged.into()),
        }
        self.finish_activation(outcome.barrier, outcome.archived_through.position)
            .await;
        Ok(outcome.barrier)
    }

    async fn prepare_sealed_restore<'a, E: Env>(
        &mut self,
        env: &'a E,
        recovery: &FencedTakeoverPlan<'_, E::PrimaryStore>,
        log: &E::Log,
        verified_prefix: Option<Arc<VerifiedPrefix>>,
        checkpoint: Option<SealedRecoveryAnchor>,
    ) -> Result<(TakeoverSnapshot<'a, E::PrimaryStore>, Arc<VerifiedPrefix>), FencedRestoreError>
    {
        let store = env.primary_store();
        let snapshot =
            TakeoverSnapshot::from_claim(store, self.head.clone(), self.head_token.clone());
        snapshot.verify_current().await?;
        confirm_takeover_fence(store, &self.head)
            .await
            .map_err(ReplError::from)?;
        // An interrupted append may have reached disk before updating the replica cache.
        let promised_epoch = self.local_replica.sync_promised_epoch(log).await?;
        if promised_epoch > self.head.epoch {
            return Err(ReplError::Fenced { promised_epoch }.into());
        }
        let checkpoint = match checkpoint {
            Some(checkpoint) => Some(checkpoint),
            None => {
                recovery_anchor::capture(log, &self.local_replica, &snapshot, recovery.anchor)
                    .await?
            }
        };
        let prefix = preflight_restore(
            &snapshot,
            recovery.sources,
            &self.local_replica,
            recovery.anchor,
            true,
            verified_prefix,
        )
        .await?;
        prefix
            .fence_checkpoint(
                log,
                &self.local_replica,
                &self.head,
                self.head.epoch,
                checkpoint.as_ref(),
            )
            .await?;
        let needs_checkpoint = self.head.sealed_recovery_anchor.is_none() && checkpoint.is_some();
        if !self.head.sealed_recovery_required || needs_checkpoint {
            self.pin_sealed_claim(env, &snapshot, checkpoint).await?;
            return Ok((
                TakeoverSnapshot::from_claim(store, self.head.clone(), self.head_token.clone()),
                prefix,
            ));
        }
        Ok((snapshot, prefix))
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
            .commit_takeover(&next)
            .await
            .map_err(ReplError::from)?
        {
            HeadCasOutcome::Committed { head, token } => {
                self.head = head;
                self.head_token = token;
                Ok(())
            }
            HeadCasOutcome::Conflict { .. } => Err(FencedReplayError::HeadChanged.into()),
        }
    }
}
