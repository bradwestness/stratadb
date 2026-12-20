//! Admission for the next boot of an interrupted sealed legacy claimant.

use strata_substrate::{Epoch, LogEntry, SharedPrimaryStore, VersionToken};

use crate::archive::TakeoverSnapshot;
use crate::coord::PartitionHead;
use crate::doc::DocError;
use crate::object_io::ArchiveReadback;
use crate::repl::{ReplError, ReplicaState, verify_startup_claim_checkpoint};

use super::{
    DocumentReplayContext, METADATA_READ_TIMEOUT, ReclaimedJournalStartup, ReclaimedReplayError,
    StartupTarget, entry_at, verify_head,
};

impl ReclaimedJournalStartup {
    /// Prepares proof for a local legacy claimant whose new boot must abandon the pending epoch.
    /// The caller must hold the journal exclusively and configure protected takeover.
    pub async fn prepare_pending_sealed_owner_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
    ) -> Result<Option<Self>, DocError> {
        let head = &record.0;
        if head.owner != node_id
            || !head.sealed_recovery_required
            || head.shared_a5_since_epoch.is_some()
        {
            return Err(ReclaimedReplayError::Invalid(
                "startup requires a local sealed legacy claim",
            )
            .into());
        }
        let successor =
            head.epoch
                .0
                .checked_add(1)
                .map(Epoch)
                .ok_or(ReclaimedReplayError::Invalid(
                    "pending sealed owner epoch exhausted",
                ))?;
        // Protected takeover may already have fenced the successor locally when
        // publication was interrupted. Startup must preserve that promise.
        Self::prepare_target_at_head(
            env,
            replica,
            StartupTarget::PendingSealedOwner(successor),
            record,
        )
        .await
    }
}

pub(super) async fn checkpoint_witness<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
) -> Result<Option<LogEntry>, DocError> {
    let cut = context
        .sealed_recovery_anchor()
        .ok_or(ReclaimedReplayError::Invalid(
            "pending sealed owner requires a reclaimed journal checkpoint",
        ))?;
    let Some(pin) = head
        .sealed_recovery_anchor
        .as_deref()
        .filter(|pin| pin.point.position >= context.expiration_entry.position)
    else {
        return Ok(None);
    };
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let readback = ArchiveReadback::new(env.primary_store(), env.clock(), METADATA_READ_TIMEOUT);
    let snapshot = TakeoverSnapshot::from_claim(&readback, head.clone(), token.clone());
    let verified =
        async {
            let witness = entry_at(replica, pin.point).await.ok_or(
                ReclaimedReplayError::StartupCommitProof(context.expiration_entry),
            )?;
            verify_startup_claim_checkpoint(log, replica, &snapshot, &cut, pin)
                .await
                .map_err(ReclaimedReplayError::StartupSealedCheckpoint)?;
            Ok::<_, ReclaimedReplayError>(Some(witness))
        }
        .await;
    // A concurrent head update invalidates both a verified result and an error
    // from the old archive streams. The installer rechecks again under the replica lock.
    verify_head(env, head, token).await?;
    Ok(verified?)
}
