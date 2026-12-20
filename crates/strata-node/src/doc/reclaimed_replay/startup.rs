//! Establishes a committed document replay floor before startup can publish liveness.

use std::future::Future;
use std::num::NonZeroU64;
use std::time::Duration;

use strata_substrate::{
    Clock, Env, Epoch, LogEntry, LogPoint, LogReplayAnchor, SharedPrimaryStore, StoreError,
    VersionToken,
};

use crate::TierProfile;
use crate::coord::head::SealedRecoveryAnchor;
use crate::coord::{
    CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead, PartitionState,
    load_head_for_readback,
};
use crate::doc::DocError;
use crate::object_io::MetadataIo;
use crate::repl::{LogRecord, ReclaimedStartupCommit, ReplError, ReplicaState};
use crate::sst::{
    BaseSnapshot, SstStoreError,
    manifest::{ManifestError, ManifestScope, ManifestSnapshot, ManifestStore},
};

use super::{DocumentReplayContext, ReclaimedReplayError};

pub(super) mod owner;
mod pending;

enum StartupTarget<'a> {
    ReplicaOrOwner(Option<&'a str>),
    PendingSealedOwner(Epoch),
}

pub(super) const METADATA_READ_TIMEOUT: Duration = Duration::from_secs(10);
const METADATA_RETRY_DELAY: Duration = Duration::from_millis(50);

/// Local and authoritative evidence needed to seed a reclaimed replica at startup.
/// The proof is tied to a partition head and a live journal incarnation.
pub struct ReclaimedJournalStartup {
    head: PartitionHead,
    token: VersionToken,
    anchor: LogReplayAnchor,
    expiration: LogEntry,
    witness: LogEntry,
    legacy_archive_verified: bool,
    max_promise: Epoch,
}

impl ReclaimedJournalStartup {
    /// Returns the anchor that must still match the journal when using this
    /// proof to resume archive coverage after successfully installing it.
    #[must_use]
    pub const fn replay_anchor(&self) -> &LogReplayAnchor {
        &self.anchor
    }

    /// Returns the digest captured before the cut reclaimed its journal entries.
    /// Use [`ReplicaState::verified_reclaimed_checkpoint`] after installation to verify it against
    /// the live journal.
    #[must_use]
    pub fn sealed_recovery_anchor(&self) -> Option<SealedRecoveryAnchor> {
        let context = self.anchor.base.context.as_deref()?;
        DocumentReplayContext::decode(context)
            .ok()?
            .sealed_recovery_anchor()
    }

    /// Verifies the immutable cut and retained expiration entry without publishing any state.
    /// A published activation barrier or fold must prove a local commit through that entry.
    /// Returns `None` when the replica has a complete journal prefix.
    /// Prepare and install while the recovering replica and log are exclusively open for startup.
    pub async fn prepare<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
    ) -> Result<Option<Self>, DocError> {
        Self::prepare_startup(env, replica, None).await
    }

    /// Prepares a reclaimed startup proof for the local node. An ordinary degraded
    /// owner can also prove the expiration entry using its acknowledged legacy archive.
    ///
    /// # Errors
    /// Returns an error if the reclaimed journal or its published evidence fails verification.
    pub async fn prepare_for_node<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
    ) -> Result<Option<Self>, DocError> {
        Self::prepare_startup(env, replica, Some(node_id)).await
    }

    async fn prepare_startup<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: Option<&str>,
    ) -> Result<Option<Self>, DocError> {
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let Some(anchor) = replica.reclaimed_startup_anchor(log).await? else {
            return Ok(None);
        };
        let record = with_metadata_deadline(env, read_head(env, replica.partition_id())).await?;
        Self::prepare_with_anchor(
            env,
            replica,
            StartupTarget::ReplicaOrOwner(node_id),
            record,
            anchor,
        )
        .await
        .map(Some)
    }

    /// Verifies a reclaimed journal against a specific authoritative head observation.
    /// The installation still confirms that the head and token are current.
    pub async fn prepare_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: Option<&str>,
        record: (PartitionHead, VersionToken),
    ) -> Result<Option<Self>, DocError> {
        Self::prepare_target_at_head(env, replica, StartupTarget::ReplicaOrOwner(node_id), record)
            .await
    }

    async fn prepare_target_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        target: StartupTarget<'_>,
        record: (PartitionHead, VersionToken),
    ) -> Result<Option<Self>, DocError> {
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let Some(anchor) = replica.reclaimed_startup_anchor(log).await? else {
            return Ok(None);
        };
        Self::prepare_with_anchor(env, replica, target, record, anchor)
            .await
            .map(Some)
    }

    async fn prepare_with_anchor<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        target: StartupTarget<'_>,
        (head, token): (PartitionHead, VersionToken),
        anchor: LogReplayAnchor,
    ) -> Result<Self, DocError> {
        let scope = startup_scope(&head)?;
        let context = DocumentReplayContext::from_base(&anchor.base, &scope)?;
        let expiration = entry_at(replica, context.expiration_entry)
            .await
            .ok_or(ReclaimedReplayError::ExpiryProof(context.expiration_entry))?;
        context.verify_expiration_entry(&expiration)?;
        verify_cut_tables(env, &context).await?;
        let (node_id, max_promise, sealed_witness) = match target {
            StartupTarget::ReplicaOrOwner(node_id) => (node_id, head.epoch, None),
            StartupTarget::PendingSealedOwner(successor) => (
                None,
                successor,
                pending::checkpoint_witness(env, replica, &head, &token, &context).await?,
            ),
        };
        let (witness, legacy_archive_verified) = match sealed_witness {
            Some(witness) => (witness, false),
            None => {
                startup_witness(env, replica, &head, &token, &context, &expiration, node_id).await?
            }
        };
        Ok(Self {
            head,
            token,
            anchor,
            expiration,
            witness,
            legacy_archive_verified,
            max_promise,
        })
    }

    /// Installs the proved local commit floor and returns the latest verified head and token.
    /// The server must do this before accepting peer operations on the recovering replica.
    /// Any later operation requiring ownership must establish authority independently.
    pub async fn install<E: Env>(
        self,
        env: &E,
        replica: &ReplicaState,
    ) -> Result<(PartitionHead, VersionToken), DocError> {
        if replica.partition_id() != self.head.partition_id {
            return Err(ReclaimedReplayError::Invalid(
                "startup replica changed during verification",
            )
            .into());
        }
        let confirm_head = || verify_head(env, &self.head, &self.token);
        confirm_head().await?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        replica
            .install_reclaimed_startup_commit(
                log,
                ReclaimedStartupCommit {
                    head: &self.head,
                    anchor: &self.anchor,
                    expiration: &self.expiration,
                    witness: &self.witness,
                    sealed_digest: self.sealed_recovery_anchor().map(|cut| cut.digest),
                    max_promise: self.max_promise,
                },
                async {
                    confirm_head().await?;
                    // Refresh the observation after the first response has been delivered.
                    confirm_head().await
                },
            )
            .await?;
        Ok((self.head, self.token))
    }
}

pub(super) async fn startup_witness<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
    expiration: &LogEntry,
    node_id: Option<&str>,
) -> Result<(LogEntry, bool), DocError> {
    let history = activation_witness(env, replica, head, context.expiration_entry).await;
    if let Ok(Some(witness)) = history {
        return Ok((witness, false));
    }
    // A covering fold can prove the commit independently of owner history.
    match read_fold_witness(env, replica, head, token, context).await {
        Ok(witness) => Ok((witness, false)),
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::StartupCommitProof(_)))
            if owner::can_use_legacy_archive(head, node_id) =>
        {
            owner::verify_legacy_archive(env, head, context.base, Some(expiration)).await?;
            Ok((expiration.clone(), true))
        }
        Err(error @ DocError::ReclaimedReplay(ReclaimedReplayError::StartupCommitProof(_))) => {
            Err(history.err().unwrap_or(error))
        }
        Err(error) => Err(error),
    }
}

fn startup_scope(head: &PartitionHead) -> Result<ManifestScope, DocError> {
    if head.tier_profile != TierProfile::Full || head.state != PartitionState::Active {
        return Err(
            ReclaimedReplayError::Invalid("startup requires an active full-profile head").into(),
        );
    }
    let generation = NonZeroU64::new(head.generation)
        .ok_or(ReclaimedReplayError::Invalid("zero startup generation"))?;
    ManifestScope::new(generation, &head.partition_id)
        .map_err(SstStoreError::from)
        .map_err(DocError::from)
}

pub(super) async fn verify_cut_tables<E: SharedPrimaryStore>(
    env: &E,
    context: &DocumentReplayContext,
) -> Result<(), DocError> {
    let manifest =
        retry_startup_metadata(env, || context.load_checkpoint(env.primary_store()), None).await?;
    BaseSnapshot::pin_checkpoint(
        env.shared_primary_store(),
        context.scope.clone(),
        env.shared_clock(),
        manifest,
    )?
    .verify_tables(env.clock(), None)
    .await?;
    Ok(())
}

pub(super) async fn activation_witness<E: Env>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    required: LogPoint,
) -> Result<Option<LogEntry>, DocError> {
    if let Some(barrier) =
        retained_barrier(replica, head.owner_history.values().rev(), required).await
    {
        return Ok(Some(barrier));
    }
    with_metadata_deadline(env, async {
        let mut history = OwnerHistoryCursor::new(head).map_err(ReplError::from)?;
        while let Some(entries) = history
            .read_through_with_mode(
                env.primary_store(),
                head,
                required.epoch,
                MetadataIo::Background,
            )
            .await
            .map_err(ReplError::from)?
        {
            if let Some(barrier) = retained_barrier(replica, entries.iter().rev(), required).await {
                return Ok(Some(barrier));
            }
            tokio::task::yield_now().await;
        }
        Ok(None)
    })
    .await
}

async fn retained_barrier<'a>(
    replica: &ReplicaState,
    newest_first: impl Iterator<Item = &'a OwnerHistoryEntry>,
    required: LogPoint,
) -> Option<LogEntry> {
    // A published barrier remains commit evidence after a successor claims the head.
    for activation in newest_first.take_while(|entry| entry.partition_epoch >= required.epoch) {
        let Some(position) = activation
            .first_position
            .filter(|position| *position >= required.position)
        else {
            continue;
        };
        let epoch = activation.partition_epoch;
        let entry = entry_at(replica, LogPoint { position, epoch }).await;
        if let Some(barrier) = entry.filter(|entry| {
            LogRecord::decode(&entry.payload)
                .is_ok_and(|record| record == LogRecord::Barrier { epoch })
        }) {
            return Some(barrier);
        }
    }
    None
}

async fn read_fold_witness<E: Env>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
) -> Result<LogEntry, DocError> {
    let required = context.expiration_entry;
    let absent = || ReclaimedReplayError::StartupCommitProof(required);
    let manifests = ManifestStore::new(env, context.scope.clone())
        .map_err(SstStoreError::from)?
        .with_background_readback();
    let snapshot = retry_startup_metadata(
        env,
        || read_startup_manifest(&manifests, head.epoch),
        Some((head, token)),
    )
    .await?
    .ok_or_else(absent)?;
    let manifest = snapshot
        .manifest
        .filter(|manifest| {
            manifest.is_content_bound() && manifest.applied_position >= required.position
        })
        .ok_or_else(absent)?;
    context.verify_folded_coverage(manifest.prefix())?;
    context.verify_checkpoint_order((&manifest).into())?;
    let replay = manifest.folded_replay.ok_or_else(absent)?;
    entry_at(
        replica,
        LogPoint {
            position: manifest.applied_position,
            epoch: replay.applied_epoch,
        },
    )
    .await
    .ok_or_else(|| absent().into())
}

async fn entry_at(replica: &ReplicaState, point: LogPoint) -> Option<LogEntry> {
    replica
        .entries_from(point.position, 1)
        .await
        .into_iter()
        .next()
        .filter(|entry| entry.position == point.position && entry.epoch == point.epoch)
}

pub(super) async fn verify_head<E: Env>(
    env: &E,
    expected_head: &PartitionHead,
    expected_token: &VersionToken,
) -> Result<(), DocError> {
    with_metadata_deadline(env, check_head(env, expected_head, expected_token)).await
}

async fn check_head<E: Env>(
    env: &E,
    expected_head: &PartitionHead,
    expected_token: &VersionToken,
) -> Result<(), DocError> {
    let (head, token) = read_head(env, &expected_head.partition_id).await?;
    if &head != expected_head || &token != expected_token {
        return Err(ReplError::Fenced {
            promised_epoch: head.epoch.max(expected_head.epoch),
        }
        .into());
    }
    Ok(())
}

async fn read_head<E: Env>(
    env: &E,
    partition: &str,
) -> Result<(PartitionHead, VersionToken), DocError> {
    load_head_for_readback(env.primary_store(), partition)
        .await
        .map_err(ReplError::from)
        .map_err(DocError::from)
}

async fn with_metadata_deadline<E: Env, T>(
    env: &E,
    operation: impl Future<Output = Result<T, DocError>>,
) -> Result<T, DocError> {
    tokio::select! {
        biased;
        () = env.clock().sleep(METADATA_READ_TIMEOUT) => {
            Err(ReplError::Store(StoreError::Unavailable("reclaimed startup metadata operation timed out".into())).into())
        }
        result = operation => result,
    }
}

async fn read_startup_manifest<E: Env>(
    manifests: &ManifestStore<'_, E>,
    expected_epoch: Epoch,
) -> Result<Option<ManifestSnapshot>, DocError> {
    let Some(current) = manifests
        .load_current()
        .await
        .map_err(SstStoreError::from)?
    else {
        return Ok(None);
    };
    if current.writer_epoch > expected_epoch {
        return Err(ReplError::Fenced {
            promised_epoch: current.writer_epoch,
        }
        .into());
    }
    let manifest = manifests
        .read_visible(&current)
        .await
        .map_err(SstStoreError::from)?;
    Ok(Some(ManifestSnapshot { current, manifest }))
}

async fn retry_startup_metadata<E, T, Read>(
    env: &E,
    mut read: impl FnMut() -> Read,
    observed_head: Option<(&PartitionHead, &VersionToken)>,
) -> Result<T, DocError>
where
    E: Env,
    Read: Future<Output = Result<T, DocError>> + Send,
{
    with_metadata_deadline(env, async {
        loop {
            match read().await {
                // Filesystem readback can be occupied by another replica
                // reading the same object during startup or refresh.
                Err(DocError::BaseStore(SstStoreError::Metadata(ManifestError::Store(
                    StoreError::Unavailable(_),
                )))) => {
                    wait_to_retry_manifest(env, observed_head).await?;
                }
                result => return result,
            }
        }
    })
    .await
}

async fn wait_to_retry_manifest<E: Env>(
    env: &E,
    observed_head: Option<(&PartitionHead, &VersionToken)>,
) -> Result<(), DocError> {
    loop {
        env.clock().sleep(METADATA_RETRY_DELAY).await;
        let Some((head, token)) = observed_head else {
            return Ok(());
        };
        match check_head(env, head, token).await {
            // The head uses the same durable readback path as the manifests.
            Err(DocError::Repl(ReplError::Coord(CoordError::Store(StoreError::Unavailable(
                _,
            ))))) => {}
            result => return result,
        }
    }
}
