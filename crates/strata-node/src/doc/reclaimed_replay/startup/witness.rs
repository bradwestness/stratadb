//! Recovers committed expiration evidence from published activation and fold metadata.

use strata_substrate::{Env, LogEntry, LogPoint, SharedPrimaryStore, VersionToken};

use crate::coord::PartitionHead;
use crate::doc::DocError;
use crate::repl::{ReplError, ReplicaState};
use crate::sst::{
    BaseSnapshot, SstStoreError,
    manifest::{ManifestStore, read_manifest_checkpoint},
};

use super::super::ExpirationFold;
use super::{
    DocumentReplayContext, ReclaimedReplayError, activation_witness, entry_at, owner,
    read_startup_manifest, retry_startup_metadata,
};

pub(super) async fn startup_witness<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
    expiration: &LogEntry,
    node_id: Option<&str>,
) -> Result<(LogEntry, bool), DocError> {
    if let Some(fold) = context.expiration_fold {
        let pinned = verify_pinned_fold(env, replica, head, context, fold).await?;
        let later_barrier = activation_witness(env, replica, head, context.expiration_entry)
            .await
            .ok()
            .flatten()
            .filter(|barrier| barrier.position > pinned.position);
        return Ok((later_barrier.unwrap_or(pinned), false));
    }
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
            owner::verify_legacy_archive(env, head, context, Some(expiration)).await?;
            Ok((expiration.clone(), true))
        }
        Err(error @ DocError::ReclaimedReplay(ReclaimedReplayError::StartupCommitProof(_))) => {
            Err(history.err().unwrap_or(error))
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn with_pinned_fold<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    context: &DocumentReplayContext,
    witness: LogEntry,
) -> Result<LogEntry, DocError> {
    let Some(fold) = context.expiration_fold else {
        return Ok(witness);
    };
    let pinned = verify_pinned_fold(env, replica, head, context, fold).await?;
    Ok(std::cmp::max_by_key(witness, pinned, |entry| {
        entry.position
    }))
}

pub(in crate::doc::reclaimed_replay) async fn verify_pinned_fold<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    context: &DocumentReplayContext,
    fold: ExpirationFold,
) -> Result<LogEntry, DocError> {
    let manifest = retry_startup_metadata(
        env,
        || async {
            read_manifest_checkpoint(
                env.primary_store(),
                &context.scope,
                fold.checkpoint.version,
                fold.checkpoint.checksum,
            )
            .await
            .map_err(SstStoreError::from)
            .map_err(DocError::from)
        },
        None,
    )
    .await?;
    if manifest.writer_epoch > head.epoch {
        return Err(ReplError::Fenced {
            promised_epoch: manifest.writer_epoch,
        }
        .into());
    }
    let absent = || ReclaimedReplayError::StartupCommitProof(context.expiration_entry);
    let snapshot = BaseSnapshot::pin_checkpoint(
        env.shared_primary_store(),
        context.scope.clone(),
        env.shared_clock(),
        manifest,
    )?;
    let manifest = snapshot
        .manifest()
        .filter(|manifest| manifest.is_content_bound())
        .ok_or_else(absent)?;
    context.verify_folded_coverage(manifest.prefix())?;
    context.verify_checkpoint_order(manifest.into())?;
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let suffix = owner::verify_folded_suffix(log, replica, context, manifest)
        .await?
        .filter(|suffix| {
            suffix.entry.position >= context.expiration_entry.position
                && suffix.entry.epoch >= context.expiration_entry.epoch
        })
        .ok_or_else(absent)?;
    if suffix.digest != fold.suffix_digest {
        return Err(DocError::FoldedReplayMismatch(suffix.entry.position));
    }
    snapshot.verify_tables(env.clock(), None).await?;
    Ok(suffix.entry)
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
