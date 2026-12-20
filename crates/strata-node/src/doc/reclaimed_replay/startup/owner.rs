//! Additional admission checks for a reclaimed journal that must serve as owner.

use strata_substrate::{
    Epoch, LogEntry, LogPoint, LogPosition, ReplicaMeta, SharedPrimaryStore, VersionToken,
};

use crate::coord::{PartitionHead, load_owner_history_entry_with_mode};
use crate::doc::DocError;
use crate::doc::record::DocLogRecord;
use crate::object_io::MetadataIo;
use crate::repl::{LogRecord, ReplError, ReplicaState, verify_legacy_archive_startup};
use crate::sst::manifest::{ManifestStore, SstManifest};
use crate::sst::{BaseSnapshot, SstStoreError};

use super::{
    DocumentReplayContext, ReclaimedJournalStartup, ReclaimedReplayError, read_startup_manifest,
    retry_startup_metadata, startup_scope, with_metadata_deadline,
};

const REPLAY_PAGE_SIZE: usize = 512;

pub(super) fn can_use_legacy_archive(head: &PartitionHead, node_id: Option<&str>) -> bool {
    node_id == Some(head.owner.as_str())
        && head.degraded
        && !head.sealed_recovery_required
        && head.shared_a5_since_epoch.is_none()
}

pub(super) async fn verify_legacy_archive<E: SharedPrimaryStore>(
    env: &E,
    head: &PartitionHead,
    cut: LogPoint,
    expiration: Option<&LogEntry>,
) -> Result<(), DocError> {
    verify_legacy_archive_startup(
        env,
        head,
        cut,
        expiration,
        None,
        super::METADATA_READ_TIMEOUT,
    )
    .await
    .map_err(DocError::from)
}

impl ReclaimedJournalStartup {
    /// Checks the owner's serving fold before boot admission and
    /// records the published barrier covered by the verified cut or suffix.
    pub async fn install_for_owner<E: SharedPrimaryStore>(
        mut self,
        env: &E,
        replica: &ReplicaState,
    ) -> Result<(PartitionHead, VersionToken), DocError> {
        verify_reclaimed_owner_mode(&self.head)?;
        let scope = startup_scope(&self.head)?;
        let context = DocumentReplayContext::from_base(&self.anchor.base, &scope)?;
        let applied = verify_serving_fold(env, replica, &self.head, &self.token, &context).await?;
        if let Some(entry) = applied.filter(|entry| entry.position > self.witness.position) {
            self.witness = entry;
        }
        verify_owner_legacy_prefix(env, &self.head, &context, self.legacy_archive_verified).await?;
        let prior_epoch = if self.head.activated {
            Some(self.head.epoch)
        } else {
            self.head
                .prev_quorum
                .as_ref()
                .filter(|prior| prior.replicas.contains(&self.head.owner))
                .map(|prior| prior.epoch)
        };
        let anchor = self.anchor.clone();
        let barrier = match prior_epoch {
            Some(epoch) => self.published_barrier(env, epoch).await?,
            None => None,
        };
        let (head, token) = self.install(env, replica).await?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let intact = replica
            .record_reclaimed_owner_startup(log, anchor, head.generation, barrier)
            .await?;
        if head.activated && !intact {
            return Err(ReplError::InvalidRequest(format!(
                "restarting owner requires evidence of the published activation barrier for epoch {}",
                head.epoch.0
            ))
            .into());
        }
        Ok((head, token))
    }

    /// Returns the head whose evidence was checked by `prepare`.
    #[must_use]
    pub const fn head(&self) -> &PartitionHead {
        &self.head
    }

    async fn published_barrier<E: SharedPrimaryStore>(
        &self,
        env: &E,
        epoch: Epoch,
    ) -> Result<Option<LogPoint>, DocError> {
        let entry = with_metadata_deadline(env, async {
            load_owner_history_entry_with_mode(
                env.primary_store(),
                &self.head,
                epoch,
                MetadataIo::Background,
            )
            .await
            .map_err(ReplError::from)
            .map_err(DocError::from)
        })
        .await?;
        Ok(entry
            .and_then(|entry| entry.first_position)
            .map(|position| LogPoint { position, epoch }))
    }
}

pub(in crate::doc::reclaimed_replay) fn verify_reclaimed_owner_mode(
    head: &PartitionHead,
) -> Result<(), DocError> {
    if head.sealed_recovery_required || head.shared_a5_since_epoch.is_some() {
        return Err(ReclaimedReplayError::Invalid(
            "sealed or shared-only owner startup requires a complete local journal prefix",
        )
        .into());
    }
    Ok(())
}

pub(in crate::doc::reclaimed_replay) async fn verify_owner_legacy_prefix<E: SharedPrimaryStore>(
    env: &E,
    head: &PartitionHead,
    context: &DocumentReplayContext,
    legacy_archive_verified: bool,
) -> Result<(), DocError> {
    if head.degraded && !legacy_archive_verified {
        verify_legacy_archive(env, head, context.base, None).await?;
    }
    Ok(())
}

pub(in crate::doc::reclaimed_replay) async fn verify_serving_fold<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: &VersionToken,
    context: &DocumentReplayContext,
) -> Result<Option<LogEntry>, DocError> {
    let scope = &context.scope;
    let missing = || ReclaimedReplayError::BaseCoverage(context.base);
    let manifests = ManifestStore::new(env, scope.clone())
        .map_err(SstStoreError::from)?
        .with_background_readback();
    // A successor can claim the head before it fences CURRENT.
    let published = retry_startup_metadata(
        env,
        || read_startup_manifest(&manifests, head.epoch),
        Some((head, token)),
    )
    .await?
    .ok_or_else(missing)?;
    let snapshot = BaseSnapshot::pin_published(
        env.shared_primary_store(),
        scope.clone(),
        env.shared_clock(),
        published,
    )?;
    let manifest = snapshot
        .manifest()
        .filter(|manifest| manifest.is_content_bound())
        .ok_or_else(missing)?;
    context.verify_folded_coverage(manifest.prefix())?;
    context.verify_checkpoint_order(manifest.into())?;
    let applied = verify_folded_suffix(replica, context, manifest).await?;
    snapshot.verify_tables(env.clock(), None).await?;
    Ok(applied)
}

async fn verify_folded_suffix(
    replica: &ReplicaState,
    context: &DocumentReplayContext,
    manifest: &SstManifest,
) -> Result<Option<LogEntry>, DocError> {
    let target = manifest.applied_position;
    if target == context.base.position {
        return Ok(None);
    }
    let mismatch = || DocError::FoldedReplayMismatch(target);
    let replay = manifest.folded_replay.ok_or_else(mismatch)?;
    let mut point = context.base;
    let mut last_mutation = context.last_mutation_position;
    let mut hlc = context.committed_hlc_us;
    while point.position < target {
        let entries = replica
            .entries_from(LogPosition(point.position.0 + 1), REPLAY_PAGE_SIZE)
            .await;
        if entries.is_empty() {
            return Err(mismatch());
        }
        for entry in entries {
            let at = LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            };
            if at.position.0 != point.position.0 + 1 || !ReplicaMeta::point_ge(at, point) {
                return Err(mismatch());
            }
            if let Some(payload) = LogRecord::data_payload(&entry.payload)? {
                let (timestamp, _) = DocLogRecord::decode_covered(payload)?;
                hlc = hlc.max(timestamp);
                last_mutation = entry.position;
            }
            if entry.position == target {
                if replay.applied_epoch != entry.epoch
                    || replay.last_mutation_position != last_mutation
                    || u64::try_from(hlc) != Ok(manifest.applied_hlc_us)
                {
                    return Err(mismatch());
                }
                return Ok(Some(entry));
            }
            point = at;
        }
        tokio::task::yield_now().await;
    }
    Err(mismatch())
}
