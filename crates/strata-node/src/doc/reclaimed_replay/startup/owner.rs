//! Additional admission checks for a reclaimed journal that must serve as owner.

use sha2::{Digest, Sha256};
use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ReplicaMeta, SharedPrimaryStore,
    VersionToken,
};

use crate::coord::{PartitionHead, load_owner_history_entry_with_mode};
use crate::doc::DocError;
use crate::doc::record::DocLogRecord;
use crate::object_io::MetadataIo;
use crate::repl::{
    LogRecord, ReplError, ReplicaState, hash_recovery_entry, verify_legacy_archive_startup,
};
use crate::sst::manifest::{ManifestStore, SstManifest};
use crate::sst::{BaseSnapshot, SstStoreError};

use super::super::{FoldCheckpoint, SEALED_DIGEST_BYTES};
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
    context: &DocumentReplayContext,
    expiration: Option<&LogEntry>,
) -> Result<(), DocError> {
    verify_legacy_archive_startup(
        env,
        head,
        context.base,
        expiration,
        context.sealed_prefix_digest,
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
        self.verify_owner_admission()?;
        let scope = startup_scope(&self.head)?;
        let context = DocumentReplayContext::from_base(&self.anchor.base, &scope)?;
        let serving =
            verify_serving_fold(env, replica, &self.head, Some(&self.token), &context).await?;
        if let Some(entry) = serving
            .applied
            .map(|suffix| suffix.entry)
            .filter(|entry| entry.position > self.witness.position)
        {
            self.witness = entry;
        }
        if self.verified_shared_quorum_barrier.is_none() {
            verify_owner_legacy_prefix(env, &self.head, &context, self.legacy_archive_verified)
                .await?;
        }
        let anchor = self.anchor.clone();
        let barrier = self.owner_startup_barrier(env).await?;
        let staged_barrier = self.verified_staged_barrier;
        let requires_intact_barrier =
            self.head.activated || self.verified_shared_quorum_barrier.is_some();
        let (head, token) = self.install(env, replica).await?;
        let intact = replica
            .record_reclaimed_owner_startup(env, anchor, &head, barrier, staged_barrier)
            .await?;
        if requires_intact_barrier && !intact {
            return Err(ReplError::InvalidRequest(format!(
                "restarting owner requires evidence of the published activation barrier for epoch {}",
                barrier.map_or(head.epoch, |point| point.epoch).0
            ))
            .into());
        }
        Ok((head, token))
    }

    async fn owner_startup_barrier<E: SharedPrimaryStore>(
        &self,
        env: &E,
    ) -> Result<Option<LogPoint>, DocError> {
        if let Some(barrier) = self.verified_shared_quorum_barrier {
            return Ok(Some(barrier));
        }
        let epoch = if self.head.activated {
            Some(self.head.epoch)
        } else {
            self.head
                .prev_quorum
                .as_ref()
                .filter(|prior| prior.replicas.contains(&self.head.owner))
                .map(|prior| prior.epoch)
        };
        match epoch {
            Some(epoch) => self.published_barrier(env, epoch).await,
            None => Ok(None),
        }
    }

    /// Returns the head whose evidence was checked by `prepare`.
    #[must_use]
    pub const fn head(&self) -> &PartitionHead {
        &self.head
    }

    fn verify_owner_admission(&self) -> Result<(), DocError> {
        if self.verified_shared_quorum_barrier.is_none() {
            verify_reclaimed_owner_mode(&self.head)?;
        }
        if let Some(barrier) = self
            .head
            .covered_staged_activation_barrier(self.anchor.base.point)
            && self.verified_staged_barrier != Some(barrier)
        {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed staged owner requires protected archive evidence of its activation barrier",
            )
            .into());
        }
        Ok(())
    }

    pub(super) async fn published_barrier<E: SharedPrimaryStore>(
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
        verify_legacy_archive(env, head, context, None).await?;
    }
    Ok(())
}

pub(in crate::doc::reclaimed_replay) struct VerifiedServingFold {
    pub(in crate::doc::reclaimed_replay) applied: Option<VerifiedFoldedSuffix>,
    pub(in crate::doc::reclaimed_replay) checkpoint: Option<FoldCheckpoint>,
}

pub(in crate::doc::reclaimed_replay) struct VerifiedFoldedSuffix {
    pub(in crate::doc::reclaimed_replay) entry: LogEntry,
    pub(in crate::doc::reclaimed_replay) digest: [u8; SEALED_DIGEST_BYTES],
}

pub(in crate::doc::reclaimed_replay) async fn verify_serving_fold<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    token: Option<&VersionToken>,
    context: &DocumentReplayContext,
) -> Result<VerifiedServingFold, DocError> {
    let scope = &context.scope;
    let missing = || ReclaimedReplayError::BaseCoverage(context.base);
    let manifests = ManifestStore::new(env, scope.clone())
        .map_err(SstStoreError::from)?
        .with_background_readback();
    // A successor can claim the head before it fences CURRENT.
    let published = retry_startup_metadata(
        env,
        || read_startup_manifest(&manifests, head.epoch),
        token.map(|token| (head, token)),
    )
    .await?
    .ok_or_else(missing)?;
    let checksum = published.current.manifest_crc32c;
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
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let applied = verify_folded_suffix(log, replica, context, manifest).await?;
    snapshot.verify_tables(env.clock(), None).await?;
    Ok(VerifiedServingFold {
        applied,
        checkpoint: checksum.map(|checksum| FoldCheckpoint {
            version: manifest.manifest_version,
            checksum,
        }),
    })
}

pub(super) async fn verify_folded_suffix(
    log: &impl LogDevice,
    replica: &ReplicaState,
    context: &DocumentReplayContext,
    manifest: &SstManifest,
) -> Result<Option<VerifiedFoldedSuffix>, DocError> {
    let target = manifest.applied_position;
    if target == context.base.position {
        return Ok(None);
    }
    let mismatch = || DocError::FoldedReplayMismatch(target);
    let replay = manifest.folded_replay.ok_or_else(mismatch)?;
    let mut point = context.base;
    let mut last_mutation = context.last_mutation_position;
    let mut hlc = context.committed_hlc_us;
    let mut digest = suffix_digest(context);
    while point.position < target {
        let entries = read_folded_page(log, replica, point.position, target).await?;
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
            hash_recovery_entry(&mut digest, &entry);
            if entry.position == target {
                if replay.applied_epoch != entry.epoch
                    || replay.last_mutation_position != last_mutation
                    || u64::try_from(hlc) != Ok(manifest.applied_hlc_us)
                {
                    return Err(mismatch());
                }
                return Ok(Some(VerifiedFoldedSuffix {
                    entry,
                    digest: digest.finalize().into(),
                }));
            }
            point = at;
        }
        tokio::task::yield_now().await;
    }
    Err(mismatch())
}

async fn read_folded_page(
    log: &impl LogDevice,
    replica: &ReplicaState,
    after: LogPosition,
    through: LogPosition,
) -> Result<Vec<LogEntry>, DocError> {
    let from = LogPosition(after.0 + 1);
    let limit = usize::try_from(through.0 - after.0)
        .unwrap_or(REPLAY_PAGE_SIZE)
        .min(REPLAY_PAGE_SIZE);
    let entries = log.read(from, limit).await.map_err(ReplError::from)?;
    if entries.is_empty() || replica.entries_from(from, entries.len()).await != entries {
        return Err(DocError::FoldedReplayMismatch(through));
    }
    Ok(entries)
}

fn suffix_digest(context: &DocumentReplayContext) -> Sha256 {
    let mut digest = Sha256::new();
    digest.update(b"stratadb expiration fold suffix v1");
    digest.update(context.scope.generation().get().to_le_bytes());
    let partition = context.scope.partition_id();
    digest.update((partition.len() as u64).to_le_bytes());
    digest.update(partition.as_bytes());
    digest.update(context.base.position.0.to_le_bytes());
    digest.update(context.base.epoch.0.to_le_bytes());
    digest
}
