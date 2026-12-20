//! Selects exact cut and retry-expiration evidence from published folds.

use strata_substrate::{Env, LogEntry, LogPoint, LogPosition, ReplicaMeta};

use crate::doc::DocError;
use crate::repl::{
    JournalCutOwner, PartitionOwner, ReplError, ReplicaState, replica::DocumentBoundary,
};
use crate::sst::{
    SstStoreError,
    manifest::{ManifestPrefix, ManifestScope, ManifestStore, PublishedCutCheckpoint, SstManifest},
};

use super::startup::{read_startup_manifest, retry_startup_metadata};
use super::{DocumentReplayContext, expiration_timestamp, scope_at_head};

impl DocumentReplayContext {
    /// Prepares a proposed cut using its retained exact fold and the serving fold.
    /// Returns `None` until there is an exact checkpoint and a later committed
    /// journal mutation that proves expiry. Verifies both folds against committed
    /// replay. Archive coverage and the live replay attachment still require
    /// verification before the cut can be released.
    pub async fn from_retained_folds<E: Env>(
        owner: &PartitionOwner,
        env: &E,
        cut: LogPoint,
    ) -> Result<Option<Self>, DocError> {
        owner
            .capture_journal_cut_owner()
            .select_fold_cut(env, cut)
            .await
    }
}

impl JournalCutOwner {
    /// Verifies the exact-cut and serving folds against the captured committed prefix.
    /// Returns `None` until a retained mutation proves expiry for this cut.
    pub async fn select_fold_cut<E: Env>(
        &self,
        env: &E,
        cut: LogPoint,
    ) -> Result<Option<DocumentReplayContext>, DocError> {
        if !self.ready || cut.position.0 == 0 || cut.position >= self.committed {
            return Ok(None);
        }
        let scope = scope_at_head(&self.head)?;
        let store = ManifestStore::new(env, scope.clone())
            .map_err(SstStoreError::from)?
            .with_background_readback();
        let head = &self.head;
        let authority = Some((head, &self.token));
        let serving =
            retry_startup_metadata(env, || read_startup_manifest(&store, head.epoch), authority)
                .await?;
        let Some(serving) = serving
            .and_then(|snapshot| snapshot.manifest)
            .filter(|manifest| {
                manifest.is_content_bound() && manifest.applied_position <= self.committed
            })
        else {
            return Ok(None);
        };
        let Some(expiration) = serving
            .folded_replay
            .map(|replay| replay.last_mutation_position)
            .filter(|&position| position > cut.position)
        else {
            return Ok(None);
        };
        let exact = retry_startup_metadata(
            env,
            || async {
                store
                    .load_cut_checkpoint(cut)
                    .await
                    .map_err(SstStoreError::from)
                    .map_err(DocError::from)
            },
            authority,
        )
        .await?;
        let Some(exact) = exact else {
            return Ok(None);
        };
        select_fold_candidate(self, env, scope, &exact, &serving, expiration).await
    }
}

async fn select_fold_candidate<E: Env>(
    owner: &JournalCutOwner,
    env: &E,
    scope: ManifestScope,
    exact: &PublishedCutCheckpoint,
    serving: &SstManifest,
    expiration: LogPosition,
) -> Result<Option<DocumentReplayContext>, DocError> {
    let head = owner.head();
    let log = env
        .log_device_for_partition(&head.partition_id)
        .ok_or(ReplError::MissingLogDevice)?;
    let replica = &owner.replica;
    let Some((boundary, entry)) = replica
        .committed_entry_for_cut(log, head.epoch, exact.point(), expiration)
        .await?
    else {
        return Ok(None);
    };
    if serving.applied_position > boundary.committed {
        return Ok(None);
    }
    let result = verify_fold_candidate(replica, &boundary, scope, exact, serving, &entry).await;
    replica
        .confirm_cut_replay(log, head.epoch, &boundary)
        .await?;
    result
}

async fn verify_fold_candidate(
    replica: &ReplicaState,
    boundary: &DocumentBoundary,
    scope: ManifestScope,
    exact: &PublishedCutCheckpoint,
    serving: &SstManifest,
    entry: &LogEntry,
) -> Result<Option<DocumentReplayContext>, DocError> {
    let timestamp =
        expiration_timestamp(entry)?.ok_or(DocError::FoldedReplayMismatch(entry.position))?;
    let point = LogPoint {
        position: entry.position,
        epoch: entry.epoch,
    };
    let mut replay = FoldReplay::from_boundary(boundary, &scope)?;
    replay
        .verify_through(replica, boundary, exact.manifest().prefix())
        .await?;
    replay
        .verify_through(replica, boundary, serving.prefix())
        .await?;
    let context = DocumentReplayContext::from_published_cut(scope, point, exact)?;
    context.verify_folded_coverage(serving.prefix())?;
    context.verify_checkpoint_order(serving.into())?;
    Ok(context.proves_expiration(timestamp).then_some(context))
}

#[derive(Default)]
struct FoldReplay {
    point: LogPoint,
    last_mutation: LogPosition,
    hlc: i64,
}

impl FoldReplay {
    fn from_boundary(boundary: &DocumentBoundary, scope: &ManifestScope) -> Result<Self, DocError> {
        let Some(base) = boundary
            .base
            .as_ref()
            .filter(|base| base.point.position.0 != 0)
        else {
            return Ok(Self::default());
        };
        let context = DocumentReplayContext::from_base(base, scope)?;
        Ok(Self {
            point: context.base,
            last_mutation: context.last_mutation_position,
            hlc: context.committed_hlc_us,
        })
    }

    async fn verify_through(
        &mut self,
        replica: &ReplicaState,
        boundary: &DocumentBoundary,
        prefix: ManifestPrefix,
    ) -> Result<(), DocError> {
        let target = prefix.applied_position;
        let mismatch = || DocError::FoldedReplayMismatch(target);
        while self.point.position < target {
            let entries = replica
                .committed_document_page(self.point.position, Some(target), boundary.reset_count)
                .await?;
            if entries.is_empty() {
                return Err(ReplError::ReplayAnchorChanged.into());
            }
            for entry in entries {
                let point = LogPoint {
                    position: entry.position,
                    epoch: entry.epoch,
                };
                if self.point.position.0.checked_add(1) != Some(point.position.0)
                    || !ReplicaMeta::point_ge(point, self.point)
                {
                    return Err(mismatch());
                }
                if let Some(timestamp) = expiration_timestamp(&entry)? {
                    self.hlc = self.hlc.max(timestamp);
                    self.last_mutation = entry.position;
                }
                self.point = point;
            }
            tokio::task::yield_now().await;
        }
        let replay = prefix.folded_replay.ok_or_else(mismatch)?;
        if self.point.position != target
            || self.point.epoch != replay.applied_epoch
            || self.last_mutation != replay.last_mutation_position
            || u64::try_from(self.hlc) != Ok(prefix.applied_hlc_us)
        {
            return Err(mismatch());
        }
        Ok(())
    }
}
