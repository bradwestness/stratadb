//! Applies the local replica's confirmed prefix for eventual point reads.

use std::future::Future;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Semaphore;

use strata_substrate::{
    Clock, LogDevice, LogEntry, LogPosition, LogReplayBase, SharedPrimaryStore, StoreError,
};

use crate::repl::{LogRecord, ReplError, ReplicaState, replica::DocumentBoundary};
use crate::sst::{
    BaseSnapshot, SstStoreError,
    manifest::{ManifestScope, ManifestSnapshot, ManifestStore},
};

use super::{
    CommittedMutation, DocError, DocLogRecord, DocumentReplayContext, DocumentVersion, PointRead,
    StoredDocument, state::DocumentState, validate::validate_encoded_key,
};

const MAX_SUFFIX_READS: usize = 4;
const OVERLAY_LIMIT: usize = 64 * 1024 * 1024;
const MANIFEST_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// A read view maintained from one replica's locally committed journal and verified SST base.
pub struct ReplicaDocumentView {
    replica: Arc<ReplicaState>,
    scope: ManifestScope,
    applied: Mutex<AppliedPrefix>,
    suffix_reads: Semaphore,
}

#[derive(Default)]
struct AppliedPrefix {
    reset_count: u64,
    state: DocumentState,
    position: LogPosition,
    committed_hlc_us: u64,
    overlay_bytes: usize,
    overflowed: bool,
    suffix_target: LogPosition,
}

impl ReplicaDocumentView {
    /// Starts a document view for the given replica and cluster generation.
    pub fn new(generation: NonZeroU64, replica: Arc<ReplicaState>) -> Result<Self, DocError> {
        let scope =
            ManifestScope::new(generation, replica.partition_id()).map_err(SstStoreError::from)?;
        let mut applied = AppliedPrefix::default();
        applied.state.enable_overlay();
        Ok(Self {
            replica,
            scope,
            applied: Mutex::new(applied),
            suffix_reads: Semaphore::new(MAX_SUFFIX_READS),
        })
    }

    /// Captures one key from the applied prefix, or scans the confirmed
    /// suffix when the overlay cannot fit the next record.
    /// Returns `None` before any confirmed prefix exists.
    pub async fn capture(
        &self,
        log: &impl LogDevice,
        key: &[u8],
    ) -> Result<Option<PointRead>, DocError> {
        self.capture_at(log, key, 0).await
    }

    /// Captures one key using `effective_now_us` (floored by applied HLC) for TTL hiding (`T1`).
    pub async fn capture_at(
        &self,
        log: &impl LogDevice,
        key: &[u8],
        effective_now_us: u64,
    ) -> Result<Option<PointRead>, DocError> {
        validate_encoded_key(key)?;
        let (read, suffix, reset_count) = {
            let mut applied = self.applied();
            log.with_replay_anchor(|anchor| {
                if let Some(anchor) = anchor {
                    applied.reset_to(anchor.reset_count);
                }
                let now_us = applied.committed_hlc_us.max(effective_now_us);
                (
                    applied.state.capture(key, applied.position, now_us),
                    applied.needs_suffix(),
                    applied.reset_count,
                )
            })
            .map_err(ReplError::from)?
            .ok_or(ReplError::ReplayAnchorChanged)?
        };
        if !suffix {
            return Ok((read.position() != LogPosition(0)).then_some(read));
        }
        self.capture_from_suffix(log, key, reset_count, effective_now_us)
            .await
            .map(Some)
    }

    async fn capture_from_suffix(
        &self,
        log: &impl LogDevice,
        key: &[u8],
        reset_count: u64,
        effective_now_us: u64,
    ) -> Result<PointRead, DocError> {
        let _permit = self
            .suffix_reads
            .try_acquire()
            .map_err(|_| DocError::ReplicaSuffixUnavailable)?;
        let boundary = self.replica.document_boundary(log).await?;
        if boundary.reset_count != reset_count {
            return Err(DocError::ReplicaSuffixUnavailable);
        }
        let target = boundary.committed;
        let read = {
            let mut applied = self.applied();
            if applied.reset_count != reset_count {
                return Err(DocError::ReplicaSuffixUnavailable);
            }
            let now_us = applied.committed_hlc_us.max(effective_now_us);
            if !applied.needs_suffix() {
                return Ok(applied.state.capture(key, applied.position, now_us));
            }
            if target < applied.position.max(applied.suffix_target) {
                return Err(DocError::ReplicaSuffixUnavailable);
            }
            // A partial fold can free overlay space before the worker catches
            // up. Keep scanning until it reaches the position reads could see.
            applied.suffix_target = target;
            applied.state.capture(key, applied.position, now_us)
        };
        let read = self.read_suffix(key, read, target, reset_count).await?;
        let current = self.replica.document_boundary(log).await?;
        if current.reset_count != reset_count || current.committed < target {
            return Err(DocError::ReplicaSuffixUnavailable);
        }
        Ok(read)
    }

    async fn read_suffix(
        &self,
        key: &[u8],
        mut read: PointRead,
        target: LogPosition,
        reset_count: u64,
    ) -> Result<PointRead, DocError> {
        let mut cursor = read.position();
        let mut now_us = read.effective_now_us;
        while cursor < target {
            let page = self
                .replica
                .committed_document_page(cursor, Some(target), reset_count)
                .await?;
            if page.is_empty() {
                return Err(DocError::ReplicaSuffixUnavailable);
            }
            for entry in page {
                check_successor(cursor, entry.position)?;
                if let Some((changed, entry_hlc)) = point_effect(&entry, key, now_us)? {
                    now_us = now_us.max(entry_hlc);
                    read = changed;
                }
                cursor = entry.position;
            }
            tokio::task::yield_now().await;
        }
        read.position = target;
        read.effective_now_us = now_us;
        Ok(read)
    }

    /// Reconciles interrupted journal I/O and applies one bounded committed page.
    /// Returns whether the applied prefix advanced.
    pub async fn apply_page(&self, log: &impl LogDevice) -> Result<bool, DocError> {
        // Suffix reads still need the reconciled journal when overlay admission stops.
        self.replica.resync(log).await?;
        let boundary = self.replica.document_boundary(log).await?;
        let start = {
            let mut applied = self.applied();
            if applied.reset_count > boundary.reset_count {
                return Ok(false);
            }
            applied.reset_to(boundary.reset_count);
            if applied.overflowed {
                return Ok(false);
            }
            applied.position
        };
        let entries = self
            .replica
            .committed_document_page(start, None, boundary.reset_count)
            .await?;
        let mut applied = self.applied();
        if applied.reset_count != boundary.reset_count {
            return Ok(false);
        }
        let before = applied.position;
        for entry in entries {
            match applied.apply_entry(&entry) {
                Err(DocError::ReplicaOverlayFull { .. }) => {
                    applied.overflowed = true;
                    break;
                }
                result => result?,
            }
        }
        Ok(applied.position > before)
    }

    /// Reconciles interrupted journal I/O before checking for a confirmed prefix.
    pub async fn has_committed_prefix(&self, log: &impl LogDevice) -> Result<bool, DocError> {
        self.replica.resync(log).await?;
        Ok(self.replica.document_boundary(log).await?.committed != LogPosition(0))
    }

    /// Pins a newer content-bound SST base covered by this replica's commit index.
    /// Reclaimed journals also verify the immutable fold named by the local cut.
    /// Object reads complete before the final check of the local replay and commit boundary.
    pub async fn refresh_base<E: SharedPrimaryStore>(
        &self,
        log: &impl LogDevice,
        env: &E,
    ) -> Result<bool, DocError> {
        self.replica.resync(log).await?;
        let boundary = self.replica.document_boundary(log).await?;
        if boundary.committed == LogPosition(0) {
            return Ok(false);
        }
        let (previous_version, previous) = {
            let mut applied = self.applied();
            if applied.reset_count > boundary.reset_count {
                return Ok(false);
            }
            applied.reset_to(boundary.reset_count);
            // Only verified snapshots enter the replica view.
            (
                applied.state.base_version(),
                applied.state.base_snapshot::<E::PrimaryStore>(),
            )
        };
        let Some(base) = self
            .load_base(env, &boundary, previous_version, previous.as_deref())
            .await?
        else {
            return Ok(false);
        };
        let covered = base.applied_position();
        let base_hlc = base
            .manifest()
            .map_or(0, |manifest| manifest.applied_hlc_us);
        let epoch = base
            .manifest()
            .and_then(|manifest| manifest.folded_replay)
            .map(|replay| replay.applied_epoch);
        let installed = self
            .replica
            .install_committed_document_base(log, &boundary, covered, epoch, || {
                // Capture can hold the overlay mutex while acquiring the journal read guard.
                let Some(mut applied) = self.try_applied() else {
                    return false;
                };
                applied.reset_to(boundary.reset_count);
                if !applied.state.advance_base(Arc::new(base)) {
                    return false;
                }
                applied.overlay_bytes = applied.state.overlay_cost();
                applied.overflowed = false;
                applied.position = applied.position.max(covered);
                applied.committed_hlc_us = applied.committed_hlc_us.max(base_hlc);
                true
            })
            .await?;
        if !installed {
            self.replica.resync(log).await?;
        }
        Ok(installed)
    }

    async fn load_base<E: SharedPrimaryStore>(
        &self,
        env: &E,
        boundary: &DocumentBoundary,
        previous_version: u64,
        previous: Option<&BaseSnapshot<'static, E::PrimaryStore>>,
    ) -> Result<Option<BaseSnapshot<'static, E::PrimaryStore>>, DocError> {
        let reclaimed = boundary.base.as_ref().filter(|base| base.context.is_some());
        let committed_cut = reclaimed.filter(|base| {
            base.point.position <= boundary.committed
                && previous
                    .is_none_or(|installed| installed.applied_position() < base.point.position)
        });
        let preferred = manifest_read(
            env.clock(),
            self.load_current_base(env, boundary.committed, reclaimed, previous_version),
        )
        .await;
        let preferred = match preferred {
            Ok(Some(base)) => match base.verify_tables(env.clock(), previous).await {
                Ok(()) => return Ok(Some(base)),
                Err(error) => Err(error.into()),
            },
            other => other,
        };
        // The local cut names an independent checkpoint. Give it a fresh
        // deadline even if reading CURRENT used its entire budget.
        if let Some(cut) = committed_cut {
            let base = manifest_read(env.clock(), self.load_cut_base(env, cut)).await?;
            base.verify_tables(env.clock(), previous).await?;
            return Ok(Some(base));
        }
        preferred
    }

    async fn load_current_base<E: SharedPrimaryStore>(
        &self,
        env: &E,
        committed: LogPosition,
        reclaimed: Option<&LogReplayBase>,
        previous_version: u64,
    ) -> Result<Option<BaseSnapshot<'static, E::PrimaryStore>>, DocError> {
        let manifests = ManifestStore::new(env, self.scope.clone())
            .map_err(SstStoreError::from)?
            .with_background_readback();
        let Some(current) = manifests
            .load_current()
            .await
            .map_err(SstStoreError::from)?
        else {
            return Ok(None);
        };
        if current.applied_position > committed {
            return Ok(None);
        }
        let Some(manifest) = manifests
            .read_visible(&current)
            .await
            .map_err(SstStoreError::from)?
        else {
            return Ok(None);
        };
        if manifest.manifest_version.get() <= previous_version || !manifest.is_content_bound() {
            return Ok(None);
        }
        if let Some(replay) = reclaimed {
            DocumentReplayContext::verify_coverage(
                replay,
                &self.scope,
                (&manifest).into(),
                env.primary_store(),
            )
            .await?;
        }
        Ok(Some(BaseSnapshot::pin_published(
            env.shared_primary_store(),
            self.scope.clone(),
            env.shared_clock(),
            ManifestSnapshot {
                current,
                manifest: Some(manifest),
            },
        )?))
    }

    async fn load_cut_base<E: SharedPrimaryStore>(
        &self,
        env: &E,
        cut: &LogReplayBase,
    ) -> Result<BaseSnapshot<'static, E::PrimaryStore>, DocError> {
        let context = DocumentReplayContext::from_base(cut, &self.scope)?;
        let checkpoint = context.load_checkpoint(env.primary_store()).await?;
        Ok(BaseSnapshot::pin_checkpoint(
            env.shared_primary_store(),
            self.scope.clone(),
            env.shared_clock(),
            checkpoint,
        )?)
    }

    fn try_applied(&self) -> Option<MutexGuard<'_, AppliedPrefix>> {
        match self.applied.try_lock() {
            Ok(applied) => Some(applied),
            Err(TryLockError::Poisoned(error)) => Some(error.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        }
    }

    fn applied(&self) -> MutexGuard<'_, AppliedPrefix> {
        self.applied.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

async fn manifest_read<T>(
    clock: &impl Clock,
    read: impl Future<Output = Result<T, DocError>>,
) -> Result<T, DocError> {
    tokio::select! {
        biased;
        () = clock.sleep(MANIFEST_READ_TIMEOUT) => {
            Err(SstStoreError::Store(StoreError::Unavailable("replica SST manifest read timed out".into())).into())
        }
        result = read => result,
    }
}

impl AppliedPrefix {
    fn reset_to(&mut self, reset_count: u64) {
        if self.reset_count != reset_count {
            *self = Self {
                reset_count,
                ..Self::default()
            };
            self.state.enable_overlay();
        }
    }

    fn needs_suffix(&self) -> bool {
        self.overflowed || self.position < self.suffix_target
    }

    fn apply_entry(&mut self, entry: &LogEntry) -> Result<(), DocError> {
        // A base install or another page can cover entries fetched before acquiring this lock.
        if entry.position <= self.position {
            return Ok(());
        }
        check_successor(self.position, entry.position)?;
        if let Some(payload) = LogRecord::data_payload(&entry.payload)? {
            let decoded = DocLogRecord::decode(payload)?;
            self.overlay_bytes = self.state.apply_bounded(
                DocumentVersion {
                    epoch: entry.epoch,
                    position: entry.position,
                },
                &decoded,
                self.overlay_bytes,
                OVERLAY_LIMIT,
            )?;
            let hlc = u64::try_from(decoded.updated_at_micros).unwrap_or(0);
            self.committed_hlc_us = self.committed_hlc_us.max(hlc);
        }
        self.position = entry.position;
        Ok(())
    }
}

fn check_successor(after: LogPosition, position: LogPosition) -> Result<(), DocError> {
    if after.0.checked_add(1) != Some(position.0) {
        return Err(DocError::Codec(format!(
            "non-contiguous applied replica journal at position {} after {}",
            position.0, after.0
        )));
    }
    Ok(())
}

fn point_effect(
    entry: &LogEntry,
    key: &[u8],
    now_us: u64,
) -> Result<Option<(PointRead, u64)>, DocError> {
    let Some(payload) = LogRecord::data_payload(&entry.payload)? else {
        return Ok(None);
    };
    let record = DocLogRecord::decode(payload)?;
    let entry_hlc = u64::try_from(record.updated_at_micros).unwrap_or(0);
    let changed = record
        .mutations
        .iter()
        .rev()
        .filter_map(CommittedMutation::effect_with_expiry)
        .find(|(affected, _)| affected.as_ref() == key);
    Ok(changed.map(|(key, value)| {
        let document = value.map(|(json, expiry)| StoredDocument {
            key: Bytes::clone(key),
            json: Bytes::clone(json),
            version: DocumentVersion {
                epoch: entry.epoch,
                position: entry.position,
            },
            updated_at_micros: record.updated_at_micros,
            expiry,
        });
        (
            PointRead::applied(document, entry.position, now_us.max(entry_hlc)),
            entry_hlc,
        )
    }))
}
