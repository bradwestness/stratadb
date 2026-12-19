//! Applies the local replica's confirmed prefix for eventual point reads.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Semaphore;

use strata_substrate::{Clock, LogDevice, LogEntry, LogPosition, SharedPrimaryStore, StoreError};

use crate::repl::{LogRecord, ReplicaState};
use crate::sst::{BaseSnapshot, SstStoreError, manifest::ManifestScope};

use super::{
    CommittedMutation, DocError, DocLogRecord, DocumentVersion, PointRead, StoredDocument,
    state::DocumentState, validate::validate_encoded_key,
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
    state: DocumentState,
    position: LogPosition,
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
    pub async fn capture(&self, key: &[u8]) -> Result<Option<PointRead>, DocError> {
        validate_encoded_key(key)?;
        {
            let applied = self.applied();
            if !applied.needs_suffix() {
                return Ok((applied.position != LogPosition(0))
                    .then(|| applied.state.capture(key, applied.position)));
            }
        }
        self.capture_from_suffix(key).await.map(Some)
    }

    async fn capture_from_suffix(&self, key: &[u8]) -> Result<PointRead, DocError> {
        let _permit = self
            .suffix_reads
            .try_acquire()
            .map_err(|_| DocError::ReplicaSuffixUnavailable)?;
        let target = self.replica.document_commit_index().await;
        let mut read = {
            let mut applied = self.applied();
            let read = applied.state.capture(key, applied.position);
            if !applied.needs_suffix() {
                return Ok(read);
            }
            if target < applied.position.max(applied.suffix_target) {
                return Err(DocError::ReplicaSuffixUnavailable);
            }
            // A partial fold can free overlay space before the worker catches
            // up. Keep scanning until it reaches the position reads could see.
            applied.suffix_target = target;
            read
        };
        let mut cursor = read.position();
        while cursor < target {
            let page = self
                .replica
                .committed_document_page(cursor, Some(target))
                .await?;
            if page.is_empty() {
                return Err(DocError::ReplicaSuffixUnavailable);
            }
            for entry in page {
                check_successor(cursor, entry.position)?;
                if let Some(changed) = point_effect(&entry, key)? {
                    read = changed;
                }
                cursor = entry.position;
            }
            tokio::task::yield_now().await;
        }
        read.position = target;
        Ok(read)
    }

    /// Reconciles interrupted journal I/O and applies one bounded committed page.
    /// Returns whether the applied prefix advanced.
    pub async fn apply_page(&self, log: &impl LogDevice) -> Result<bool, DocError> {
        // Suffix reads still need the reconciled journal when overlay admission stops.
        self.replica.resync(log).await?;
        let start = {
            let applied = self.applied();
            if applied.overflowed {
                return Ok(false);
            }
            applied.position
        };
        let entries = self.replica.committed_document_page(start, None).await?;
        let mut applied = self.applied();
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
        Ok(self.replica.document_commit_index().await != LogPosition(0))
    }

    /// Pins a newer content-bound SST base covered by this replica's commit index.
    /// Object reads and verification complete before updating the applied view.
    pub async fn refresh_base<E: SharedPrimaryStore>(&self, env: &E) -> Result<bool, DocError> {
        let committed = self.replica.document_commit_index().await;
        if committed == LogPosition(0) {
            return Ok(false);
        }
        let base = self.load_base(env).await?;
        if !base.is_content_bound() || base.applied_position() > committed {
            return Ok(false);
        }
        let previous = {
            let applied = self.applied();
            if base.manifest().is_none_or(|manifest| {
                manifest.manifest_version.get() <= applied.state.base_version()
            }) {
                return Ok(false);
            }
            // Only verified snapshots enter the replica view.
            applied.state.base_snapshot::<E::PrimaryStore>()
        };
        base.verify_tables(env.clock(), previous.as_deref()).await?;
        let covered = base.applied_position();
        if covered > self.replica.document_commit_index().await {
            return Ok(false);
        }
        let mut applied = self.applied();
        if !applied.state.advance_base(Arc::new(base)) {
            return Ok(false);
        }
        applied.overlay_bytes = applied.state.overlay_cost();
        applied.overflowed = false;
        applied.position = applied.position.max(covered);
        Ok(true)
    }

    async fn load_base<E: SharedPrimaryStore>(
        &self,
        env: &E,
    ) -> Result<BaseSnapshot<'static, E::PrimaryStore>, SstStoreError> {
        tokio::select! {
            biased;
            () = env.clock().sleep(MANIFEST_READ_TIMEOUT) => {
                Err(SstStoreError::Store(StoreError::Unavailable("replica SST manifest read timed out".into())))
            }
            base = BaseSnapshot::load_cached_with_readback(
                env.shared_primary_store(), self.scope.clone(), env.shared_clock()
            ) => base,
        }
    }

    fn applied(&self) -> MutexGuard<'_, AppliedPrefix> {
        self.applied.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl AppliedPrefix {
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
            self.overlay_bytes = self.state.apply_bounded(
                DocumentVersion {
                    epoch: entry.epoch,
                    position: entry.position,
                },
                &DocLogRecord::decode(payload)?,
                self.overlay_bytes,
                OVERLAY_LIMIT,
            )?;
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

fn point_effect(entry: &LogEntry, key: &[u8]) -> Result<Option<PointRead>, DocError> {
    let Some(payload) = LogRecord::data_payload(&entry.payload)? else {
        return Ok(None);
    };
    let record = DocLogRecord::decode(payload)?;
    let changed = record
        .mutations
        .iter()
        .rev()
        .filter_map(CommittedMutation::effect)
        .find(|(affected, _)| affected.as_ref() == key);
    Ok(changed.map(|(key, value)| {
        let document = value.map(|json| StoredDocument {
            key: Bytes::clone(key),
            json: Bytes::clone(json),
            version: DocumentVersion {
                epoch: entry.epoch,
                position: entry.position,
            },
            updated_at_micros: record.updated_at_micros,
        });
        PointRead::applied(document, entry.position)
    }))
}
