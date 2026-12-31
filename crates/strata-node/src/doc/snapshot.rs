//! Single-partition consistent `Snapshot` cuts (`FrozenSnapshotCut`) and replica eventual
//! query execution (`Scan`, `GetMany`) plus live schema limit hot-reloading.

use bytes::Bytes;
use strata_substrate::{Clock, Env, LogDevice, LogEntry, LogPosition};

use crate::repl::LogRecord;

use super::error::DocError;
use super::get_many::{GetManyRequest, GetManyResult, execute_get_many_on_state};
use super::record::{CommittedMutation, DocLogRecord};
use super::replica_view::ReplicaDocumentView;
use super::scan::{ScanPage, ScanPattern, ScanRequest, execute_scan};
use super::state::{DocumentState, PointRead};
use super::store::PartitionDocumentStore;
use super::types::{DocumentVersion, StoredDocument};

/// Default maximum documents emitted per [`SnapshotPage`].
pub const DEFAULT_SNAPSHOT_BATCH_SIZE: usize = 256;

/// Hard maximum documents permitted per [`SnapshotPage`].
pub const MAX_SNAPSHOT_BATCH_SIZE: usize = 1_000;

/// Single-partition consistent snapshot cut request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotRequest {
    /// Exclusive encoded key cursor from the previous batch (`None` starts at partition minimum).
    pub resume_after: Option<Bytes>,
    /// Maximum documents per page (`0` uses [`DEFAULT_SNAPSHOT_BATCH_SIZE`]).
    pub batch_size: usize,
}

/// One key-ordered page of live non-expired documents cut at linearizable `snapshot_position`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotPage {
    pub documents: Vec<StoredDocument>,
    pub snapshot_position: DocumentVersion,
    pub resume_after: Option<Bytes>,
    pub done: bool,
}

/// Immutable point-in-time snapshot of a partition's memtable + SST base pinned at one
/// linearizable `snapshot_position` (`specs/proto.md` §3).
///
/// Capturing this cut releases the owner mutex immediately while guaranteeing every streamed
/// page observes the exact same cut without cross-page write skew.
#[derive(Clone)]
pub struct FrozenSnapshotCut {
    state: DocumentState,
    snapshot_position: DocumentVersion,
    now_us: u64,
}

impl FrozenSnapshotCut {
    /// Returns the pinned linearizable cut version shared by every page of this snapshot.
    #[must_use]
    pub const fn snapshot_position(&self) -> DocumentVersion {
        self.snapshot_position
    }

    /// Returns the SST base manifest version pinned by this frozen cut (`0` if memtable-only).
    #[must_use]
    pub const fn base_manifest_version(&self) -> u64 {
        self.state.base_version()
    }

    /// Reads the next key-ordered page after `resume_after` from this frozen cut.
    pub async fn next_page<E: Env>(
        &self,
        env: &E,
        resume_after: Option<Bytes>,
        batch_size: usize,
    ) -> Result<SnapshotPage, DocError> {
        let limit = if batch_size == 0 {
            DEFAULT_SNAPSHOT_BATCH_SIZE
        } else {
            batch_size.min(MAX_SNAPSHOT_BATCH_SIZE)
        };
        let page = execute_scan(
            &self.state,
            self.snapshot_position.position,
            self.now_us,
            env.clock().now().0,
            env,
            &ScanRequest {
                pattern: ScanPattern::new(),
                limit,
                page_token: resume_after,
                reverse: false,
                include_metrics: false,
                ..ScanRequest::default()
            },
        )
        .await?;
        let done = page.next_page_token.is_none();
        let next_resume = page
            .next_page_token
            .or_else(|| page.documents.last().map(|d| d.key.clone()));
        Ok(SnapshotPage {
            documents: page.documents,
            snapshot_position: self.snapshot_position,
            resume_after: next_resume,
            done,
        })
    }
}

impl PartitionDocumentStore {
    /// Captures a single linearizable point-in-time [`FrozenSnapshotCut`] pinned at one
    /// `snapshot_position` so multi-page `Snapshot` streams never observe cross-page skew.
    pub async fn capture_snapshot_cut<E: Env>(
        &mut self,
        env: &E,
    ) -> Result<FrozenSnapshotCut, DocError> {
        self.confirm_read_authority(env).await?;
        let now_us = self.effective_expiry_now_us(env);
        let snapshot_position = DocumentVersion {
            epoch: self.owner().head().epoch,
            position: self.applied_position,
        };
        Ok(FrozenSnapshotCut {
            state: self.state.clone(),
            snapshot_position,
            now_us,
        })
    }

    /// Reads one key-ordered page of live non-expired documents at a linearizable owner cut
    /// (`snapshot_position`) for gap-free `Snapshot -> Subscribe` handoff (`specs/proto.md` §3).
    pub async fn snapshot_page<E: Env>(
        &mut self,
        env: &E,
        req: &SnapshotRequest,
    ) -> Result<SnapshotPage, DocError> {
        let cut = self.capture_snapshot_cut(env).await?;
        cut.next_page(env, req.resume_after.clone(), req.batch_size)
            .await
    }

    /// Hot-reloads keyspace schema limits (`default_ttl_s`, `max_group_bytes`) on an active owner.
    pub const fn update_schema_limits(
        &mut self,
        default_ttl_s: Option<u32>,
        max_group_bytes: Option<u64>,
    ) {
        self.config.default_ttl_s = default_ttl_s;
        self.config.max_group_bytes = max_group_bytes;
    }

    /// Installs or clears the live automatic replication shrink/reconfig policy (`A4`).
    pub fn set_reconfig_policy(&mut self, policy: Option<crate::repl::ReconfigPolicy>) {
        self.config.reconfig_policy = policy;
    }
}

impl ReplicaDocumentView {
    /// Executes an eventual `Scan` on a non-owner replica's locally applied document view.
    pub async fn scan_eventual<E: Env>(
        &self,
        env: &E,
        log: &impl LogDevice,
        req: &ScanRequest,
        effective_now_us: u64,
    ) -> Result<Option<ScanPage>, DocError> {
        let Some((state, position, now_us)) = self.snapshot_applied_state(log, effective_now_us)?
        else {
            return Ok(None);
        };
        execute_scan(&state, position, now_us, env.clock().now().0, env, req)
            .await
            .map(Some)
    }

    /// Executes an eventual `GetMany` on a non-owner replica's locally applied document view.
    pub async fn get_many_eventual(
        &self,
        log: &impl LogDevice,
        req: &GetManyRequest,
        effective_now_us: u64,
    ) -> Result<Option<GetManyResult>, DocError> {
        let Some((state, position, now_us)) = self.snapshot_applied_state(log, effective_now_us)?
        else {
            return Ok(None);
        };
        execute_get_many_on_state(&state, position, now_us, req)
            .await
            .map(Some)
    }
}

pub(super) fn check_successor(after: LogPosition, position: LogPosition) -> Result<(), DocError> {
    if after.0.checked_add(1) != Some(position.0) {
        return Err(DocError::Codec(format!(
            "non-contiguous applied replica journal at position {} after {}",
            position.0, after.0
        )));
    }
    Ok(())
}

pub(super) fn point_effect(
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
