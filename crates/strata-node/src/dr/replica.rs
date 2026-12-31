//! Deterministic read-only cross-region standby replica engine (`StandbyReadReplica`).
//!
//! Tails a mirrored secondary [`ObjectStore`] completely read-only (zero writes to the bucket),
//! loading mirrored `PartitionHead` snapshots, `KeyspaceSchema` versions, `SstManifest` + SST
//! tables, and `STSG` / `DegradedSegment` log archives into an in-memory read view.
//!
//! Serves local `EVENTUAL` and `BOUNDED_STALENESS` (`max_staleness_ms`) `Get`, `GetMany`, and
//! `Scan` reads with immediate TTL hiding while tracking exact HLC replication lag.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_keys::decode_tuple;
use strata_substrate::{Clock, Epoch, LogPosition, ObjectStore};

use crate::catalog::KeyspaceSchema;
use crate::cel::CelMatch;
use crate::coord::PartitionHead;
use crate::doc::{
    GetManyEntry, GetManyRequest, GetManyResult, ScanMetrics, ScanPage, ScanRequest, StoredDocument,
};

use super::DrError;
use super::replica_delta::{ReplicaDelta, ReplicaSyncCursor, fetch_replica_delta};
use super::replica_query::{
    compile_optional_cel, live_entry, match_scan_pattern, matches_cel, normalize_scan_limit,
    scan_bounds,
};
use super::replica_replay::{ReplicaEntry, adopt_manifest_base, merge_entry, trim_loaded_paths};

const MAX_TRACKED_SEGMENTS: usize = 200_000;

/// Static configuration for a read-only cross-region [`StandbyReadReplica`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandbyReplicaConfig {
    pub partition_id: String,
    pub generation: u64,
    /// Optional default bounded-staleness limit (in milliseconds) enforced on reads when callers
    /// do not supply an explicit per-request bound.
    pub default_max_staleness_ms: Option<u64>,
    /// Optional active-region endpoint hint returned to writers attempting to mutate a replica.
    pub active_region_hint: Option<String>,
}

impl StandbyReplicaConfig {
    /// Creates a config for `(generation, partition_id)` with no default staleness rejection.
    #[must_use]
    pub fn new(generation: u64, partition_id: impl Into<String>) -> Self {
        Self {
            partition_id: partition_id.into(),
            generation: generation.max(1),
            default_max_staleness_ms: None,
            active_region_hint: None,
        }
    }
}

/// Summary of one [`StandbyReadReplica::poll_once`] sync pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplicaSyncReport {
    pub head_updated: bool,
    pub schemas_updated: usize,
    pub manifests_applied: usize,
    pub segments_applied: usize,
    pub applied_position: LogPosition,
    pub applied_hlc_us: u64,
    pub replication_lag_us: u64,
}

/// Point-in-time status and replication lag telemetry for a [`StandbyReadReplica`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StandbyReplicaStatus {
    pub partition_id: String,
    pub generation: u64,
    pub applied_head_revision: u64,
    pub applied_epoch: Epoch,
    pub applied_position: LogPosition,
    pub applied_hlc_us: u64,
    pub replication_lag_us: u64,
    pub document_count: usize,
    pub synced_schemas: usize,
    pub synced_manifests: u64,
    pub synced_segments: usize,
    pub active_region_hint: Option<String>,
}

/// Read-only cross-region replica tailing a mirrored secondary [`ObjectStore`].
#[derive(Debug)]
pub struct StandbyReadReplica {
    cfg: StandbyReplicaConfig,
    latest_head: Option<PartitionHead>,
    applied_head_revision: u64,
    applied_manifest_version: u64,
    applied_epoch: Epoch,
    applied_position: LogPosition,
    applied_hlc_us: u64,
    schema_versions: BTreeMap<(String, String), (u64, u64)>,
    schemas: BTreeMap<(String, String), KeyspaceSchema>,
    loaded_segments: BTreeSet<String>,
    docs: BTreeMap<Bytes, ReplicaEntry>,
}

impl StandbyReadReplica {
    /// Creates an empty read-only standby replica ready to tail a mirrored bucket.
    #[must_use]
    pub fn new(cfg: StandbyReplicaConfig) -> Self {
        Self {
            cfg,
            latest_head: None,
            applied_head_revision: 0,
            applied_manifest_version: 0,
            applied_epoch: Epoch(0),
            applied_position: LogPosition(0),
            applied_hlc_us: 0,
            schema_versions: BTreeMap::new(),
            schemas: BTreeMap::new(),
            loaded_segments: BTreeSet::new(),
            docs: BTreeMap::new(),
        }
    }

    /// Returns the replica's immutable configuration.
    #[must_use]
    pub const fn config(&self) -> &StandbyReplicaConfig {
        &self.cfg
    }

    /// Returns the latest mirrored [`PartitionHead`] observed, if any.
    #[must_use]
    pub const fn latest_head(&self) -> Option<&PartitionHead> {
        self.latest_head.as_ref()
    }

    /// Returns the latest mirrored [`KeyspaceSchema`] for `(namespace, keyspace)`, if synced.
    #[must_use]
    pub fn schema(&self, namespace: &str, keyspace: &str) -> Option<&KeyspaceSchema> {
        self.schemas
            .get(&(namespace.to_owned(), keyspace.to_owned()))
    }

    /// Captures a lightweight sync cursor so [`Self::fetch_delta`] can run outside any write lock.
    #[must_use]
    pub fn sync_cursor(&self) -> ReplicaSyncCursor {
        ReplicaSyncCursor {
            partition_id: self.cfg.partition_id.clone(),
            generation: self.cfg.generation,
            applied_head_revision: self.applied_head_revision,
            applied_manifest_version: self.applied_manifest_version,
            schema_versions: self.schema_versions.clone(),
            loaded_segments: self.loaded_segments.clone(),
        }
    }

    /// Fetches and decodes newly mirrored objects without locking the replica's active read state.
    pub async fn fetch_delta<S: ObjectStore>(
        cursor: &ReplicaSyncCursor,
        mirrored_store: &S,
    ) -> Result<ReplicaDelta, DrError> {
        fetch_replica_delta(cursor, mirrored_store).await
    }

    /// Applies a pre-fetched [`ReplicaDelta`] in memory (pure CPU, no I/O).
    pub fn apply_delta(&mut self, delta: ReplicaDelta, now_us: u64) -> ReplicaSyncReport {
        let mut report = ReplicaSyncReport::default();
        if let Some((rev, head)) = delta.head
            && rev > self.applied_head_revision
        {
            self.applied_epoch = self.applied_epoch.max(head.epoch);
            self.applied_head_revision = rev;
            self.latest_head = Some(head);
            report.head_updated = true;
        }
        for (scope, ver, schema) in delta.schemas {
            if self
                .schema_versions
                .get(&scope)
                .is_none_or(|cur| ver > *cur)
            {
                self.schema_versions.insert(scope.clone(), ver);
                self.schemas.insert(scope, schema);
                report.schemas_updated += 1;
            }
        }
        if let Some(base) = delta.manifest
            && base.version > self.applied_manifest_version
        {
            let ver = base.version;
            let (ep, pos, hlc) = (
                base.writer_epoch,
                base.applied_position,
                base.applied_hlc_us,
            );
            adopt_manifest_base(base, &mut self.docs);
            self.applied_manifest_version = ver;
            self.advance_watermark(ep, pos, hlc);
            report.manifests_applied = 1;
        }
        for key in delta.segment_keys {
            if self.loaded_segments.insert(key) {
                report.segments_applied += 1;
            }
        }
        for (k, entry) in delta.segment_docs {
            merge_entry(&mut self.docs, k, entry);
        }
        self.advance_watermark(delta.max_epoch, delta.max_position, delta.max_hlc_us);
        trim_loaded_paths(&mut self.loaded_segments, MAX_TRACKED_SEGMENTS);
        report.applied_position = self.applied_position;
        report.applied_hlc_us = self.applied_hlc_us;
        report.replication_lag_us = self.lag_us(now_us);
        report
    }

    /// Polls `mirrored_store` read-only and applies any newly mirrored head, schemas,
    /// SST manifests, archive segments, and degraded segments.
    pub async fn poll_once<S: ObjectStore, C: Clock>(
        &mut self,
        mirrored_store: &S,
        clock: &C,
    ) -> Result<ReplicaSyncReport, DrError> {
        let cursor = self.sync_cursor();
        let delta = Self::fetch_delta(&cursor, mirrored_store).await?;
        Ok(self.apply_delta(delta, clock.wall().0))
    }

    /// Computes current replication lag in microseconds relative to wall clock `now_us`.
    #[must_use]
    pub const fn lag_us(&self, now_us: u64) -> u64 {
        if self.applied_hlc_us == 0 {
            0
        } else {
            now_us.saturating_sub(self.applied_hlc_us)
        }
    }

    /// Verifies that the replica's current replication lag does not exceed `max_staleness_ms`
    /// (falling back to [`StandbyReplicaConfig::default_max_staleness_ms`]).
    pub fn check_staleness(
        &self,
        now_us: u64,
        max_staleness_ms: Option<u64>,
    ) -> Result<(), DrError> {
        let Some(bound_ms) = max_staleness_ms.or(self.cfg.default_max_staleness_ms) else {
            return Ok(());
        };
        let lag_ms = self.lag_us(now_us) / 1_000;
        if lag_ms > bound_ms {
            return Err(DrError::ReplicaStale {
                lag_ms,
                max_staleness_ms: bound_ms,
            });
        }
        Ok(())
    }

    /// Point lookup over the standby replica's local state, hiding expired documents at `now_us`.
    pub fn get(
        &self,
        encoded_key: &[u8],
        now_us: u64,
        max_staleness_ms: Option<u64>,
    ) -> Result<Option<StoredDocument>, DrError> {
        self.check_staleness(now_us, max_staleness_ms)?;
        Ok(self.live_doc(encoded_key, now_us))
    }

    /// Batched point lookups preserving input key order.
    pub fn get_many(
        &self,
        encoded_keys: &[Bytes],
        now_us: u64,
        max_staleness_ms: Option<u64>,
    ) -> Result<Vec<Option<StoredDocument>>, DrError> {
        self.check_staleness(now_us, max_staleness_ms)?;
        Ok(encoded_keys
            .iter()
            .map(|k| self.live_doc(k, now_us))
            .collect())
    }

    /// Batched point lookups supporting optional CEL filtering and request-index correlation.
    pub fn get_many_request(
        &self,
        req: &GetManyRequest,
        now_us: u64,
        max_staleness_ms: Option<u64>,
    ) -> Result<GetManyResult, DrError> {
        self.check_staleness(now_us, max_staleness_ms)?;
        let filter = compile_optional_cel(req.filter_cel.as_deref())?;
        let mut entries = Vec::with_capacity(req.keys.len());
        let mut filter_errors = 0_u64;
        for (idx, key) in req.keys.iter().enumerate() {
            let mut filter_error = false;
            let document = self.live_doc(key, now_us).and_then(|doc| {
                let Some(prog) = filter.as_ref() else {
                    return Some(doc);
                };
                match decode_tuple(&doc.key)
                    .ok()
                    .map(|t| prog.eval_bool(&doc.json, &t))
                {
                    Some(CelMatch::Matched) => Some(doc),
                    Some(CelMatch::NotMatched) => None,
                    Some(CelMatch::RuntimeError) | None => {
                        filter_error = true;
                        filter_errors = filter_errors.saturating_add(1);
                        None
                    }
                }
            });
            entries.push(GetManyEntry {
                request_index: u32::try_from(idx).unwrap_or(u32::MAX),
                document,
                filter_error,
            });
        }
        Ok(GetManyResult {
            entries,
            read_position: self.applied_position,
            filter_errors,
        })
    }

    /// Executes a local `Scan` (exact, prefix, wildcard, range, CEL filter, reverse, pagination)
    /// against the standby replica's warm in-memory document state.
    pub fn scan(
        &self,
        req: &ScanRequest,
        now_us: u64,
        max_staleness_ms: Option<u64>,
    ) -> Result<ScanPage, DrError> {
        self.check_staleness(now_us, max_staleness_ms)?;
        let limit = normalize_scan_limit(req.limit)?;
        let plan = req.pattern.plan(req.total_levels)?;
        let filter = compile_optional_cel(req.filter_cel.as_deref())?;

        let (lo_bound, hi_bound) = scan_bounds(&plan.start, plan.end.as_ref(), req);
        let mut metrics = ScanMetrics::default();
        let mut docs = Vec::new();
        let mut has_more = false;

        let iter: Box<dyn Iterator<Item = (&Bytes, &ReplicaEntry)> + '_> = if req.reverse {
            Box::new(self.docs.range((lo_bound, hi_bound)).rev())
        } else {
            Box::new(self.docs.range((lo_bound, hi_bound)))
        };

        for (key, entry) in iter {
            metrics.keys_examined = metrics.keys_examined.saturating_add(1);
            let Some(doc) = live_entry(entry, now_us) else {
                continue;
            };
            let Some(tuple) = match_scan_pattern(key, &req.pattern) else {
                continue;
            };
            if !matches_cel(doc, &tuple, filter.as_ref(), &mut metrics) {
                continue;
            }
            if docs.len() == limit {
                has_more = true;
                break;
            }
            docs.push(doc.clone());
        }
        metrics.docs_returned = docs.len() as u64;
        let next_page_token = has_more
            .then(|| docs.last().map(|d| d.key.clone()))
            .flatten();
        Ok(ScanPage {
            documents: docs,
            next_page_token,
            metrics,
            read_position: self.applied_position,
        })
    }

    /// Returns all currently live (non-expired) documents in canonical sorted key order.
    #[must_use]
    pub fn live_documents(&self, now_us: u64) -> Vec<StoredDocument> {
        self.docs
            .values()
            .filter_map(|entry| live_entry(entry, now_us).cloned())
            .collect()
    }

    /// Returns current replication progress and lag telemetry.
    #[must_use]
    pub fn status(&self, now_us: u64) -> StandbyReplicaStatus {
        let live_docs = self
            .docs
            .values()
            .filter(|e| live_entry(e, now_us).is_some())
            .count();
        StandbyReplicaStatus {
            partition_id: self.cfg.partition_id.clone(),
            generation: self.cfg.generation,
            applied_head_revision: self.applied_head_revision,
            applied_epoch: self.applied_epoch,
            applied_position: self.applied_position,
            applied_hlc_us: self.applied_hlc_us,
            replication_lag_us: self.lag_us(now_us),
            document_count: live_docs,
            synced_schemas: self.schemas.len(),
            synced_manifests: self.applied_manifest_version,
            synced_segments: self.loaded_segments.len(),
            active_region_hint: self.cfg.active_region_hint.clone(),
        }
    }

    /// Returns the error to surface when a client attempts a mutation against this read replica.
    #[must_use]
    pub fn read_only_error(&self) -> DrError {
        DrError::ReadOnlyReplica {
            active_region_hint: self.cfg.active_region_hint.clone(),
        }
    }

    fn advance_watermark(&mut self, epoch: Epoch, position: LogPosition, hlc_us: u64) {
        self.applied_epoch = self.applied_epoch.max(epoch);
        self.applied_position = self.applied_position.max(position);
        self.applied_hlc_us = self.applied_hlc_us.max(hlc_us);
    }

    fn live_doc(&self, key: &[u8], now_us: u64) -> Option<StoredDocument> {
        self.docs
            .get(key)
            .and_then(|entry| live_entry(entry, now_us))
            .cloned()
    }
}
