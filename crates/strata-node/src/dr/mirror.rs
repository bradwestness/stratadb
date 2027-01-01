//! Cross-region/cross-cloud secondary object-store dual-upload mirroring (`specs/formats.md` §5.4).
//!
//! Primary object storage remains the sole synchronous durability authority (`OS1`–`OS12`).
//! Immutable artifacts (`segments/`, `history/`, `sst/`, `manifests/m-*`, `routing/v-*`,
//! `pitr/`, `audit/`, `degraded/`) plus versioned immutable snapshots of mutable metadata
//! (`head/v-{revision}.json` and `schema/v-{schema_version}-{state_version}.json`) are
//! asynchronously mirrored to a secondary [`ObjectStore`] via idempotent `PutMode::Create`.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

use crate::coord::error::validate_segment_id;

use super::DrError;

/// Maximum pending items buffered in one [`DualUploadMirror`] queue.
pub const MAX_MIRROR_QUEUE: usize = 10_000;

const MIRRORED_PATH_MARKERS: &[&str] = &[
    "/segments/",
    "/history/",
    "/sst/",
    "/manifests/m-",
    "/manifests/cuts/",
    "/journal-cuts/",
    "/catalogs/",
    "/keyspace_ids/",
    "/routing/v-",
    "/pitr/",
    "/audit/",
    "/degraded/",
    "/head/v-",
    "/schema/v-",
    "/access/v-",
];

/// Returns `true` when `path` belongs to the DR-mirrored subset defined by `specs/formats.md` §5.4.
///
/// Mirrors immutable data/metadata artifacts (`segments/`, `history/`, `sst/`, `manifests/m-`,
/// `routing/v-`, `pitr/`, `audit/`, `degraded/`, `head/v-`, `schema/v-`, `access/v-`) and
/// explicitly excludes ephemeral cluster state (`cluster/nodes/`, `leases/`, `consumers/`,
/// `fences/`, `advice/`, mutable `head`/`schema`/`_access` keys).
#[must_use]
pub fn should_mirror_path(path: &str) -> bool {
    !is_excluded_volatile_path(path) && MIRRORED_PATH_MARKERS.iter().any(|m| path.contains(m))
}

fn is_excluded_volatile_path(path: &str) -> bool {
    path.starts_with("cluster/nodes/")
        || path.contains("/cluster/nodes/")
        || path.contains("/leases/")
        || path.contains("/consumers/")
        || path.contains("/fences/")
        || path.contains("/advice/")
        || path.ends_with("/head")
        || path.ends_with("/schema.json")
        || path.ends_with("/_access.json")
        || path.ends_with("/routing/current")
        || path.ends_with("/manifests/current")
}

/// Builds the secondary-store immutable snapshot path for a partition head revision
/// (`partitions/{pid}/head/v-{revision:020}.json`).
pub fn versioned_head_mirror_path(
    partition_id: &str,
    revision: u64,
) -> Result<ObjectPath, DrError> {
    validate_segment_id(partition_id)?;
    if revision == 0 {
        return Err(DrError::InvalidPath(
            "head revision must be >= 1".to_owned(),
        ));
    }
    ObjectPath::parse(format!(
        "partitions/{partition_id}/head/v-{revision:020}.json"
    ))
    .map_err(|e| DrError::InvalidPath(e.to_string()))
}

/// Builds the secondary-store immutable snapshot path for a keyspace schema version
/// (`gen-{g}/keyspaces/{ns}/{ks}/schema/v-{schema_version:020}-{state_version:020}.json`).
pub fn versioned_schema_mirror_path(
    generation: u64,
    namespace: &str,
    keyspace: &str,
    schema_version: u64,
    state_version: u64,
) -> Result<ObjectPath, DrError> {
    if generation == 0 {
        return Err(DrError::InvalidPath("generation must be >= 1".to_owned()));
    }
    validate_segment_id(namespace)?;
    validate_segment_id(keyspace)?;
    ObjectPath::parse(format!(
        "gen-{generation}/keyspaces/{namespace}/{keyspace}/schema/v-{schema_version:020}-{state_version:020}.json"
    ))
    .map_err(|e| DrError::InvalidPath(e.to_string()))
}

/// Builds the immutable versioned snapshot path for a namespace RBAC access policy
/// (`gen-{g}/catalog/{ns}/access/v-{version:020}.json`).
pub fn versioned_access_mirror_path(
    generation: u64,
    namespace: &str,
    version: u64,
) -> Result<ObjectPath, DrError> {
    if generation == 0 {
        return Err(DrError::InvalidPath("generation must be >= 1".to_owned()));
    }
    if version == 0 {
        return Err(DrError::InvalidPath(
            "access version must be >= 1".to_owned(),
        ));
    }
    validate_segment_id(namespace)?;
    ObjectPath::parse(format!(
        "gen-{generation}/catalog/{namespace}/access/v-{version:020}.json"
    ))
    .map_err(|e| DrError::InvalidPath(e.to_string()))
}

/// Queued item awaiting idempotent upload to the secondary DR [`ObjectStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MirrorItem {
    /// Copy an immutable object verbatim from primary to secondary at the same path.
    Immutable { path: ObjectPath },
    /// Upload an already-serialized versioned snapshot (`head/v-*` or `schema/v-*`) directly.
    Snapshot {
        mirror_path: ObjectPath,
        payload: Bytes,
    },
}

/// Cumulative deterministic counters for a [`DualUploadMirror`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MirrorStats {
    pub uploaded: u64,
    pub skipped_existing: u64,
    pub failed: u64,
    pub pending: usize,
}

/// Summary of one [`DualUploadMirror::flush_all`] pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MirrorFlushReport {
    pub uploaded: usize,
    pub skipped_existing: usize,
    pub failed: usize,
    pub remaining: usize,
}

/// Deterministic bounded dual-upload DR mirror queue (`BTreeMap` ordered by destination path).
#[derive(Clone, Debug, Default)]
pub struct DualUploadMirror {
    queue: BTreeMap<String, MirrorItem>,
    uploaded: u64,
    skipped_existing: u64,
    failed: u64,
}

impl DualUploadMirror {
    /// Creates an empty DR mirror queue.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            queue: BTreeMap::new(),
            uploaded: 0,
            skipped_existing: 0,
            failed: 0,
        }
    }

    /// Enqueues an immutable primary object path if [`should_mirror_path`] permits it.
    ///
    /// Returns `Ok(true)` if newly queued, `Ok(false)` if excluded or already queued.
    pub fn enqueue_immutable(&mut self, path: ObjectPath) -> Result<bool, DrError> {
        if !should_mirror_path(path.as_str()) {
            return Ok(false);
        }
        self.insert_item(path.as_str().to_owned(), MirrorItem::Immutable { path })
    }

    /// Enqueues a versioned immutable snapshot of a `PartitionHead` revision.
    pub fn enqueue_head_snapshot(
        &mut self,
        partition_id: &str,
        revision: u64,
        json_payload: Bytes,
    ) -> Result<bool, DrError> {
        let mirror_path = versioned_head_mirror_path(partition_id, revision)?;
        let key = mirror_path.as_str().to_owned();
        self.insert_item(
            key,
            MirrorItem::Snapshot {
                mirror_path,
                payload: json_payload,
            },
        )
    }

    /// Enqueues a versioned immutable snapshot of a keyspace schema + index state version.
    pub fn enqueue_schema_snapshot(
        &mut self,
        generation: u64,
        namespace: &str,
        keyspace: &str,
        schema_version: u64,
        state_version: u64,
        json_payload: Bytes,
    ) -> Result<bool, DrError> {
        let mirror_path = versioned_schema_mirror_path(
            generation,
            namespace,
            keyspace,
            schema_version,
            state_version,
        )?;
        let key = mirror_path.as_str().to_owned();
        self.insert_item(
            key,
            MirrorItem::Snapshot {
                mirror_path,
                payload: json_payload,
            },
        )
    }

    /// Enqueues a versioned immutable snapshot of a namespace RBAC policy.
    pub fn enqueue_access_snapshot(
        &mut self,
        generation: u64,
        namespace: &str,
        version: u64,
        json_payload: Bytes,
    ) -> Result<bool, DrError> {
        let mirror_path = versioned_access_mirror_path(generation, namespace, version)?;
        let key = mirror_path.as_str().to_owned();
        self.insert_item(
            key,
            MirrorItem::Snapshot {
                mirror_path,
                payload: json_payload,
            },
        )
    }

    /// Returns `true` if `mirror_path` is currently queued and awaiting upload.
    #[must_use]
    pub fn is_pending(&self, mirror_path: &str) -> bool {
        self.queue.contains_key(mirror_path)
    }

    /// Returns current queue depth and cumulative mirror counters.
    #[must_use]
    pub fn stats(&self) -> MirrorStats {
        MirrorStats {
            uploaded: self.uploaded,
            skipped_existing: self.skipped_existing,
            failed: self.failed,
            pending: self.queue.len(),
        }
    }

    /// Attempts to upload every queued item once in deterministic path order.
    ///
    /// Items that fail due to a transient secondary-store error remain queued for the next
    /// retry pass so DR mirroring catches up automatically when the secondary region recovers.
    pub async fn flush_all<P: ObjectStore, S: ObjectStore>(
        &mut self,
        primary: &P,
        secondary: &S,
    ) -> MirrorFlushReport {
        let keys: Vec<String> = self.queue.keys().cloned().collect();
        let mut report = MirrorFlushReport::default();
        for key in keys {
            let Some(item) = self.queue.get(&key).cloned() else {
                continue;
            };
            match upload_item(primary, secondary, &item).await {
                Ok(UploadOutcome::Uploaded) => {
                    self.queue.remove(&key);
                    self.uploaded = self.uploaded.saturating_add(1);
                    report.uploaded += 1;
                }
                Ok(UploadOutcome::AlreadyExists) => {
                    self.queue.remove(&key);
                    self.skipped_existing = self.skipped_existing.saturating_add(1);
                    report.skipped_existing += 1;
                }
                Err(_) => {
                    self.failed = self.failed.saturating_add(1);
                    report.failed += 1;
                }
            }
        }
        report.remaining = self.queue.len();
        report
    }

    fn insert_item(&mut self, key: String, item: MirrorItem) -> Result<bool, DrError> {
        if self.queue.contains_key(&key) {
            return Ok(false);
        }
        if self.queue.len() >= MAX_MIRROR_QUEUE {
            return Err(DrError::MirrorQueueFull);
        }
        self.queue.insert(key, item);
        Ok(true)
    }
}

enum UploadOutcome {
    Uploaded,
    AlreadyExists,
}

async fn upload_item<P: ObjectStore, S: ObjectStore>(
    primary: &P,
    secondary: &S,
    item: &MirrorItem,
) -> Result<UploadOutcome, StoreError> {
    let (target_path, payload) = match item {
        MirrorItem::Immutable { path } => {
            let obj = primary.get(path, None).await?;
            (path, obj.bytes)
        }
        MirrorItem::Snapshot {
            mirror_path,
            payload,
        } => (mirror_path, payload.clone()),
    };
    match secondary.put(target_path, payload, PutMode::Create).await {
        Ok(_) => Ok(UploadOutcome::Uploaded),
        Err(StoreError::AlreadyExists(_)) => Ok(UploadOutcome::AlreadyExists),
        Err(err) => Err(err),
    }
}
