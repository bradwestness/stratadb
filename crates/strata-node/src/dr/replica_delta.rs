//! Lock-free delta fetching (`ReplicaSyncCursor` -> `ReplicaDelta`) so cross-region read
//! replicas perform all object-store `LIST`/`GET` and SST/STSG decoding outside any write lock.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition, ObjectStore};

use crate::catalog::KeyspaceSchema;
use crate::coord::PartitionHead;

use super::DrError;
use super::replica_replay::{
    LoadedManifestBase, MirroredDiscovery, ReplicaEntry, apply_mirrored_degraded_segment,
    apply_mirrored_stsg_segment, discover_mirrored_artifacts, load_mirrored_head,
    load_mirrored_manifest, load_mirrored_schema,
};

/// Immutable sync watermark snapshot allowing object-store fetches to run outside any write lock.
#[derive(Clone, Debug)]
pub struct ReplicaSyncCursor {
    pub(super) partition_id: String,
    pub(super) generation: u64,
    pub(super) applied_head_revision: u64,
    pub(super) applied_manifest_version: u64,
    pub(super) schema_versions: BTreeMap<(String, String), (u64, u64)>,
    pub(super) loaded_segments: BTreeSet<String>,
}

type SchemaDelta = ((String, String), (u64, u64), KeyspaceSchema);

/// Decoded delta fetched lock-free from the mirrored secondary store, ready for microsecond merge.
pub struct ReplicaDelta {
    pub(super) head: Option<(u64, PartitionHead)>,
    pub(super) schemas: Vec<SchemaDelta>,
    pub(super) manifest: Option<LoadedManifestBase>,
    pub(super) segment_keys: Vec<String>,
    pub(super) segment_docs: BTreeMap<Bytes, ReplicaEntry>,
    pub(super) max_epoch: Epoch,
    pub(super) max_position: LogPosition,
    pub(super) max_hlc_us: u64,
}

impl ReplicaDelta {
    /// Returns `true` if no new head, schema, manifest, or segment was discovered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.head.is_none()
            && self.schemas.is_empty()
            && self.manifest.is_none()
            && self.segment_keys.is_empty()
    }
}

/// Fetches and decodes newly mirrored objects from `mirrored_store` without holding any lock
/// on the replica's active read state.
pub(super) async fn fetch_replica_delta<S: ObjectStore>(
    cursor: &ReplicaSyncCursor,
    mirrored_store: &S,
) -> Result<ReplicaDelta, DrError> {
    let discovered =
        discover_mirrored_artifacts(mirrored_store, cursor.generation, &cursor.partition_id)
            .await?;
    let head = match discovered.latest_head.as_ref() {
        Some((rev, path)) if *rev > cursor.applied_head_revision => {
            Some((*rev, load_mirrored_head(mirrored_store, path).await?))
        }
        _ => None,
    };
    let mut schemas = Vec::new();
    for ((ns, ks), (ver, path)) in &discovered.latest_schemas {
        if cursor
            .schema_versions
            .get(&(ns.clone(), ks.clone()))
            .is_none_or(|cur| *ver > *cur)
        {
            let schema = load_mirrored_schema(mirrored_store, path).await?;
            schemas.push(((ns.clone(), ks.clone()), *ver, schema));
        }
    }
    let manifest = match discovered.latest_manifest.as_ref() {
        Some((ver, path)) if *ver > cursor.applied_manifest_version => {
            Some(load_mirrored_manifest(mirrored_store, *ver, path).await?)
        }
        _ => None,
    };
    let mut segment_keys = Vec::new();
    let mut segment_docs = BTreeMap::new();
    let (max_epoch, max_position, max_hlc_us) = fetch_segment_deltas(
        cursor,
        mirrored_store,
        &discovered,
        &mut segment_keys,
        &mut segment_docs,
    )
    .await?;
    Ok(ReplicaDelta {
        head,
        schemas,
        manifest,
        segment_keys,
        segment_docs,
        max_epoch,
        max_position,
        max_hlc_us,
    })
}

async fn fetch_segment_deltas<S: ObjectStore>(
    cursor: &ReplicaSyncCursor,
    mirrored_store: &S,
    discovered: &MirroredDiscovery,
    segment_keys: &mut Vec<String>,
    segment_docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) -> Result<(Epoch, LogPosition, u64), DrError> {
    let mut max_epoch = Epoch(0);
    let mut max_position = LogPosition(0);
    let mut max_hlc_us = 0_u64;
    for path in &discovered.segment_paths {
        let key = path.as_str().to_owned();
        if cursor.loaded_segments.contains(&key) {
            continue;
        }
        let (ep, pos, hlc) =
            apply_mirrored_stsg_segment(mirrored_store, path, &cursor.partition_id, segment_docs)
                .await?;
        segment_keys.push(key);
        max_epoch = max_epoch.max(ep);
        max_position = max_position.max(pos);
        max_hlc_us = max_hlc_us.max(hlc);
    }
    for path in &discovered.degraded_paths {
        let key = path.as_str().to_owned();
        if cursor.loaded_segments.contains(&key) {
            continue;
        }
        let (ep, pos, hlc) =
            apply_mirrored_degraded_segment(mirrored_store, path, segment_docs).await?;
        segment_keys.push(key);
        max_epoch = max_epoch.max(ep);
        max_position = max_position.max(pos);
        max_hlc_us = max_hlc_us.max(hlc);
    }
    Ok((max_epoch, max_position, max_hlc_us))
}
