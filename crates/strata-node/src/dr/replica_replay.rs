//! Read-only replay helpers loading mirrored SST manifests, `STSG` archive segments, and
//! `DegradedSegment` objects into a [`StandbyReadReplica`](super::replica::StandbyReadReplica).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_substrate::{Epoch, LogEntry, LogPosition, ObjectPath, ObjectStore};

use crate::archive::{ArchivePartition, Segment, SegmentFence};
use crate::catalog::KeyspaceSchema;
use crate::coord::PartitionHead;
use crate::doc::{CommittedMutation, DocLogRecord, DocumentVersion, StoredDocument};
use crate::repl::{
    DegradedSegment, LogRecord, STLE_VERSION_JOURNAL, StleFrame, StleKind, decode_stle,
};
use crate::sst::SstReader;
use crate::sst::manifest::SstManifest;

use super::DrError;

/// Versioned live-or-tombstone document state tracked per encoded key inside a standby replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ReplicaEntry {
    Live(StoredDocument),
    Tombstone(DocumentVersion),
}

impl ReplicaEntry {
    pub(super) const fn version(&self) -> DocumentVersion {
        match self {
            Self::Live(doc) => doc.version,
            Self::Tombstone(ver) => *ver,
        }
    }
}

/// Discovered mirrored artifact paths for one standby poll pass.
#[derive(Default)]
pub(super) struct MirroredDiscovery {
    pub(super) latest_head: Option<(u64, ObjectPath)>,
    pub(super) latest_schemas: BTreeMap<(String, String), ((u64, u64), ObjectPath)>,
    pub(super) latest_manifest: Option<(u64, ObjectPath)>,
    pub(super) segment_paths: Vec<ObjectPath>,
    pub(super) degraded_paths: Vec<ObjectPath>,
}

/// Lists all objects in `mirrored_store` and extracts the latest mirrored head, schemas,
/// manifest, and archive/degraded segments relevant to `(generation, partition_id)`.
pub(super) async fn discover_mirrored_artifacts<S: ObjectStore>(
    store: &S,
    generation: u64,
    partition_id: &str,
) -> Result<MirroredDiscovery, DrError> {
    let mut out = MirroredDiscovery::default();
    let mut cursor: Option<ObjectPath> = None;
    let gen_prefix = format!("gen-{generation}/");
    let head_prefix = format!("partitions/{partition_id}/head/v-");
    let degraded_prefix = format!("partitions/{partition_id}/degraded/");
    let manifest_prefix = format!("gen-{generation}/partitions/{partition_id}/manifests/m-");
    let seg_marker = "/segments/";

    loop {
        let page = store.list(None, cursor.as_ref()).await?;
        if page.is_empty() {
            break;
        }
        let next_cursor = page.last().map(|m| m.path.clone());
        for meta in page {
            let s = meta.path.as_str();
            if let Some(rev) = parse_versioned_head(s, &head_prefix) {
                replace_if_newer(&mut out.latest_head, rev, meta.path);
            } else if let Some((ns, ks, ver)) = parse_versioned_schema(s, &gen_prefix) {
                replace_map_if_newer(&mut out.latest_schemas, (ns, ks), ver, meta.path);
            } else if let Some(ver) = parse_manifest_version(s, &manifest_prefix) {
                replace_if_newer(&mut out.latest_manifest, ver, meta.path);
            } else if s.starts_with(&degraded_prefix) {
                out.degraded_paths.push(meta.path);
            } else if s.starts_with(&gen_prefix)
                && s.contains(seg_marker)
                && !std::path::Path::new(s)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("fence"))
            {
                out.segment_paths.push(meta.path);
            }
        }
        if next_cursor.as_ref() <= cursor.as_ref() {
            break;
        }
        cursor = next_cursor;
    }
    out.segment_paths.sort();
    out.degraded_paths.sort();
    Ok(out)
}

const MAX_METADATA_JSON_BYTES: usize = 4 * 1024 * 1024;
const MAX_DEGRADED_JSON_BYTES: usize = 16 * 1024 * 1024;

/// Atomically loaded SST manifest base ready to replace superseded keys and merge into replica state.
pub(super) struct LoadedManifestBase {
    pub(super) version: u64,
    pub(super) writer_epoch: Epoch,
    pub(super) applied_position: LogPosition,
    pub(super) applied_hlc_us: u64,
    pub(super) docs: BTreeMap<Bytes, ReplicaEntry>,
}

/// Loads a mirrored [`PartitionHead`] JSON snapshot with bounded payload size.
pub(super) async fn load_mirrored_head<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
) -> Result<PartitionHead, DrError> {
    let obj = store.get(path, None).await?;
    check_json_limit(path, obj.bytes.len(), MAX_METADATA_JSON_BYTES)?;
    serde_json::from_slice(&obj.bytes)
        .map_err(|e| DrError::InvalidPath(format!("decode mirrored head {}: {e}", path.as_str())))
}

/// Loads a mirrored [`KeyspaceSchema`] JSON snapshot with bounded payload size.
pub(super) async fn load_mirrored_schema<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
) -> Result<KeyspaceSchema, DrError> {
    let obj = store.get(path, None).await?;
    check_json_limit(path, obj.bytes.len(), MAX_METADATA_JSON_BYTES)?;
    serde_json::from_slice(&obj.bytes)
        .map_err(|e| DrError::InvalidPath(format!("decode mirrored schema {}: {e}", path.as_str())))
}

/// Atomically loads a mirrored [`SstManifest`] and all referenced SST tables into a fresh map.
/// If any referenced SST has not finished mirroring yet, returns an error without mutating state.
pub(super) async fn load_mirrored_manifest<S: ObjectStore>(
    store: &S,
    version: u64,
    path: &ObjectPath,
) -> Result<LoadedManifestBase, DrError> {
    let obj = store.get(path, None).await?;
    check_json_limit(path, obj.bytes.len(), MAX_METADATA_JSON_BYTES)?;
    let manifest: SstManifest = serde_json::from_slice(&obj.bytes).map_err(|e| {
        DrError::InvalidPath(format!("decode mirrored manifest {}: {e}", path.as_str()))
    })?;
    let key_bounds = manifest_key_bounds(&manifest)?;
    let mut docs = BTreeMap::new();
    for level in manifest.levels.iter().rev() {
        for sst_ref in level.iter().rev() {
            let sst_obj = store.get(&sst_ref.path, None).await?;
            let reader = SstReader::open(sst_obj.bytes).map_err(|e| {
                DrError::InvalidPath(format!("open mirrored SST {}: {e}", sst_ref.path.as_str()))
            })?;
            merge_sst_reader(&reader, key_bounds.as_ref(), &mut docs)?;
        }
    }
    Ok(LoadedManifestBase {
        version,
        writer_epoch: manifest.writer_epoch,
        applied_position: manifest.applied_position,
        applied_hlc_us: manifest.applied_hlc_us,
        docs,
    })
}

/// Applies an atomically loaded manifest base, purging pre-existing entries superseded by the
/// compacted manifest cut so compacted tombstones can never resurrect deleted documents.
pub(super) fn adopt_manifest_base(
    base: LoadedManifestBase,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) {
    let cut_epoch = base.writer_epoch.0;
    let cut_pos = base.applied_position.0;
    docs.retain(|key, entry| {
        let ver = entry.version();
        let covered_by_base = ver.epoch.0 <= cut_epoch && ver.position.0 <= cut_pos;
        !covered_by_base || base.docs.contains_key(key)
    });
    for (key, entry) in base.docs {
        merge_entry(docs, key, entry);
    }
}

fn check_json_limit(path: &ObjectPath, len: usize, limit: usize) -> Result<(), DrError> {
    if len > limit {
        return Err(DrError::InvalidPath(format!(
            "mirrored object {} exceeds size limit ({len} > {limit} bytes)",
            path.as_str()
        )));
    }
    Ok(())
}

/// Loads a mirrored `STSG` archive segment and applies all entries belonging to `partition_id`.
pub(super) async fn apply_mirrored_stsg_segment<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
    partition_id: &str,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) -> Result<(Epoch, LogPosition, u64), DrError> {
    let obj = store.get(path, None).await?;
    if SegmentFence::decode(&obj.bytes).is_ok() {
        // First-gap STFN fence objects share the `/segments/...` namespace with STSG segments;
        // they carry no document mutations and must not stall cross-region read replicas.
        return Ok((Epoch(0), LogPosition(0), 0));
    }
    let segment = Segment::decode(&obj.bytes).map_err(|e| {
        DrError::InvalidPath(format!("decode mirrored STSG {}: {e}", path.as_str()))
    })?;
    let target_frame_id = ArchivePartition::parse(partition_id).map(|p| p.frame_id());
    let mut max_epoch = Epoch(0);
    let mut max_pos = LogPosition(0);
    let mut max_hlc = 0_u64;

    for run in segment.runs() {
        if target_frame_id.is_some_and(|fid| run.index().partition_id != fid) {
            continue;
        }
        for raw_frame in run.frames() {
            let frame = decode_stle(&raw_frame)?;
            let hlc = apply_stle_frame(&frame, docs)?;
            max_epoch = max_epoch.max(frame.header.epoch);
            max_pos = max_pos.max(frame.header.position);
            max_hlc = max_hlc.max(hlc);
        }
    }
    Ok((max_epoch, max_pos, max_hlc))
}

/// Loads a mirrored `DegradedSegment` and applies its committed log entries.
pub(super) async fn apply_mirrored_degraded_segment<S: ObjectStore>(
    store: &S,
    path: &ObjectPath,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) -> Result<(Epoch, LogPosition, u64), DrError> {
    let obj = store.get(path, None).await?;
    check_json_limit(path, obj.bytes.len(), MAX_DEGRADED_JSON_BYTES)?;
    let seg: DegradedSegment = serde_json::from_slice(&obj.bytes).map_err(|e| {
        DrError::InvalidPath(format!(
            "decode mirrored degraded segment {}: {e}",
            path.as_str()
        ))
    })?;
    let mut max_epoch = Epoch(0);
    let mut max_pos = LogPosition(0);
    let mut max_hlc = 0_u64;
    for entry in &seg.entries {
        let hlc = apply_log_entry(entry, 0, docs)?;
        max_epoch = max_epoch.max(entry.epoch);
        max_pos = max_pos.max(entry.position);
        max_hlc = max_hlc.max(hlc);
    }
    Ok((max_epoch, max_pos, max_hlc))
}

fn apply_stle_frame(
    frame: &StleFrame,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) -> Result<u64, DrError> {
    if frame.header.kind != StleKind::Write {
        return Ok(frame.header.hlc_us);
    }
    let doc_rec = if frame.header.version == STLE_VERSION_JOURNAL {
        let LogRecord::Data { payload } = LogRecord::decode(&frame.payload)? else {
            return Ok(frame.header.hlc_us);
        };
        DocLogRecord::decode(&payload)?
    } else if let Ok(rec) = DocLogRecord::decode(&frame.payload) {
        rec
    } else {
        let LogRecord::Data { payload } = LogRecord::decode(&frame.payload)? else {
            return Ok(frame.header.hlc_us);
        };
        DocLogRecord::decode(&payload)?
    };
    let version = DocumentVersion {
        epoch: frame.header.epoch,
        position: frame.header.position,
    };
    Ok(apply_doc_log_record(
        doc_rec,
        version,
        frame.header.hlc_us,
        docs,
    ))
}

fn apply_log_entry(
    entry: &LogEntry,
    frame_hlc_us: u64,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) -> Result<u64, DrError> {
    let record = LogRecord::decode(&entry.payload)?;
    let LogRecord::Data { payload } = record else {
        return Ok(frame_hlc_us);
    };
    let doc_rec = DocLogRecord::decode(&payload)?;
    let version = DocumentVersion {
        epoch: entry.epoch,
        position: entry.position,
    };
    Ok(apply_doc_log_record(doc_rec, version, frame_hlc_us, docs))
}

fn apply_doc_log_record(
    doc_rec: DocLogRecord,
    version: DocumentVersion,
    frame_hlc_us: u64,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) -> u64 {
    let hlc_us = u64::try_from(doc_rec.updated_at_micros).unwrap_or(frame_hlc_us);
    for mutation in doc_rec.mutations {
        apply_mutation(mutation, version, doc_rec.updated_at_micros, docs);
    }
    hlc_us.max(frame_hlc_us)
}

fn apply_mutation(
    mutation: CommittedMutation,
    version: DocumentVersion,
    hlc_micros: i64,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) {
    match mutation {
        CommittedMutation::Put {
            key,
            new_json,
            expiry,
            ..
        }
        | CommittedMutation::Patch {
            key,
            new_json,
            expiry,
            ..
        } => {
            merge_entry(
                docs,
                key.clone(),
                ReplicaEntry::Live(StoredDocument {
                    key,
                    json: new_json,
                    version,
                    updated_at_micros: hlc_micros,
                    expiry,
                }),
            );
        }
        CommittedMutation::Delete { key, .. } => {
            merge_entry(docs, key, ReplicaEntry::Tombstone(version));
        }
        CommittedMutation::NoopDelete { .. } => {}
    }
}

fn merge_sst_reader(
    reader: &SstReader,
    key_bounds: Option<&(Bytes, Bytes)>,
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
) -> Result<(), DrError> {
    let mut block_idx = 0usize;
    while let Some(records) = reader
        .read_block(block_idx)
        .map_err(|e| DrError::InvalidPath(format!("decode mirrored SST block {block_idx}: {e}")))?
    {
        for rec in records {
            if !key_in_bounds(&rec.key, key_bounds) {
                continue;
            }
            let entry = match rec.value {
                Some(json) => ReplicaEntry::Live(StoredDocument {
                    key: rec.key.clone(),
                    json,
                    version: rec.version,
                    updated_at_micros: rec.updated_at_micros,
                    expiry: rec.expiry,
                }),
                None => ReplicaEntry::Tombstone(rec.version),
            };
            merge_entry(docs, rec.key, entry);
        }
        block_idx += 1;
    }
    Ok(())
}

pub(super) fn merge_entry(
    docs: &mut BTreeMap<Bytes, ReplicaEntry>,
    key: Bytes,
    next: ReplicaEntry,
) {
    let dominated = docs
        .get(&key)
        .is_some_and(|cur| version_order(cur.version()) > version_order(next.version()));
    if !dominated {
        docs.insert(key, next);
    }
}

const fn version_order(ver: DocumentVersion) -> (u64, u64) {
    (ver.epoch.0, ver.position.0)
}

fn manifest_key_bounds(manifest: &SstManifest) -> Result<Option<(Bytes, Bytes)>, DrError> {
    let Some(range) = manifest.key_range.as_ref() else {
        return Ok(None);
    };
    let min_b = decode_hex(&range.min_key_hex)?;
    let max_b = decode_hex(&range.max_key_hex)?;
    Ok(Some((min_b, max_b)))
}

fn key_in_bounds(key: &[u8], bounds: Option<&(Bytes, Bytes)>) -> bool {
    let Some((lo, hi)) = bounds else {
        return true;
    };
    (lo.is_empty() || key >= lo.as_ref()) && (hi.is_empty() || key < hi.as_ref())
}

fn decode_hex(hex: &str) -> Result<Bytes, DrError> {
    if !hex.len().is_multiple_of(2) {
        return Err(DrError::InvalidPath("odd-length hex key bound".to_owned()));
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for [hi, lo] in hex.as_bytes().as_chunks::<2>().0 {
        let h = hex_nibble(*hi)?;
        let l = hex_nibble(*lo)?;
        out.push((h << 4) | l);
    }
    Ok(Bytes::from(out))
}

fn hex_nibble(b: u8) -> Result<u8, DrError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(DrError::InvalidPath("invalid hex nibble".to_owned())),
    }
}

fn parse_versioned_head(path: &str, prefix: &str) -> Option<u64> {
    let rest = path.strip_prefix(prefix)?.strip_suffix(".json")?;
    rest.parse::<u64>().ok()
}

fn parse_versioned_schema(path: &str, gen_prefix: &str) -> Option<(String, String, (u64, u64))> {
    let rest = path.strip_prefix(gen_prefix)?.strip_prefix("keyspaces/")?;
    let mut parts = rest.split('/');
    let ns = parts.next()?;
    let ks = parts.next()?;
    if parts.next()? != "schema" {
        return None;
    }
    let file = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let body = file.strip_prefix("v-")?.strip_suffix(".json")?;
    let (sv, stv) = body.split_once('-')?;
    Some((
        ns.to_owned(),
        ks.to_owned(),
        (sv.parse().ok()?, stv.parse().ok()?),
    ))
}

fn parse_manifest_version(path: &str, prefix: &str) -> Option<u64> {
    let rest = path.strip_prefix(prefix)?;
    let num = rest.strip_suffix(".json").unwrap_or(rest);
    num.parse::<u64>().ok()
}

fn replace_if_newer(slot: &mut Option<(u64, ObjectPath)>, ver: u64, path: ObjectPath) {
    if slot.as_ref().is_none_or(|(cur, _)| ver > *cur) {
        *slot = Some((ver, path));
    }
}

fn replace_map_if_newer<K: Ord, V: Ord>(
    map: &mut BTreeMap<K, (V, ObjectPath)>,
    key: K,
    ver: V,
    path: ObjectPath,
) {
    if map.get(&key).is_none_or(|(cur, _)| ver > *cur) {
        map.insert(key, (ver, path));
    }
}

pub(super) fn trim_loaded_paths(loaded: &mut BTreeSet<String>, max_keep: usize) {
    while loaded.len() > max_keep {
        let _ = loaded.pop_first();
    }
}
