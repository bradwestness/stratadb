//! Clean new-generation (`gen-{g+1}`) partition materialization during DR promotion.
//!
//! Materializes a promoted partition's complete merged live document image into:
//! 1. An immutable bootstrap `STSG` segment (`gen-{new_gen}/segments/.../000000000001.stsg`) so
//!    stateless `object`/`memory-object` nodes immediately replay every promoted document on takeover.
//! 2. A content-verified `SstManifest` + SST + `manifests/current` under `gen-{new_gen}/partitions/{pid}/`
//!    so `full`-profile cold readers, scrubbers, and subsequent folds start from an exact base.
//! 3. A live `PartitionHead` at `partitions/{pid}/head` stamped with `generation = new_gen`,
//!    `epoch = 1`, `owner = target_owner`, and cleared stale cross-region fencing pointers.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition, ObjectStore, PutMode, StoreError};

use crate::archive::{
    ArchiveError, ArchivePartition, SegmentBuilder, SegmentHeader, segment_path_in,
};
use crate::coord::{OwnerHistoryEntry, PartitionHead, create_head, head_path, load_head};
use crate::doc::{CommittedMutation, DocLogRecord, DocRecordKind, DocumentVersion, StoredDocument};
use crate::repl::{STLE_VERSION_V1, StleHeader, StleKind, crc32c, encode_stle};
use crate::sst::manifest::{ManifestScope, SstManifest, SstRef};
use crate::sst::{SstBuilder, SstRecord};

use super::DrError;

const DOCS_PER_BOOTSTRAP_RECORD: usize = 64;
const MAX_BOOTSTRAP_RECORD_BYTES: usize = 512 * 1024;

/// Parameters for [`materialize_promoted_partition`].
pub(super) struct MaterializeParams<'a> {
    pub(super) partition_id: &'a str,
    pub(super) prev_head: &'a PartitionHead,
    pub(super) new_generation: NonZeroU64,
    pub(super) target_owner: &'a str,
    pub(super) new_replicas: &'a BTreeSet<String>,
    pub(super) live_docs: &'a [StoredDocument],
    pub(super) applied_hlc_us: u64,
    pub(super) timestamp_us: u64,
}

/// Materializes `live_docs` and a promoted [`PartitionHead`] under `new_generation` in `store`,
/// returning the final bootstrap log position.
pub(super) async fn materialize_promoted_partition<S: ObjectStore>(
    store: &S,
    params: &MaterializeParams<'_>,
) -> Result<LogPosition, DrError> {
    let hlc_us = params.applied_hlc_us.max(params.timestamp_us);
    let last_pos = write_bootstrap_stsg(store, params, hlc_us).await?;

    if !params.live_docs.is_empty() {
        write_bootstrap_sst_manifest(
            store,
            params.partition_id,
            params.new_generation,
            params.live_docs,
            last_pos,
            hlc_us,
        )
        .await?;
    }

    let promoted_head = build_promoted_head(
        params.prev_head,
        params.new_generation.get(),
        params.target_owner,
        params.new_replicas,
        params.timestamp_us,
    )?;
    install_promoted_head(store, params.partition_id, &promoted_head).await?;

    Ok(last_pos)
}

fn next_doc_batch(live_docs: &[StoredDocument], start: usize) -> &[StoredDocument] {
    let mut end = start;
    let mut bytes = 0_usize;
    while end < live_docs.len() && (end - start) < DOCS_PER_BOOTSTRAP_RECORD {
        let doc_bytes = live_docs[end]
            .key
            .len()
            .saturating_add(live_docs[end].json.len());
        if end > start && bytes.saturating_add(doc_bytes) > MAX_BOOTSTRAP_RECORD_BYTES {
            break;
        }
        bytes = bytes.saturating_add(doc_bytes);
        end += 1;
    }
    &live_docs[start..end]
}

async fn flush_bootstrap_segment<S: ObjectStore>(
    store: &S,
    archive_pid: &ArchivePartition,
    params: &MaterializeParams<'_>,
    seq: u64,
    seg: SegmentBuilder,
) -> Result<(), DrError> {
    let seg_path = segment_path_in(
        Some(archive_pid),
        params.new_generation.get(),
        params.prev_head.retention_class,
        params.target_owner,
        1,
        seq,
    )
    .map_err(|e| DrError::InvalidPath(format!("build bootstrap segment path: {e}")))?;
    match store.put(&seg_path, seg.finish(), PutMode::Create).await {
        Ok(_) | Err(StoreError::AlreadyExists(_)) => Ok(()),
        Err(err) => Err(DrError::Store(err)),
    }
}

async fn write_bootstrap_stsg<S: ObjectStore>(
    store: &S,
    params: &MaterializeParams<'_>,
    hlc_us: u64,
) -> Result<LogPosition, DrError> {
    let Some(archive_pid) = ArchivePartition::parse(params.partition_id) else {
        return Err(DrError::InvalidPath(format!(
            "invalid archive partition id {:?}",
            params.partition_id
        )));
    };
    let mut seq = 1_u64;
    let mut seg = SegmentBuilder::new(SegmentHeader {
        node_epoch: 1,
        sequence: seq,
        created_at_ms: hlc_us / 1_000,
    })
    .map_err(|e| DrError::InvalidOrchestration(format!("init bootstrap STSG: {e}")))?;

    // Position 1: Epoch-1 Barrier frame.
    let barrier_hdr = StleHeader {
        version: STLE_VERSION_V1,
        kind: StleKind::Barrier,
        flags: 0,
        partition_id: archive_pid.frame_id(),
        epoch: Epoch(1),
        position: LogPosition(1),
        hlc_us,
        prev_epoch: Epoch(0),
    };
    let barrier_frame = encode_stle(&barrier_hdr, &[])?;
    seg.push(Epoch(1), &barrier_frame)
        .map_err(|e| DrError::InvalidOrchestration(format!("push bootstrap barrier: {e}")))?;

    let mut pos = 1_u64;
    let mut cursor = 0_usize;
    while cursor < params.live_docs.len() {
        let chunk = next_doc_batch(params.live_docs, cursor);
        cursor += chunk.len();
        pos = pos.saturating_add(1);
        let frame = encode_bootstrap_write_frame(archive_pid.frame_id(), pos, hlc_us, chunk)?;
        match seg.push(Epoch(1), &frame) {
            Ok(()) => {}
            Err(ArchiveError::SegmentFull) => {
                flush_bootstrap_segment(store, &archive_pid, params, seq, seg).await?;
                seq = seq.saturating_add(1);
                seg = SegmentBuilder::new(SegmentHeader {
                    node_epoch: 1,
                    sequence: seq,
                    created_at_ms: hlc_us / 1_000,
                })
                .map_err(|e| {
                    DrError::InvalidOrchestration(format!("rotate bootstrap STSG: {e}"))
                })?;
                seg.push(Epoch(1), &frame).map_err(|e| {
                    DrError::InvalidOrchestration(format!("push rotated bootstrap write: {e}"))
                })?;
            }
            Err(e) => {
                return Err(DrError::InvalidOrchestration(format!(
                    "push bootstrap write: {e}"
                )));
            }
        }
    }

    flush_bootstrap_segment(store, &archive_pid, params, seq, seg).await?;
    Ok(LogPosition(pos))
}

fn encode_bootstrap_write_frame(
    frame_pid: u64,
    pos: u64,
    hlc_us: u64,
    chunk: &[StoredDocument],
) -> Result<Bytes, DrError> {
    let mutations = chunk
        .iter()
        .map(|doc| CommittedMutation::Put {
            key: doc.key.clone(),
            new_json: doc.json.clone(),
            previous: None,
            expiry: doc.expiry,
        })
        .collect();
    let rec = DocLogRecord {
        kind: DocRecordKind::Batch,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: i64::try_from(hlc_us).unwrap_or(i64::MAX),
        mutations,
    };
    let payload = rec.encode()?;
    let hdr = StleHeader {
        version: STLE_VERSION_V1,
        kind: StleKind::Write,
        flags: 0,
        partition_id: frame_pid,
        epoch: Epoch(1),
        position: LogPosition(pos),
        hlc_us,
        prev_epoch: Epoch(1),
    };
    Ok(encode_stle(&hdr, &payload)?)
}

async fn write_bootstrap_sst_manifest<S: ObjectStore>(
    store: &S,
    partition_id: &str,
    new_generation: NonZeroU64,
    live_docs: &[StoredDocument],
    applied_pos: LogPosition,
    applied_hlc_us: u64,
) -> Result<(), DrError> {
    let scope = ManifestScope::new(new_generation, partition_id)?;
    let mut sst = SstBuilder::new();
    for doc in live_docs {
        sst.add(&SstRecord {
            key: doc.key.clone(),
            version: DocumentVersion {
                epoch: Epoch(1),
                position: applied_pos,
            },
            value: Some(doc.json.clone()),
            updated_at_micros: doc.updated_at_micros,
            expiry: doc.expiry,
        })
        .map_err(|e| DrError::InvalidOrchestration(format!("build bootstrap SST: {e}")))?;
    }
    let sst_bytes = sst
        .finish()
        .map_err(|e| DrError::InvalidOrchestration(format!("finish bootstrap SST: {e}")))?;
    let file_id = format!("01J{:023}", new_generation.get());
    let sst_path = scope.table_path(partition_id, &file_id)?;
    match store
        .put(&sst_path, sst_bytes.clone(), PutMode::Create)
        .await
    {
        Ok(_) | Err(StoreError::AlreadyExists(_)) => {}
        Err(err) => return Err(DrError::Store(err)),
    }

    let min_key = live_docs.first().map_or_default(|d| d.key.clone());
    let max_key = live_docs.last().map_or_default(|d| d.key.clone());
    let key_count = NonZeroU64::new(live_docs.len() as u64).unwrap_or(NonZeroU64::MIN);
    let manifest_json = serde_json::json!({
        "generation": new_generation.get(),
        "partition_id": partition_id,
        "manifest_version": 1,
        "writer_epoch": 1,
        "applied_position": applied_pos.0,
        "applied_hlc_us": applied_hlc_us,
        "levels": [[SstRef {
            file_id,
            path: sst_path,
            size_bytes: sst_bytes.len() as u64,
            content_sha256: None,
            min_key,
            max_key,
            key_count,
            min_expires_at_us: None,
            source_partition_id: partition_id.to_owned(),
        }]]
    });
    let manifest: SstManifest = serde_json::from_value(manifest_json)
        .map_err(|e| DrError::InvalidOrchestration(format!("build bootstrap manifest: {e}")))?;
    let manifest_bytes = Bytes::from(
        serde_json::to_vec(&manifest)
            .map_err(|e| DrError::InvalidOrchestration(format!("encode manifest: {e}")))?,
    );
    let manifest_crc = crc32c(&manifest_bytes);
    let manifest_path = scope.manifest_path(NonZeroU64::MIN)?;
    match store
        .put(&manifest_path, manifest_bytes, PutMode::Create)
        .await
    {
        Ok(_) | Err(StoreError::AlreadyExists(_)) => {}
        Err(err) => return Err(DrError::Store(err)),
    }

    let current_json = serde_json::json!({
        "generation": new_generation.get(),
        "partition_id": partition_id,
        "manifest_version": 1,
        "writer_epoch": 1,
        "applied_position": applied_pos.0,
        "updated_at_ms": applied_hlc_us / 1_000,
        "reserved_through": 1,
        "manifest_crc32c": manifest_crc,
        "write_nonce": new_generation.get(),
    });
    let current_bytes = Bytes::from(
        serde_json::to_vec(&current_json)
            .map_err(|e| DrError::InvalidOrchestration(format!("encode current manifest: {e}")))?,
    );
    let current_path = scope.current_path()?;
    match store
        .put(&current_path, current_bytes, PutMode::Create)
        .await
    {
        Ok(_) | Err(StoreError::AlreadyExists(_)) => Ok(()),
        Err(err) => Err(DrError::Store(err)),
    }
}

fn build_promoted_head(
    prev: &PartitionHead,
    new_generation: u64,
    target_owner: &str,
    new_replicas: &BTreeSet<String>,
    timestamp_us: u64,
) -> Result<PartitionHead, DrError> {
    let mut replicas = new_replicas.clone();
    replicas.insert(target_owner.to_owned());
    let mut entry = OwnerHistoryEntry::new(Epoch(1), target_owner.to_owned());
    entry.node_epoch = 1;
    entry.first_position = Some(LogPosition(1));
    let mut owner_history = BTreeMap::new();
    owner_history.insert(1, entry);

    let head = PartitionHead {
        partition_id: prev.partition_id.clone(),
        generation: new_generation,
        epoch: Epoch(1),
        revision: prev.revision.saturating_add(1).max(1),
        write_nonce: prev.write_nonce.wrapping_add(1).max(1),
        owner: target_owner.to_owned(),
        owner_node_epoch: 1,
        degraded: replicas.len() == 1 && prev.tier_profile == crate::TierProfile::Full,
        target_rf: u8::try_from(replicas.len().clamp(1, 3)).unwrap_or(1),
        replicas,
        learners: BTreeSet::new(),
        activated: true,
        sealed_recovery_required: false,
        sealed_recovery_anchor: None,
        archived_journal_cut: None,
        tier_profile: prev.tier_profile,
        retention_class: prev.retention_class,
        state: prev.state,
        standby: BTreeSet::new(),
        fresh_members: Vec::new(),
        followers: Vec::new(),
        range: prev.range.clone(),
        split_intent: None,
        split_result: None,
        split_lineage: prev.split_lineage.clone(),
        owner_history,
        history_checkpoint: None,
        staged_a5_checkpoint_epoch: None,
        shared_a5_since_epoch: None,
        archive_fence: None,
        prev_quorum: None,
        folded_handoff_epoch: None,
        updated_at_ms: timestamp_us / 1_000,
    };
    head.validate()?;
    Ok(head)
}

async fn install_promoted_head<S: ObjectStore>(
    store: &S,
    partition_id: &str,
    promoted: &PartitionHead,
) -> Result<(), DrError> {
    match load_head(store, partition_id).await {
        Err(crate::coord::CoordError::HeadNotFound(_)) => {
            let _ = create_head(store, promoted).await?;
            Ok(())
        }
        Ok((existing, token)) => {
            if existing.generation == promoted.generation
                && existing.owner == promoted.owner
                && existing.epoch == Epoch(1)
            {
                return Ok(());
            }
            if existing.generation >= promoted.generation {
                return Err(DrError::GenerationConflict {
                    current: existing.generation,
                    requested: promoted.generation,
                });
            }
            let mut next = promoted.clone();
            next.revision = existing.revision.max(promoted.revision).saturating_add(1);
            next.validate()?;
            let path = head_path(partition_id)?;
            let body = next.to_json_bytes()?;
            match store.put(&path, body, PutMode::Update(token)).await {
                Ok(_) => Ok(()),
                Err(StoreError::Precondition(_)) => {
                    Err(DrError::HeadCasConflict(partition_id.to_owned()))
                }
                Err(err) => Err(DrError::Store(err)),
            }
        }
        Err(err) => Err(DrError::Coord(err)),
    }
}
