//! First-gap `STFN` fencing, trusted contiguous replay, and stateless `oblog` takeover (`O1`).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use rand::RngCore;
use strata_substrate::{Clock, Env, Epoch, LogPosition, ObjectPath, VersionToken};

use crate::archive::{
    ArchivePartition, PhysicalSlot, Segment, SegmentFence, UploadHandle, create_or_resolve,
    read_slot, segment_path_in,
};
use crate::coord::OwnerHistoryCursor;
use crate::coord::{
    ArchiveFenceRef, HeadCasOutcome, OwnerHistoryEntry, PartitionHead, cas_update_head, head_path,
    load_head,
};
use crate::repl::decode_stle;

use super::cache::OblogMemoryPolicy;
use super::storage::load_existing_base_position;
use super::{CommittedOblogFrame, OblogError, OblogOwner, require_stateless_profile};

/// Upper bound on physical segment slots scanned per prior incarnation during takeover.
pub(super) const MAX_TAKEOVER_SCAN_SLOTS: u64 = 1_048_576;

/// Result of taking over a stateless `object`/`memory-object` partition (`O1`).
#[derive(Clone, Debug)]
pub struct OblogTakeoverOutcome {
    pub head: PartitionHead,
    pub head_token: VersionToken,
    pub barrier_position: LogPosition,
    pub replayed_frames: Vec<CommittedOblogFrame>,
    pub fences_placed: Vec<(ObjectPath, SegmentFence)>,
}

/// Claims `epoch + 1` for a stateless `object` or `memory-object` partition, places a create-only
/// `STFN` fence at the **first gap** for every prior `(node_id, node_epoch)` incarnation in
/// `owner_history`, replays trusted frames strictly prior to each fence, and activates the new
/// epoch (`specs/protocol.md` §6, `O1`).
pub async fn takeover_oblog_partition<E: Env>(
    env: &E,
    candidate_node_id: impl Into<String>,
    candidate_node_epoch: NonZeroU64,
    partition_id: &str,
    upload: UploadHandle,
) -> Result<(OblogOwner, OblogTakeoverOutcome), OblogError> {
    let candidate_node_id = candidate_node_id.into();
    let partition = ArchivePartition::parse(partition_id)
        .ok_or_else(|| OblogError::InvalidPartition(partition_id.to_owned()))?;
    let (prior_head, prior_token) = load_head(env.primary_store(), partition_id).await?;
    require_stateless_profile(prior_head.tier_profile)?;

    let target_epoch = Epoch(prior_head.epoch.0.saturating_add(1));
    let full_history = load_all_owner_history(env.primary_store(), &prior_head).await?;
    let incarnations = collect_prior_incarnations(&prior_head, &full_history);
    if incarnations.contains(&(candidate_node_id.clone(), candidate_node_epoch.get())) {
        return Err(OblogError::Fenced);
    }
    let (fences_placed, trusted_by_pos, owner_fence_seq) = seal_all_prior_incarnations(
        env,
        &partition,
        &prior_head,
        &full_history,
        &incarnations,
        target_epoch,
    )
    .await?;

    let nonce = env.with_rng(RngCore::next_u64);
    let archive_fence = Some(ArchiveFenceRef {
        survivor_node: prior_head.owner.clone(),
        next_seq: owner_fence_seq,
    });
    let claimed = prior_head.next_takeover_with_node_epoch(
        candidate_node_id.clone(),
        candidate_node_epoch.get(),
        nonce,
        archive_fence,
    )?;
    let (claimed, claimed_token) =
        match cas_update_head(env.primary_store(), &prior_token, &claimed).await? {
            HeadCasOutcome::Committed { head, token } => (head, token),
            HeadCasOutcome::Conflict { .. } => {
                return Err(OblogError::HeadConflict(head_path(partition_id)?));
            }
        };

    let generation = NonZeroU64::new(claimed.generation).unwrap_or(NonZeroU64::MIN);
    let (has_sst_base, base_applied_position) =
        load_existing_base_position(env, generation, partition_id).await?;
    let replayed_frames: Vec<CommittedOblogFrame> = trusted_by_pos.into_values().collect();
    let mut owner = OblogOwner::new_with_base(
        candidate_node_id,
        candidate_node_epoch,
        claimed,
        claimed_token,
        upload,
        replayed_frames.clone(),
        has_sst_base,
        base_applied_position,
        OblogMemoryPolicy::default(),
    )?;
    let barrier_position = if owner.find_split_seal().is_some() {
        owner.commit_index()
    } else {
        owner.activate(env).await?
    };
    let outcome = OblogTakeoverOutcome {
        head: owner.head().clone(),
        head_token: owner.head_token().clone(),
        barrier_position,
        replayed_frames,
        fences_placed,
    };
    Ok((owner, outcome))
}

pub(super) async fn load_all_owner_history<S: strata_substrate::ObjectStore>(
    store: &S,
    head: &PartitionHead,
) -> Result<BTreeMap<u64, OwnerHistoryEntry>, OblogError> {
    let mut history = head.owner_history.clone();
    let mut cursor = OwnerHistoryCursor::new(head)?;
    while let Some(entries) = cursor.read_through(store, head, Epoch(1)).await? {
        for entry in entries {
            history.entry(entry.partition_epoch.0).or_insert(entry);
        }
    }
    Ok(history)
}

async fn seal_all_prior_incarnations<E: Env>(
    env: &E,
    partition: &ArchivePartition,
    prior_head: &PartitionHead,
    full_history: &BTreeMap<u64, OwnerHistoryEntry>,
    incarnations: &BTreeSet<(String, u64)>,
    target_epoch: Epoch,
) -> Result<
    (
        Vec<(ObjectPath, SegmentFence)>,
        BTreeMap<LogPosition, CommittedOblogFrame>,
        u64,
    ),
    OblogError,
> {
    let mut fences_placed = Vec::new();
    let mut trusted_by_pos: BTreeMap<LogPosition, CommittedOblogFrame> = BTreeMap::new();
    let mut owner_fence_seq = 1u64;
    for (node_id, node_epoch) in incarnations {
        let (fence_path, fence, segments) = seal_and_read_incarnation(
            env,
            partition,
            prior_head,
            node_id,
            *node_epoch,
            target_epoch,
        )
        .await?;
        if *node_id == prior_head.owner && *node_epoch == prior_head.owner_node_epoch {
            owner_fence_seq = fence.sequence;
        }
        fences_placed.push((fence_path, fence));
        collect_trusted_frames(
            partition,
            full_history,
            node_id,
            *node_epoch,
            &segments,
            &mut trusted_by_pos,
        )?;
    }
    Ok((fences_placed, trusted_by_pos, owner_fence_seq))
}

fn collect_prior_incarnations(
    head: &PartitionHead,
    full_history: &BTreeMap<u64, OwnerHistoryEntry>,
) -> BTreeSet<(String, u64)> {
    let folded_watermark = head.folded_handoff_epoch.map_or(0, |ep| ep.0);
    let mut set = BTreeSet::new();
    if head.owner_node_epoch > 0 && head.epoch.0 > folded_watermark {
        set.insert((head.owner.clone(), head.owner_node_epoch));
    }
    for (&ep, entry) in full_history {
        if ep > folded_watermark && entry.node_epoch > 0 {
            set.insert((entry.node_id.clone(), entry.node_epoch));
        }
    }
    set
}

async fn seal_and_read_incarnation<E: Env>(
    env: &E,
    partition: &ArchivePartition,
    claimed: &PartitionHead,
    node_id: &str,
    node_epoch: u64,
    fenced_by_epoch: Epoch,
) -> Result<(ObjectPath, SegmentFence, Vec<Segment>), OblogError> {
    let store = env.primary_store();
    let mut segments = Vec::new();
    for sequence in 1..=MAX_TAKEOVER_SCAN_SLOTS {
        let path = segment_path_in(
            Some(partition),
            claimed.generation,
            claimed.retention_class,
            node_id,
            node_epoch,
            sequence,
        )?;
        match read_slot(store, &path, node_epoch, sequence).await? {
            PhysicalSlot::Segment(segment) => segments.push(segment),
            PhysicalSlot::Fence(fence) => return Ok((path, fence, segments)),
            PhysicalSlot::Missing => {
                let fence = SegmentFence {
                    fenced_node_epoch: node_epoch,
                    sequence,
                    fenced_by_epoch: fenced_by_epoch.0,
                    created_at_ms: env.clock().wall().0 / 1_000,
                };
                match place_first_gap_fence(store, &path, fence).await? {
                    PhysicalSlot::Fence(placed) => return Ok((path, placed, segments)),
                    PhysicalSlot::Segment(racing) => segments.push(racing),
                    PhysicalSlot::Missing => return Err(OblogError::Fenced),
                }
            }
        }
        tokio::task::yield_now().await;
    }
    Err(OblogError::FenceExhausted)
}

async fn place_first_gap_fence<S: strata_substrate::ObjectStore>(
    store: &S,
    path: &ObjectPath,
    fence: SegmentFence,
) -> Result<PhysicalSlot, OblogError> {
    for _ in 0..4 {
        let (slot, unconfirmed) = create_or_resolve(store, path, fence).await?;
        if !unconfirmed {
            return Ok(slot);
        }
    }
    Err(OblogError::Fenced)
}

pub(super) fn collect_trusted_frames(
    partition: &ArchivePartition,
    full_history: &BTreeMap<u64, OwnerHistoryEntry>,
    node_id: &str,
    node_epoch: u64,
    segments: &[Segment],
    out: &mut BTreeMap<LogPosition, CommittedOblogFrame>,
) -> Result<(), OblogError> {
    let target_frame_id = partition.frame_id();
    for segment in segments {
        for run in segment.runs() {
            let idx = run.index();
            if idx.partition_id != target_frame_id {
                continue;
            }
            if !is_authorized_epoch(full_history, idx.upload_epoch, node_id, node_epoch) {
                continue;
            }
            for raw_frame in run.frames() {
                let frame = decode_stle(&raw_frame)?;
                if !is_authorized_epoch(full_history, frame.header.epoch, node_id, node_epoch) {
                    continue;
                }
                let committed = CommittedOblogFrame {
                    epoch: frame.header.epoch,
                    position: frame.header.position,
                    kind: frame.header.kind,
                    hlc_us: frame.header.hlc_us,
                    payload: frame.payload,
                    raw_stle: raw_frame,
                };
                let replace = out
                    .get(&committed.position)
                    .is_none_or(|existing| committed.epoch >= existing.epoch);
                if replace {
                    out.insert(committed.position, committed);
                }
            }
        }
    }
    Ok(())
}

fn is_authorized_epoch(
    full_history: &BTreeMap<u64, OwnerHistoryEntry>,
    epoch: Epoch,
    node_id: &str,
    node_epoch: u64,
) -> bool {
    full_history.get(&epoch.0).is_some_and(|entry| {
        entry.node_id == node_id && (entry.node_epoch == 0 || entry.node_epoch == node_epoch)
    })
}
