//! Node-wide archive segment and fence formats.

mod catalog;
mod catalog_discovery;
mod catalog_store;
mod checkpoint_recovery;
mod checkpoint_retention;
mod fence;
mod fence_slot;
mod fenced_replay;
mod history;
mod incarnations;
mod progress;
mod reader;
mod recovery;
mod recovery_plan;
mod replay;
mod replay_discovery;
mod run;
mod segment;
mod slot;
pub(crate) use slot::{PhysicalSlot, read_slot};
mod stream_fence;
mod takeover_preparation;
mod upload;
mod upload_store;

pub use catalog::{
    CatalogBuilder, CatalogDraft, CatalogError, CatalogSegment, CatalogSpan, NodeCatalog,
};
pub use catalog_discovery::{CatalogDiscovery, CatalogDiscoveryStep};
pub use catalog_store::{catalog_path, load_catalog, publish_catalog};
pub(crate) use checkpoint_recovery::{
    CheckpointReadPlan, CheckpointRecovery, PlannedCheckpointReplay, starts_checkpoint_scan,
};
pub use checkpoint_retention::CheckpointRetentionPolicy;
pub use fence::SegmentFence;
pub(crate) use fence_slot::{StreamFenceIntent, create_or_resolve};
pub use fenced_replay::{FencedReplay, FencedReplayError, FencedReplayStep, TakeoverSnapshot};
pub(crate) use incarnations::previous_activation;
pub use incarnations::{ArchiveIncarnation, prior_archive_incarnations};
pub use progress::ArchiveProgress;
pub use reader::{ArchiveReadError, ArchiveReader, ArchiveStep, ArchivedSegment};
pub use recovery::{ArchiveCandidate, ArchiveRecovery, RecoveryError, RecoveryStep};
pub use recovery_plan::{
    SealedPlanError, SealedPlanningStep, SealedRecoveryPlan, SealedRecoveryPlanner,
    plan_sealed_recovery, plan_sealed_recovery_with_classes,
};
pub use replay::{CatalogReplay, ReplayError, ReplayStep};
pub use replay_discovery::{
    ReplayCatalogHint, ReplayDiscoveryError, ReplayDiscoveryStep, ReplayStreamDiscovery,
    ReplayUploadRequirement,
};
pub use run::{RunIndex, SegmentRun};
pub use segment::{MAX_SEGMENT_BYTES, Segment, SegmentBuilder, SegmentHeader};
pub use stream_fence::{ArchiveFenceCursor, FenceError, FenceRetention, FenceStep};
pub use takeover_preparation::{
    ArchiveTakeoverPreparation, ArchiveTakeoverStep, TakeoverPreparationError,
};
pub(crate) use takeover_preparation::{
    read_claim_suffix, verify_quorum_trim_replay_budget, verify_trim_replay_budget,
};
pub(crate) use upload::{JournalUploadHandle, ResumedStream, ResumedUpload};
pub use upload::{
    LandedPrefix, SegmentUploader, UploadAdmission, UploadError, UploadHandle, UploadReceipt,
    UploadedSegment, UploaderConfig,
};

use std::borrow::Cow;

use strata_substrate::{ObjectPath, PathError};
use thiserror::Error;

use crate::coord::RetentionClass;
use crate::coord::error::validate_segment_id;
use crate::repl::ReplError;

/// Invalid archive metadata or frame data.
#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error("invalid archive format: {0}")]
    Format(&'static str),
    #[error("invalid archive frame: {0}")]
    Frame(#[from] ReplError),
    #[error("archive segment exceeds {MAX_SEGMENT_BYTES} bytes")]
    SegmentFull,
    #[error("invalid archive path: {0}")]
    Path(#[from] PathError),
}

/// Returns the shared object path for a segment or its create-only fence.
///
/// # Errors
///
/// Returns an error for invalid identifiers, a zero generation, or a zero sequence.
pub fn segment_path(
    generation: u64,
    class: RetentionClass,
    node_id: &str,
    node_epoch: u64,
    sequence: u64,
) -> Result<ObjectPath, ArchiveError> {
    segment_path_in(None, generation, class, node_id, node_epoch, sequence)
}

pub(crate) fn segment_path_in(
    partition: Option<&ArchivePartition>,
    generation: u64,
    class: RetentionClass,
    node_id: &str,
    node_epoch: u64,
    sequence: u64,
) -> Result<ObjectPath, ArchiveError> {
    if generation == 0 || node_epoch == 0 || sequence == 0 {
        return Err(ArchiveError::Format(
            "zero generation, node epoch, or sequence",
        ));
    }
    let node = segment_node_component(node_id)?;
    let class = match class {
        RetentionClass::Hot => "hot",
        RetentionClass::Standard => "standard",
        RetentionClass::Archive => "archive",
    };
    let namespace = match partition {
        None | Some(ArchivePartition::Canonical(_)) => Cow::Borrowed("segments"),
        Some(ArchivePartition::P0) => Cow::Borrowed("segments/p0"),
        Some(ArchivePartition::Named(name)) => {
            Cow::Owned(format!("segments/by-partition/{}", encode_path_id(&name.0)))
        }
    };
    Ok(ObjectPath::parse(format!(
        "gen-{generation}/{namespace}/{class}/{node}/{node_epoch}/{sequence:012}.stsg"
    ))?)
}

fn segment_node_component(node_id: &str) -> Result<Cow<'_, str>, ArchiveError> {
    if legacy_node_id(node_id) {
        return Ok(Cow::Borrowed(node_id));
    }
    validate_segment_id(node_id).map_err(|_| ArchiveError::Format("invalid node ID"))?;
    // Legacy node path components always start with an alphanumeric byte.
    Ok(Cow::Owned(format!("_{}", encode_path_id(node_id))))
}

fn encode_path_id(id: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(id.len() * 2 + 1);
    // Split long identifiers so each hex component fits in a filesystem filename.
    for chunk in id.as_bytes().chunks(64) {
        if !encoded.is_empty() {
            encoded.push('/');
        }
        encoded.extend(chunk.iter().flat_map(|byte| {
            [
                char::from(HEX[usize::from(byte >> 4)]),
                char::from(HEX[usize::from(byte & 0x0f)]),
            ]
        }));
    }
    encoded
}

fn legacy_node_id(node_id: &str) -> bool {
    let bytes = node_id.as_bytes();
    (1..=63).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|&byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
}

/// Identity of a partition head supported by the segment archive.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ArchivePartition {
    /// A lowercase hexadecimal head in the shared namespace.
    Canonical(u64),
    /// The original single-partition server head in a dedicated namespace.
    P0,
    /// Another portable head with a dedicated namespace.
    Named(ArchivePartitionName),
}

/// Validated name of a partition with its own archive namespace.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArchivePartitionName(String);

impl ArchivePartition {
    /// Parses the authoritative partition head ID.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        if value == "p0" {
            return Some(Self::P0);
        }
        if let Some(id) = parse_partition_id(value) {
            return Some(Self::Canonical(id));
        }
        validate_segment_id(value).ok()?;
        Some(Self::Named(ArchivePartitionName(value.to_owned())))
    }

    /// Returns the binary partition ID used in frames within this partition's namespace.
    #[must_use]
    pub const fn frame_id(&self) -> u64 {
        match self {
            Self::Canonical(id) => *id,
            Self::P0 | Self::Named(_) => 0,
        }
    }
}

fn parse_partition_id(value: &str) -> Option<u64> {
    if value.len() != 16
        || !value
            .as_bytes()
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    u64::from_str_radix(value, 16).ok()
}
