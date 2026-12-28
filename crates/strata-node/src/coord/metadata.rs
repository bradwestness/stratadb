//! Shared coordination metadata types and forward-compatible helpers (`specs/formats.md` §5).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, LogPoint, LogPosition};

pub use crate::TierProfile;

use super::error::{CoordError, validate_segment_id};
use super::head::MAX_REPLICAS;

/// Maximum number of partition IDs listed in `degraded_owned` or `oblog_owned` on a liveness record.
pub const MAX_OWNED_LIST_LEN: usize = 1000;

/// Maximum serialized JSON byte budget per owned-partition list (`96 KiB`), guaranteeing
/// both `degraded_owned` and `oblog_owned` together stay comfortably below `MAX_COORD_JSON_BYTES`.
pub const MAX_OWNED_LIST_JSON_BYTES: usize = 96 * 1024;

/// Maximum number of warm followers permitted per `memory-object` partition.
pub const MAX_FOLLOWERS: usize = 8;

/// Maximum hex-encoded key length in a coordination `KeyRangeHex` (`1 KiB` raw = `2048` hex chars).
pub const MAX_KEY_RANGE_HEX_LEN: usize = 2048;

/// Archive retention class for uploaded segments and object-store log objects.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RetentionClass {
    Hot,
    #[default]
    Standard,
    Archive,
}

/// Authoritative lifecycle state of a partition head record (`specs/formats.md` §5.2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PartitionState {
    #[default]
    Active,
    Split,
    Dropped,
}

/// Reference to the last activated non-degraded epoch and its active replica set (`A1`, `I1`, `I3`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrevQuorumRef {
    pub epoch: Epoch,
    pub replicas: BTreeSet<String>,
}

/// A committed journal prefix captured by a sealed recovery claim.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SealedRecoveryAnchor {
    pub point: LogPoint,
    /// SHA-256 over the contiguous local entries through the anchor.
    pub digest: [u8; 32],
}

/// Durability required for the A5 positions published by an activated epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum A5ArchiveMode {
    /// A synchronous legacy A5 copy.
    #[default]
    Legacy,
    /// A staged shared segment receipt and a synchronous legacy A5 copy.
    Staged,
    /// A durable receipt from the continuously protected shared archive.
    Shared,
}

impl A5ArchiveMode {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "Serde skip predicates borrow the field"
    )]
    const fn is_legacy(&self) -> bool {
        matches!(self, Self::Legacy)
    }

    /// Whether this epoch requires a shared archive receipt before publishing A5.
    #[must_use]
    pub const fn requires_shared_receipt(self) -> bool {
        !matches!(self, Self::Legacy)
    }
}

/// Structured history record for one epoch in [`super::PartitionHead::owner_history`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerHistoryEntry {
    pub partition_epoch: Epoch,
    pub node_id: String,
    #[serde(default)]
    pub node_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_position: Option<LogPosition>,
    /// For an activated A5 owner, the highest uploaded position published before acknowledgement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_position: Option<LogPosition>,
    #[serde(default, skip_serializing_if = "A5ArchiveMode::is_legacy")]
    pub a5_archive_mode: A5ArchiveMode,
    /// The head advanced past this epoch while it was still unactivated.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub abandoned: bool,
}

impl OwnerHistoryEntry {
    /// Returns whether a successor recorded that this epoch never activated.
    #[must_use]
    pub fn is_abandoned(&self) -> bool {
        self.abandoned
    }

    pub(super) fn mark_abandoned(&mut self) {
        if self.first_position.is_none() && self.last_position.is_none() {
            self.abandoned = true;
        }
    }

    pub(super) fn allows_activation(&self, proposed: &Self, degraded: bool) -> bool {
        self.node_id == proposed.node_id
            && self.first_position.is_none()
            && proposed.first_position.is_some()
            && (self.last_position == proposed.last_position
                || (degraded && proposed.last_position == proposed.first_position))
            && (proposed.a5_archive_mode == A5ArchiveMode::Legacy || degraded)
            && self.abandoned == proposed.abandoned
            && (self.node_epoch == proposed.node_epoch || proposed.node_epoch != 0)
    }

    pub(super) fn allows_a5_acknowledgement(&self, proposed: &Self) -> bool {
        if self.first_position.is_none() || proposed.last_position <= self.last_position {
            return false;
        }
        let mut acknowledged = self.clone();
        acknowledged.last_position = proposed.last_position;
        proposed == &acknowledged
    }

    /// Checks that this activated epoch belongs to the uploader's node incarnation.
    #[must_use]
    pub fn authorizes_upload(&self, node_id: &str, node_epoch: u64) -> bool {
        node_epoch != 0
            && self.node_epoch == node_epoch
            && self.node_id == node_id
            && self.first_position.is_some()
    }

    /// Creates an unactivated owner history entry for `(partition_epoch, node_id)`.
    #[must_use]
    pub fn new(partition_epoch: Epoch, node_id: impl Into<String>) -> Self {
        Self {
            partition_epoch,
            node_id: node_id.into(),
            node_epoch: 0,
            first_position: None,
            last_position: None,
            a5_archive_mode: A5ArchiveMode::Legacy,
            abandoned: false,
        }
    }

    /// Creates an owner history entry stamped with the owner's `node_epoch`.
    #[must_use]
    pub fn with_node_epoch(
        partition_epoch: Epoch,
        node_id: impl Into<String>,
        node_epoch: u64,
    ) -> Self {
        Self {
            partition_epoch,
            node_id: node_id.into(),
            node_epoch,
            first_position: None,
            last_position: None,
            a5_archive_mode: A5ArchiveMode::Legacy,
            abandoned: false,
        }
    }

    /// Validates identifiers, the activation position, and position ordering.
    pub fn validate(&self, expected_epoch: u64) -> Result<(), CoordError> {
        if self.partition_epoch.0 != expected_epoch {
            return Err(CoordError::Codec(format!(
                "owner_history entry partition_epoch {} does not match key {expected_epoch}",
                self.partition_epoch.0
            )));
        }
        validate_segment_id(&self.node_id)?;
        if self.abandoned && (self.first_position.is_some() || self.last_position.is_some()) {
            return Err(CoordError::Codec(
                "abandoned owner history cannot record log positions".into(),
            ));
        }
        if self.a5_archive_mode.requires_shared_receipt()
            && (self.node_epoch == 0
                || self.first_position.is_none()
                || self.last_position.is_none())
        {
            return Err(CoordError::Codec(
                "staged A5 history requires a boot-stamped activation and watermark".into(),
            ));
        }
        if self.first_position == Some(LogPosition(0)) {
            return Err(CoordError::Codec(
                "owner_history first_position must be >= 1".to_owned(),
            ));
        }
        if let (Some(first), Some(last)) = (self.first_position, self.last_position)
            && last < first
        {
            return Err(CoordError::Codec(format!(
                "owner_history last_position {} < first_position {}",
                last.0, first.0
            )));
        }
        Ok(())
    }
}

/// Newly placed member or learner stamped with its `node_epoch` so disk wipes cannot
/// masquerade as fresh placements (`specs/formats.md` §5.2).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FreshMember {
    pub node_id: String,
    pub node_epoch: u64,
}

impl FreshMember {
    /// Validates the member's `node_id`.
    pub fn validate(&self) -> Result<(), CoordError> {
        validate_segment_id(&self.node_id)
    }
}

/// Lowercase hex-encoded partition key range `[min_key_hex, max_key_hex)`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyRangeHex {
    pub min_key_hex: String,
    pub max_key_hex: String,
}

impl KeyRangeHex {
    /// Validates hex syntax and length bounds.
    pub fn validate(&self) -> Result<(), CoordError> {
        validate_hex_bound(&self.min_key_hex, "min_key_hex")?;
        validate_hex_bound(&self.max_key_hex, "max_key_hex")?;
        if !self.min_key_hex.is_empty()
            && !self.max_key_hex.is_empty()
            && self.min_key_hex >= self.max_key_hex
        {
            return Err(CoordError::Codec(
                "key range min_key_hex must be strictly less than max_key_hex".to_owned(),
            ));
        }
        Ok(())
    }
}

fn validate_hex_bound(hex: &str, field: &str) -> Result<(), CoordError> {
    if hex.len() > MAX_KEY_RANGE_HEX_LEN {
        return Err(CoordError::Codec(format!(
            "{field} exceeds {MAX_KEY_RANGE_HEX_LEN} hex characters"
        )));
    }
    if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(CoordError::Codec(format!(
            "{field} must be even-length lowercase hex"
        )));
    }
    Ok(())
}

/// Capabilities advertised in a node's liveness record for profile-aware placement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeCapabilities {
    #[serde(default = "default_log_device_kind")]
    pub log_device: String,
    #[serde(default)]
    pub memory_bytes: u64,
    #[serde(default = "default_full_profiles")]
    pub profiles: Vec<TierProfile>,
    /// Set to `true` when an operator drains this node (`DrainNode`); excludes it from new
    /// placements and triggers graceful partition handoffs.
    #[serde(default)]
    pub draining: bool,
}

impl Default for NodeCapabilities {
    fn default() -> Self {
        Self {
            log_device: default_log_device_kind(),
            memory_bytes: 0,
            profiles: default_full_profiles(),
            draining: false,
        }
    }
}

impl NodeCapabilities {
    /// Capabilities for a stateless node without a local log device (`object` & `memory-object`).
    #[must_use]
    pub fn stateless(memory_bytes: u64) -> Self {
        Self {
            log_device: "none".to_owned(),
            memory_bytes,
            profiles: vec![TierProfile::Object, TierProfile::MemoryObject],
            draining: false,
        }
    }

    /// Returns `true` if this node advertises support for `profile` (and has a log device for `Full`).
    #[must_use]
    pub fn supports_profile(&self, profile: TierProfile) -> bool {
        if !self.profiles.contains(&profile) {
            return false;
        }
        if profile == TierProfile::Full {
            return self.log_device != "none";
        }
        true
    }

    /// Validates the advertised log-device kind and profile list.
    pub fn validate(&self) -> Result<(), CoordError> {
        if !matches!(
            self.log_device.as_str(),
            "none" | "local-file" | "volume-file" | "memory" | "sim"
        ) {
            return Err(CoordError::Codec(format!(
                "unsupported capabilities.log_device {:?}",
                self.log_device
            )));
        }
        if self.log_device == "none" && self.profiles.contains(&TierProfile::Full) {
            return Err(CoordError::Codec(
                "stateless node (log_device=\"none\") cannot advertise full tier profile"
                    .to_owned(),
            ));
        }
        Ok(())
    }
}

fn default_log_device_kind() -> String {
    "local-file".to_owned()
}

fn default_full_profiles() -> Vec<TierProfile> {
    vec![
        TierProfile::Object,
        TierProfile::MemoryObject,
        TierProfile::Full,
    ]
}

/// Deduplicates, sorts, and caps an owned-partition list by both [`MAX_OWNED_LIST_LEN`] and
/// [`MAX_OWNED_LIST_JSON_BYTES`] so liveness records never exceed `MAX_COORD_JSON_BYTES`.
#[must_use]
pub fn cap_owned_partition_list(ids: impl IntoIterator<Item = String>) -> (Vec<String>, bool) {
    let unique: BTreeSet<String> = ids.into_iter().collect();
    let mut list = Vec::with_capacity(unique.len().min(MAX_OWNED_LIST_LEN));
    let mut bytes_used = 2_usize; // "[]"
    let mut truncated = false;
    for id in unique {
        // Account for JSON quotes, optional comma, and exact UTF-8 byte length (segment IDs are ASCII).
        let entry_bytes = id.len().saturating_add(3);
        if list.len() >= MAX_OWNED_LIST_LEN
            || bytes_used.saturating_add(entry_bytes) > MAX_OWNED_LIST_JSON_BYTES
        {
            truncated = true;
            break;
        }
        bytes_used = bytes_used.saturating_add(entry_bytes);
        list.push(id);
    }
    (list, truncated)
}

/// Computes a strictly monotonic millisecond timestamp (`max(prev_ms + 1, wall_us / 1_000)`)
/// so every CAS write produces distinct serialized bytes (`specs/formats.md` §1).
#[must_use]
pub const fn monotonic_timestamp_ms(prev_ms: u64, wall_us: u64) -> u64 {
    let now_ms = wall_us / 1_000;
    let next = prev_ms.saturating_add(1);
    if now_ms > next { now_ms } else { next }
}

pub(super) fn validate_prev_quorum(
    prev: &PrevQuorumRef,
    head_epoch: Epoch,
) -> Result<(), CoordError> {
    if prev.epoch.0 == 0 || prev.epoch >= head_epoch {
        return Err(CoordError::Codec(format!(
            "prev_quorum epoch {} out of valid range 1..{}",
            prev.epoch.0, head_epoch.0
        )));
    }
    if prev.replicas.len() < 2 || prev.replicas.len() > MAX_REPLICAS {
        return Err(CoordError::Codec(format!(
            "prev_quorum replicas count {} out of valid range 2..={MAX_REPLICAS}",
            prev.replicas.len()
        )));
    }
    for replica in &prev.replicas {
        validate_segment_id(replica)?;
    }
    Ok(())
}
