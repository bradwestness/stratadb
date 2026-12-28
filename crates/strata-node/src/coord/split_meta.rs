//! Metadata structures persisted on [`super::PartitionHead`] during metadata-only partition
//! splits (`I7`, `specs/protocol.md`).

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use strata_substrate::LogPosition;

use super::error::{CoordError, validate_segment_id};
use super::metadata::MAX_KEY_RANGE_HEX_LEN;

/// Pre-seal and post-seal split progress recorded on a parent partition head so crash recovery
/// can either abort cleanly (before `Seal`) or roll forward idempotently (after `Seal`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitIntent {
    pub split_key_hex: String,
    pub left_child_id: String,
    pub right_child_id: String,
    pub target_routing_version: NonZeroU64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_position: Option<LogPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_manifest_version: Option<NonZeroU64>,
}

impl SplitIntent {
    pub(super) fn validate(&self, parent_partition_id: &str) -> Result<(), CoordError> {
        validate_hex_key(&self.split_key_hex, "split_intent.split_key_hex")?;
        validate_child_ids(
            parent_partition_id,
            &self.left_child_id,
            &self.right_child_id,
        )
    }
}

/// Terminal split summary recorded on a parent head when `state == PartitionState::Split`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitResultMeta {
    pub split_key_hex: String,
    pub left_child_id: String,
    pub right_child_id: String,
    pub seal_position: LogPosition,
    pub routing_version: NonZeroU64,
}

impl SplitResultMeta {
    pub(super) fn validate(&self, parent_partition_id: &str) -> Result<(), CoordError> {
        validate_hex_key(&self.split_key_hex, "split_result.split_key_hex")?;
        if self.seal_position.0 == 0 {
            return Err(CoordError::Codec(
                "split_result.seal_position must be >= 1".to_owned(),
            ));
        }
        validate_child_ids(
            parent_partition_id,
            &self.left_child_id,
            &self.right_child_id,
        )
    }
}

/// Parent lineage recorded on each newly created split child's [`super::PartitionHead`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitLineage {
    pub parent_partition_id: String,
    pub parent_seal_position: LogPosition,
    pub split_key_hex: String,
}

impl SplitLineage {
    pub(super) fn validate(&self, child_partition_id: &str) -> Result<(), CoordError> {
        validate_segment_id(&self.parent_partition_id)?;
        if self.parent_partition_id == child_partition_id {
            return Err(CoordError::Codec(
                "split child cannot reference itself as parent".to_owned(),
            ));
        }
        if self.parent_seal_position.0 == 0 {
            return Err(CoordError::Codec(
                "split_lineage.parent_seal_position must be >= 1".to_owned(),
            ));
        }
        validate_hex_key(&self.split_key_hex, "split_lineage.split_key_hex")
    }
}

fn validate_child_ids(parent: &str, left: &str, right: &str) -> Result<(), CoordError> {
    validate_segment_id(left)?;
    validate_segment_id(right)?;
    if left == right || left == parent || right == parent {
        return Err(CoordError::Codec(
            "split child partition IDs must be distinct from each other and parent".to_owned(),
        ));
    }
    Ok(())
}

fn validate_hex_key(hex: &str, field: &str) -> Result<(), CoordError> {
    if hex.is_empty()
        || hex.len() > MAX_KEY_RANGE_HEX_LEN
        || !hex.len().is_multiple_of(2)
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(CoordError::Codec(format!(
            "{field} must be non-empty even-length lowercase hex within {MAX_KEY_RANGE_HEX_LEN} chars"
        )));
    }
    Ok(())
}
