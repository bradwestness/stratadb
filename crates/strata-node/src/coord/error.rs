//! Error types and identifier validation for object-store coordination.

use strata_substrate::{ByteRange, Epoch, LogError, LogPosition, ObjectPath, StoreError};
use thiserror::Error;

/// Maximum serialized JSON payload accepted for any coordination record (256 KiB).
pub(crate) const MAX_COORD_JSON_BYTES: usize = 256 * 1024;

/// Maximum identifier length for `node_id` and `partition_id` path segments.
const MAX_ID_LEN: usize = 128;

/// Maximum length in bytes for a node's `advertise_addr` endpoint string.
const MAX_ADVERTISE_ADDR_LEN: usize = 256;

/// Bounded byte range (`OS5`) for reading coordination JSON records without unbounded buffering.
///
/// Requests one byte past [`MAX_COORD_JSON_BYTES`] so oversized objects are detected and
/// rejected by `from_json_bytes` rather than silently truncated.
pub(crate) const fn coord_read_range() -> ByteRange {
    0..(MAX_COORD_JSON_BYTES as u64 + 1)
}

/// Errors returned by liveness, head-record, storm-guard, and takeover coordination.
#[derive(Debug, Error)]
pub enum CoordError {
    #[error("invalid coordination identifier {value:?}: {reason}")]
    InvalidId { value: String, reason: &'static str },
    #[error("object store error: {0}")]
    Store(#[from] StoreError),
    #[error("local log device error: {0}")]
    Log(#[from] LogError),
    #[error("invalid coordination record: {0}")]
    Codec(String),
    #[error("partition head not found for {0}")]
    HeadNotFound(String),
    #[error("partition head already exists for {0}")]
    HeadAlreadyExists(String),
    #[error("epoch conflict: current epoch is {}, owned by {current_owner}", current.0)]
    EpochConflict {
        current: Epoch,
        current_owner: String,
    },
    #[error("invalid head transition: {0}")]
    InvalidTransition(String),
    #[error(
        "epoch {} activation barrier at {} must follow the pending A5 archive watermark (next position {})",
        epoch.0, barrier.0, required.0
    )]
    A5BarrierShortfall {
        epoch: Epoch,
        barrier: LogPosition,
        required: LogPosition,
    },
    #[error("partition epoch {epoch:?} requires sealed archive recovery")]
    SealedRecoveryRequired { epoch: Epoch },
    #[error("partition head changed since sealed archive recovery was planned")]
    SealedPlanHeadChanged,
    #[error("staged successor {node_id:?} boot {boot} is retired or superseded")]
    SupersededBoot { node_id: String, boot: u64 },
    #[error(
        "storm guard open (consecutive_failures={consecutive_failures}, cooldown_remaining_ms={cooldown_remaining_ms})"
    )]
    StormGuardOpen {
        consecutive_failures: u32,
        cooldown_remaining_ms: u64,
    },
    #[error("partition owner {owner:?} is still live")]
    OwnerStillLive { owner: String },
    #[error("ambiguous conditional write outcome: {0}")]
    AmbiguousWrite(String),
}

/// Validates that `id` is a safe, single [`ObjectPath`] segment (no slashes or traversal).
pub(crate) fn validate_segment_id(id: &str) -> Result<(), CoordError> {
    if id.is_empty() {
        return Err(CoordError::InvalidId {
            value: id.to_owned(),
            reason: "must not be empty",
        });
    }
    if id.len() > MAX_ID_LEN {
        return Err(CoordError::InvalidId {
            value: id.to_owned(),
            reason: "exceeds maximum length of 128 bytes",
        });
    }
    if id == "." || id == ".." {
        return Err(CoordError::InvalidId {
            value: id.to_owned(),
            reason: "must not be '.' or '..'",
        });
    }
    for ch in id.chars() {
        if !matches!(ch, 'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.') {
            return Err(CoordError::InvalidId {
                value: id.to_owned(),
                reason: "contains disallowed path character",
            });
        }
    }
    Ok(())
}

/// Validates that `addr` is a non-empty, bounded endpoint address without control/whitespace chars.
pub(crate) fn validate_advertise_addr(addr: &str) -> Result<(), CoordError> {
    if addr.is_empty() {
        return Err(CoordError::Codec(
            "advertise_addr must not be empty".to_owned(),
        ));
    }
    if addr.len() > MAX_ADVERTISE_ADDR_LEN {
        return Err(CoordError::Codec(format!(
            "advertise_addr exceeds maximum length of {MAX_ADVERTISE_ADDR_LEN} bytes"
        )));
    }
    if addr.chars().any(|ch| ch.is_control() || ch.is_whitespace()) {
        return Err(CoordError::Codec(
            "advertise_addr must not contain control or whitespace characters".to_owned(),
        ));
    }
    Ok(())
}

/// Parses a validated relative coordination [`ObjectPath`].
pub(crate) fn parse_coord_path(raw: String) -> Result<ObjectPath, CoordError> {
    ObjectPath::parse(raw).map_err(|e| CoordError::Codec(format!("invalid object path: {e}")))
}

/// Maps identifier validation failures inside decoded persisted JSON to [`CoordError::Codec`]
/// so storage corruption is never misclassified as a caller-supplied [`CoordError::InvalidId`].
pub(crate) fn map_decode_validation_err(err: CoordError) -> CoordError {
    match err {
        CoordError::InvalidId { value, reason } => CoordError::Codec(format!(
            "corrupt coordination record identifier {value:?}: {reason}"
        )),
        other => other,
    }
}
