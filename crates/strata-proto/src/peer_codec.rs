//! Bounded protobuf codecs, validators, and `strata-substrate` conversions for `strata.peer.v1`.

use bytes::Bytes;
use prost::Message;
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition};

use crate::error::ProtoError;
use crate::peer::v1;

pub use crate::peer_validate::{
    validate_append_request, validate_append_response, validate_fetch_log_chunk,
    validate_fetch_log_request, validate_head_changed_request, validate_heartbeat_request,
    validate_heartbeat_response, validate_probe_request, validate_probe_response,
    validate_read_index_request, validate_read_index_response,
};

/// Maximum serialized peer RPC message size accepted on the wire (16 MiB).
pub const MAX_PEER_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Maximum single log entry payload size accepted on the wire (8 MiB).
pub const MAX_LOG_ENTRY_PAYLOAD_BYTES: usize = 8 * 1024 * 1024;

/// Maximum log entries permitted in a single peer `Append`, `Probe`, or `FetchLog` message.
pub const MAX_ENTRIES_PER_PEER_RPC: usize = 4096;

/// Maximum byte length of portable cluster identifiers (`partition_id`, `node_id`, etc.).
pub const MAX_IDENTIFIER_BYTES: usize = 128;

/// Validates a portable ASCII identifier segment (`[A-Za-z0-9._-]`, non-empty, not `.` or `..`).
pub fn validate_identifier(field: &'static str, value: &str) -> Result<(), ProtoError> {
    if value.is_empty() {
        return Err(ProtoError::MissingField { field });
    }
    if value.len() > MAX_IDENTIFIER_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field,
            size: value.len(),
            limit: MAX_IDENTIFIER_BYTES,
        });
    }
    if value == "." || value == ".." {
        return Err(ProtoError::InvalidField {
            field,
            reason: "identifier must not be '.' or '..'".to_owned(),
        });
    }
    if let Some(ch) = value
        .chars()
        .find(|c| !matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.'))
    {
        return Err(ProtoError::InvalidField {
            field,
            reason: format!("disallowed character {ch:?}"),
        });
    }
    Ok(())
}

/// Encodes any protobuf message while enforcing a strict upper bound on serialized wire bytes.
pub fn encode_bounded<M: Message>(
    msg: &M,
    field: &'static str,
    max_bytes: usize,
) -> Result<Bytes, ProtoError> {
    let encoded_len = msg.encoded_len();
    if encoded_len > max_bytes {
        return Err(ProtoError::PayloadTooLarge {
            field,
            size: encoded_len,
            limit: max_bytes,
        });
    }
    let mut buf = Vec::with_capacity(encoded_len);
    msg.encode(&mut buf)
        .map_err(|e| ProtoError::Decode(format!("encode {field}: {e}")))?;
    Ok(Bytes::from(buf))
}

/// Decodes a protobuf message after enforcing a strict upper bound on input wire bytes.
pub fn decode_bounded<M: Message + Default>(
    bytes: &[u8],
    field: &'static str,
    max_bytes: usize,
) -> Result<M, ProtoError> {
    if bytes.len() > max_bytes {
        return Err(ProtoError::PayloadTooLarge {
            field,
            size: bytes.len(),
            limit: max_bytes,
        });
    }
    M::decode(bytes).map_err(|e| ProtoError::Decode(format!("decode {field}: {e}")))
}

/// Converts a domain [`LogPoint`] into a `strata.peer.v1.LogPoint`.
#[must_use]
pub const fn log_point_to_proto(point: LogPoint) -> v1::LogPoint {
    v1::LogPoint {
        position: point.position.0,
        epoch: point.epoch.0,
    }
}

/// Validates and converts a `strata.peer.v1.LogPoint` into a domain [`LogPoint`].
pub fn log_point_from_proto(
    point: Option<v1::LogPoint>,
    field: &'static str,
) -> Result<LogPoint, ProtoError> {
    let pt = point.ok_or(ProtoError::MissingField { field })?;
    if (pt.position == 0) != (pt.epoch == 0) {
        return Err(ProtoError::InvalidField {
            field,
            reason: format!(
                "position ({}) and epoch ({}) must either both be 0 or both be >= 1",
                pt.position, pt.epoch
            ),
        });
    }
    Ok(LogPoint {
        position: LogPosition(pt.position),
        epoch: Epoch(pt.epoch),
    })
}

/// Validates and converts a domain [`LogEntry`] into a `strata.peer.v1.LogEntry`.
pub fn log_entry_to_proto(entry: &LogEntry) -> Result<v1::LogEntry, ProtoError> {
    if entry.position.0 == 0 || entry.epoch.0 == 0 {
        return Err(ProtoError::InvalidField {
            field: "entry",
            reason: format!(
                "entry position ({}) and epoch ({}) must both be >= 1",
                entry.position.0, entry.epoch.0
            ),
        });
    }
    if entry.payload.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "entry.payload",
            reason: "log entry payload must not be empty".to_owned(),
        });
    }
    if entry.payload.len() > MAX_LOG_ENTRY_PAYLOAD_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "entry.payload",
            size: entry.payload.len(),
            limit: MAX_LOG_ENTRY_PAYLOAD_BYTES,
        });
    }
    Ok(v1::LogEntry {
        position: entry.position.0,
        epoch: entry.epoch.0,
        payload: entry.payload.clone(),
        stle_frame: Bytes::new(),
    })
}

/// Validates and converts a `strata.peer.v1.LogEntry` into a domain [`LogEntry`].
pub fn log_entry_from_proto(entry: v1::LogEntry) -> Result<LogEntry, ProtoError> {
    if entry.position == 0 || entry.epoch == 0 {
        return Err(ProtoError::InvalidField {
            field: "entry",
            reason: format!(
                "entry position ({}) and epoch ({}) must both be >= 1",
                entry.position, entry.epoch
            ),
        });
    }
    if entry.payload.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "entry.payload",
            reason: "log entry payload must not be empty".to_owned(),
        });
    }
    if entry.payload.len() > MAX_LOG_ENTRY_PAYLOAD_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "entry.payload",
            size: entry.payload.len(),
            limit: MAX_LOG_ENTRY_PAYLOAD_BYTES,
        });
    }
    Ok(LogEntry {
        position: LogPosition(entry.position),
        epoch: Epoch(entry.epoch),
        payload: entry.payload,
    })
}

/// Validates a `strata.peer.v1.FollowRequest` for `memory-object` warm follower streaming (`O2`).
pub fn validate_follow_request(req: &v1::FollowRequest) -> Result<(), ProtoError> {
    validate_identifier("partition_id", &req.partition_id)?;
    validate_identifier("follower_node_id", &req.follower_node_id)?;
    if req.from_position == 0 {
        return Err(ProtoError::InvalidField {
            field: "from_position",
            reason: "from_position must be >= 1".to_owned(),
        });
    }
    Ok(())
}

/// Validates a committed `strata.peer.v1.FollowFrame` streamed to a warm follower (`O2`).
pub fn validate_follow_frame(frame: &v1::FollowFrame) -> Result<(), ProtoError> {
    if frame.epoch == 0 || frame.position == 0 {
        return Err(ProtoError::InvalidField {
            field: "follow_frame",
            reason: "epoch and position must both be >= 1".to_owned(),
        });
    }
    if frame.commit_index < frame.position {
        return Err(ProtoError::InvalidField {
            field: "commit_index",
            reason: format!(
                "commit_index ({}) must be >= frame position ({}) so uncommitted frames are never streamed",
                frame.commit_index, frame.position
            ),
        });
    }
    if frame.stle_frame.is_empty() {
        return Err(ProtoError::MissingField {
            field: "stle_frame",
        });
    }
    let max_frame = MAX_LOG_ENTRY_PAYLOAD_BYTES + 64;
    if frame.stle_frame.len() > max_frame {
        return Err(ProtoError::PayloadTooLarge {
            field: "stle_frame",
            size: frame.stle_frame.len(),
            limit: max_frame,
        });
    }
    Ok(())
}
