//! Peer replication RPC messages (`strata.peer.v1`) and compact log record framing.

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition, ObjectPath, ReplicaMeta};

use crate::TierProfile;
use crate::coord::error::validate_segment_id;

use super::codec::{base64_bytes, base64_encoded_len, serialize_json_bounded, wire_entries};
use super::error::ReplError;

/// Peer RPC method name for log append / truncation (`strata.peer.v1/append`).
pub const METHOD_APPEND: &str = "strata.peer.v1/append";

/// Peer RPC method name for epoch recovery probe (`strata.peer.v1/probe`).
pub const METHOD_PROBE: &str = "strata.peer.v1/probe";

/// Peer RPC method name for linearizable read-index quorum check (`strata.peer.v1/read_index`).
pub const METHOD_READ_INDEX: &str = "strata.peer.v1/read_index";

/// Maximum serialized peer RPC or degraded segment payload accepted (16 MiB).
pub const MAX_REPL_RPC_BYTES: usize = 16 * 1024 * 1024;

/// Conservative wire-byte budget reserved for log entries inside a single RPC or degraded segment,
/// leaving headroom for envelope metadata (`partition_id`, `epoch`, `prev`, status tags).
pub const MAX_RPC_ENTRIES_WIRE_BYTES: usize = MAX_REPL_RPC_BYTES - 4096;

/// Maximum encoded [`LogRecord`] byte length (8 MiB, ensuring any single record base64-encodes
/// well inside [`MAX_RPC_ENTRIES_WIRE_BYTES`]).
pub const MAX_LOG_RECORD_BYTES: usize = 8 * 1024 * 1024;

/// Maximum number of log entries carried in one `AppendRequest` or `ProbeResponse`.
pub const MAX_ENTRIES_PER_RPC: usize = 4096;

/// Per-entry JSON framing overhead (`{"position":...,"epoch":...,"payload":"..."},`).
const WIRE_ENTRY_OVERHEAD_BYTES: usize = 128;

mod record_codec;
use record_codec::{
    RECORD_TAG_BARRIER, RECORD_TAG_DATA, RECORD_TAG_PROFILE_SEAL, RECORD_TAG_SEAL,
    RECORD_TAG_SPLIT_CHILD_BARRIER, decode_barrier, decode_profile_seal, decode_seal,
    decode_split_child_barrier, encode_barrier, encode_data, encode_profile_seal, encode_seal,
    encode_split_child_barrier,
};

/// Object-store path for a degraded RF-1 upload-before-acknowledge segment (`A5`).
pub fn degraded_segment_path(
    partition_id: &str,
    epoch: Epoch,
    start_pos: LogPosition,
    end_pos: LogPosition,
) -> Result<ObjectPath, ReplError> {
    validate_segment_id(partition_id).map_err(ReplError::Coord)?;
    ObjectPath::parse(format!(
        "partitions/{partition_id}/degraded/e{:020}-s{:020}-e{:020}",
        epoch.0, start_pos.0, end_pos.0
    ))
    .map_err(|e| ReplError::Codec(format!("invalid degraded segment path: {e}")))
}

/// Conservative upper bound on the serialized JSON wire bytes of `entry` inside [`AppendRequest`] or [`ProbeResponse`].
#[must_use]
pub fn estimated_entry_wire_bytes(entry: &LogEntry) -> usize {
    WIRE_ENTRY_OVERHEAD_BYTES.saturating_add(base64_encoded_len(entry.payload.len()))
}

/// Typed logical payload carried inside each [`LogEntry::payload`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum LogRecord {
    /// Epoch-start activation barrier committed before any normal write in `epoch` (`A4`).
    Barrier { epoch: Epoch },
    /// Application / document mutation payload bytes.
    Data {
        #[serde(with = "base64_bytes")]
        payload: Bytes,
    },
    /// Terminal split-seal record marking the point of no return (`I7`).
    Seal {
        #[serde(with = "base64_bytes")]
        split_key: Bytes,
        left_child_id: String,
        right_child_id: String,
    },
    /// Epoch-start activation barrier for a newly split child partition recording its lineage.
    SplitChildBarrier {
        epoch: Epoch,
        parent_partition_id: String,
        parent_seal_position: LogPosition,
    },
    /// Terminal seal record for an in-place tier-profile migration (`R1`, `specs/protocol.md` §6.4).
    ProfileSeal { from: TierProfile, to: TierProfile },
}

impl LogRecord {
    /// Encodes a [`LogRecord`] to compact tagged bytes (`1 + N` bytes) for [`LogEntry::payload`].
    pub fn encode(&self) -> Result<Bytes, ReplError> {
        match self {
            Self::Barrier { epoch } => encode_barrier(*epoch),
            Self::Data { payload } => encode_data(payload),
            Self::Seal {
                split_key,
                left_child_id,
                right_child_id,
            } => encode_seal(split_key, left_child_id, right_child_id),
            Self::SplitChildBarrier {
                epoch,
                parent_partition_id,
                parent_seal_position,
            } => encode_split_child_barrier(*epoch, parent_partition_id, *parent_seal_position),
            Self::ProfileSeal { from, to } => encode_profile_seal(*from, *to),
        }
    }

    /// Decodes a [`LogRecord`] from [`LogEntry::payload`].
    pub fn decode(bytes: &[u8]) -> Result<Self, ReplError> {
        Self::check_size(bytes)?;
        match bytes[0] {
            RECORD_TAG_BARRIER => decode_barrier(bytes),
            RECORD_TAG_DATA => Ok(Self::Data {
                payload: Bytes::copy_from_slice(&bytes[1..]),
            }),
            RECORD_TAG_SEAL => decode_seal(&bytes[1..]),
            RECORD_TAG_SPLIT_CHILD_BARRIER => decode_split_child_barrier(&bytes[1..]),
            RECORD_TAG_PROFILE_SEAL => decode_profile_seal(&bytes[1..]),
            other => Err(ReplError::Codec(format!(
                "unknown log record tag 0x{other:02x}"
            ))),
        }
    }

    /// Borrows the data payload of an already validated journal entry.
    pub(crate) fn data_payload(bytes: &[u8]) -> Result<Option<&[u8]>, ReplError> {
        Self::check_size(bytes)?;
        if bytes[0] == RECORD_TAG_DATA {
            Ok(Some(&bytes[1..]))
        } else {
            Self::decode(bytes).map(|_| None)
        }
    }

    fn check_size(bytes: &[u8]) -> Result<(), ReplError> {
        if bytes.is_empty() {
            return Err(ReplError::Codec("empty log record payload".to_owned()));
        }
        if bytes.len() > MAX_LOG_RECORD_BYTES {
            return Err(ReplError::Codec(format!(
                "log record exceeds {MAX_LOG_RECORD_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

/// Validates that `entry.payload` decodes as a bounded [`LogRecord`] and that any
/// `Barrier` record's embedded epoch matches `entry.epoch`.
pub(crate) fn validate_log_entry_record(entry: &LogEntry) -> Result<LogRecord, ReplError> {
    let record = LogRecord::decode(&entry.payload)?;
    if let LogRecord::Barrier { epoch } = record
        && epoch != entry.epoch
    {
        return Err(ReplError::Codec(format!(
            "barrier record epoch {} at pos {} does not match entry epoch {}",
            epoch.0, entry.position.0, entry.epoch.0
        )));
    }
    Ok(record)
}

/// Wire envelope for a degraded RF-1 segment object stored at [`degraded_segment_path`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DegradedSegment {
    pub partition_id: String,
    pub epoch: Epoch,
    #[serde(with = "wire_entries")]
    pub entries: Vec<LogEntry>,
}

/// Request from partition owner to a replica to match `prev`, optionally truncate a divergent
/// tail, durably append `entries`, and advance `leader_commit`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendRequest {
    pub partition_id: String,
    pub epoch: Epoch,
    pub prev: LogPoint,
    #[serde(with = "wire_entries")]
    pub entries: Vec<LogEntry>,
    pub leader_commit: LogPosition,
    /// Target `(position, epoch)` that completes an in-progress multi-chunk catch-up (`A1`, `I1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catchup_target: Option<LogPoint>,
}

/// Reply from a replica to an [`AppendRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "kebab-case")]
pub enum AppendResponse {
    /// Request was accepted and durably synced through `durable_position` (the highest position
    /// verified by this request).
    Accepted {
        promised_epoch: Epoch,
        durable_position: LogPosition,
    },
    /// Replica rejected because it has already promised a strictly higher epoch (`A1`).
    Fenced { promised_epoch: Epoch },
    /// Replica's log did not match `prev` (`A2`); owner should backtrack using `conflict_position`.
    LogMismatch {
        promised_epoch: Epoch,
        last_point: LogPoint,
        /// Hint position at or before the mismatch (e.g., last matching or start of conflict epoch).
        conflict_position: LogPosition,
    },
}

/// Request sent by a new owner during epoch recovery to fence replicas (`A1`) and inspect
/// their durable log tail (`A2`, `A4`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeRequest {
    pub partition_id: String,
    pub epoch: Epoch,
    /// Return entries strictly after `entries_after` (bounded by `max_entries` and wire byte budget).
    pub entries_after: LogPosition,
    pub max_entries: usize,
}

/// Reply from a replica to a [`ProbeRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "kebab-case")]
pub enum ProbeResponse {
    /// Replica fenced `promised_epoch >= req.epoch` and reports its durable log state.
    Ok(ProbeLog),
    /// The replica retains only entries strictly after this nonzero replay base.
    WithReplayBase {
        replay_base: LogPoint,
        log: ProbeLog,
    },
    /// Replica already promised a higher epoch (`A1`).
    Fenced { promised_epoch: Epoch },
}

/// Durable log state reported after successfully fencing a replica.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeLog {
    pub promised_epoch: Epoch,
    pub last_point: LogPoint,
    pub commit_index: LogPosition,
    /// Minimum durable `(epoch, position)` tip required before acting as an intact witness.
    #[serde(default)]
    pub min_witness_point: LogPoint,
    #[serde(with = "wire_entries")]
    pub entries: Vec<LogEntry>,
}

/// Quorum liveness/authority check for linearizable owner reads (`I5`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexRequest {
    pub partition_id: String,
    pub epoch: Epoch,
    pub read_index: LogPosition,
}

/// Reply from a replica to a [`ReadIndexRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "kebab-case")]
pub enum ReadIndexResponse {
    /// Replica confirms `promised_epoch == req.epoch` (owner is not fenced).
    Confirmed { promised_epoch: Epoch },
    /// Replica already promised a higher epoch; owner must step down (`A1`, `I5`).
    Fenced { promised_epoch: Epoch },
}

/// Reply from a replica to a peer `Heartbeat` RPC (`I3`, `A2`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeartbeatOutcome {
    /// Replica accepted the heartbeat at `promised_epoch` with durable log tip `durable_position`.
    Ack {
        promised_epoch: Epoch,
        durable_position: LogPosition,
    },
    /// Replica already promised a strictly higher epoch (`A1`).
    Fenced { promised_epoch: Epoch },
}

/// Atomic committed log slice returned by [`super::ReplicaState::read_committed_slice`] for `FetchLog`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedLogSlice {
    pub promised_epoch: Epoch,
    pub commit_index: LogPosition,
    pub entries: Vec<LogEntry>,
    pub reached_tip: bool,
}

/// Serializes any peer RPC message to bounded JSON bytes without unbounded allocation.
pub fn encode_rpc<T: Serialize>(msg: &T) -> Result<Bytes, ReplError> {
    serialize_json_bounded(msg, MAX_REPL_RPC_BYTES, "peer rpc payload")
}

/// Deserializes any peer RPC message with bounded payload size.
pub fn decode_rpc<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, ReplError> {
    if bytes.len() > MAX_REPL_RPC_BYTES {
        return Err(ReplError::Codec(format!(
            "peer rpc payload exceeds {MAX_REPL_RPC_BYTES} bytes"
        )));
    }
    serde_json::from_slice(bytes).map_err(|e| ReplError::Codec(format!("decode peer rpc: {e}")))
}

/// Validates structural invariants of an incoming [`AppendRequest`].
pub(crate) fn validate_append_request(req: &AppendRequest) -> Result<(), ReplError> {
    if req.epoch.0 == 0 {
        return Err(ReplError::InvalidRequest(
            "append epoch must be >= 1".to_owned(),
        ));
    }
    if (req.prev.position.0 == 0) != (req.prev.epoch.0 == 0) {
        return Err(ReplError::InvalidRequest(format!(
            "invalid prev log point ({}, {}): position and epoch must both be zero or both non-zero",
            req.prev.position.0, req.prev.epoch.0
        )));
    }
    if req.prev.epoch > req.epoch {
        return Err(ReplError::InvalidRequest(format!(
            "prev epoch {} exceeds request epoch {}",
            req.prev.epoch.0, req.epoch.0
        )));
    }
    if req.entries.len() > MAX_ENTRIES_PER_RPC {
        return Err(ReplError::InvalidRequest(format!(
            "append batch size {} exceeds max {MAX_ENTRIES_PER_RPC}",
            req.entries.len()
        )));
    }
    let mut expected_pos = req
        .prev
        .position
        .0
        .checked_add(1)
        .ok_or_else(|| ReplError::InvalidRequest("prev position overflow".to_owned()))?;
    let mut min_epoch = req.prev.epoch;
    for entry in &req.entries {
        if entry.position.0 != expected_pos {
            return Err(ReplError::InvalidRequest(format!(
                "non-consecutive entry position: expected {expected_pos}, got {}",
                entry.position.0
            )));
        }
        if entry.epoch.0 == 0 || entry.epoch > req.epoch || entry.epoch < min_epoch {
            return Err(ReplError::InvalidRequest(format!(
                "invalid entry epoch {} for request epoch {} (min {})",
                entry.epoch.0, req.epoch.0, min_epoch.0
            )));
        }
        validate_log_entry_record(entry)?;
        min_epoch = entry.epoch;
        expected_pos = expected_pos
            .checked_add(1)
            .ok_or_else(|| ReplError::InvalidRequest("entry position overflow".to_owned()))?;
    }
    if let Some(target) = req.catchup_target {
        if target.position.0 == 0 || target.epoch.0 == 0 || target.epoch > req.epoch {
            return Err(ReplError::InvalidRequest(format!(
                "invalid catchup_target ({}, {}) for request epoch {}",
                target.position.0, target.epoch.0, req.epoch.0
            )));
        }
        let batch_end = req.entries.last().map_or(req.prev, |e| LogPoint {
            position: e.position,
            epoch: e.epoch,
        });
        if !ReplicaMeta::point_ge(target, batch_end) {
            return Err(ReplError::InvalidRequest(format!(
                "catchup_target ({}, {}) precedes batch end ({}, {})",
                target.position.0, target.epoch.0, batch_end.position.0, batch_end.epoch.0
            )));
        }
    }
    Ok(())
}

/// Builds consecutive [`LogEntry`] records for `payloads` starting at `prev_pos + 1`,
/// validating each record and the aggregate wire byte budget before any local log append.
pub(crate) fn build_data_entries(
    epoch: Epoch,
    prev_pos: LogPosition,
    payloads: Vec<Bytes>,
) -> Result<(Vec<LogEntry>, Vec<LogPosition>), ReplError> {
    let mut entries = Vec::with_capacity(payloads.len());
    let mut positions = Vec::with_capacity(payloads.len());
    let mut wire_bytes = 0usize;
    let mut next_pos = prev_pos
        .0
        .checked_add(1)
        .ok_or_else(|| ReplError::InvalidRequest("log position overflow".to_owned()))?;
    for payload in payloads {
        let pos = LogPosition(next_pos);
        let encoded = LogRecord::Data { payload }.encode()?;
        let entry = LogEntry {
            position: pos,
            epoch,
            payload: encoded,
        };
        wire_bytes = wire_bytes.saturating_add(estimated_entry_wire_bytes(&entry));
        if wire_bytes > MAX_RPC_ENTRIES_WIRE_BYTES {
            return Err(ReplError::Codec(format!(
                "commit_batch wire size ({wire_bytes} bytes) exceeds RPC budget {MAX_RPC_ENTRIES_WIRE_BYTES}"
            )));
        }
        entries.push(entry);
        positions.push(pos);
        next_pos = next_pos
            .checked_add(1)
            .ok_or_else(|| ReplError::InvalidRequest("log position overflow".to_owned()))?;
    }
    Ok((entries, positions))
}
