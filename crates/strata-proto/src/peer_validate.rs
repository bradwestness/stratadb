//! Boundary validators for `strata.peer.v1` replication RPC requests and responses.

use prost::Message;
use strata_substrate::{Epoch, LogPoint, LogPosition, ReplicaMeta};

use crate::error::ProtoError;
use crate::peer::v1;
use crate::peer_codec::{
    MAX_ENTRIES_PER_PEER_RPC, MAX_LOG_ENTRY_PAYLOAD_BYTES, MAX_PEER_MESSAGE_BYTES,
    log_point_from_proto, validate_identifier,
};

/// Maximum byte length of a single canonical `STLE` frame (`MAX_LOG_ENTRY_PAYLOAD_BYTES` + 60 B framing + 4 B margin).
const MAX_STLE_FRAME_BYTES: usize = MAX_LOG_ENTRY_PAYLOAD_BYTES + 64;

/// Validates a `strata.peer.v1.AppendRequest` at the gRPC boundary.
pub fn validate_append_request(req: &v1::AppendRequest) -> Result<(), ProtoError> {
    validate_identifier("partition_id", &req.partition_id)?;
    require_nonzero_epoch("epoch", req.epoch)?;
    let prev = log_point_from_proto(req.prev, "prev")?;
    if prev.epoch.0 > req.epoch {
        return Err(ProtoError::InvalidField {
            field: "prev.epoch",
            reason: format!(
                "prev.epoch ({}) exceeds request epoch ({})",
                prev.epoch.0, req.epoch
            ),
        });
    }
    if req.entries.len() > MAX_ENTRIES_PER_PEER_RPC {
        return Err(ProtoError::CountOutOfBounds {
            field: "entries",
            count: req.entries.len(),
            limit: MAX_ENTRIES_PER_PEER_RPC,
        });
    }
    validate_contiguous_entries(&req.entries, prev.position.0, prev.epoch.0, req.epoch)?;
    if let Some(target) = req.catchup_target {
        let ct = log_point_from_proto(Some(target), "catchup_target")?;
        if ct.position.0 == 0 || ct.epoch.0 > req.epoch {
            return Err(ProtoError::InvalidField {
                field: "catchup_target",
                reason: "catchup_target must have position >= 1 and epoch <= request epoch"
                    .to_owned(),
            });
        }
        let batch_end = req.entries.last().map_or(prev, |e| LogPoint {
            position: LogPosition(e.position),
            epoch: Epoch(e.epoch),
        });
        if !ReplicaMeta::point_ge(ct, batch_end) {
            return Err(ProtoError::InvalidField {
                field: "catchup_target",
                reason: format!(
                    "catchup_target ({}, {}) precedes batch end ({}, {})",
                    ct.position.0, ct.epoch.0, batch_end.position.0, batch_end.epoch.0
                ),
            });
        }
    }
    let encoded_len = req.encoded_len();
    if encoded_len > MAX_PEER_MESSAGE_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "append_request",
            size: encoded_len,
            limit: MAX_PEER_MESSAGE_BYTES,
        });
    }
    Ok(())
}

/// Validates a `strata.peer.v1.AppendResponse` at the gRPC boundary.
pub fn validate_append_response(resp: &v1::AppendResponse) -> Result<(), ProtoError> {
    match resp.result.as_ref() {
        None => Err(ProtoError::MissingField { field: "result" }),
        Some(v1::append_response::Result::Accepted(acc)) => {
            require_nonzero_epoch("accepted.promised_epoch", acc.promised_epoch)
        }
        Some(v1::append_response::Result::Fenced(fenced)) => {
            require_nonzero_epoch("fenced.promised_epoch", fenced.promised_epoch)
        }
        Some(v1::append_response::Result::LogMismatch(mm)) => {
            require_nonzero_epoch("log_mismatch.promised_epoch", mm.promised_epoch)?;
            let last = log_point_from_proto(mm.last_point, "log_mismatch.last_point")?;
            if last.epoch.0 > mm.promised_epoch {
                return Err(ProtoError::InvalidField {
                    field: "log_mismatch.last_point.epoch",
                    reason: "last_point.epoch exceeds promised_epoch".to_owned(),
                });
            }
            if mm.conflict_position > last.position.0 {
                return Err(ProtoError::InvalidField {
                    field: "log_mismatch.conflict_position",
                    reason: format!(
                        "conflict_position ({}) exceeds last_point.position ({})",
                        mm.conflict_position, last.position.0
                    ),
                });
            }
            Ok(())
        }
    }
}

/// Validates a `strata.peer.v1.ProbeRequest` at the gRPC boundary.
///
/// `max_entries == 0` is permitted for metadata/fencing-only probes during epoch recovery (`A1`/`A4`).
pub fn validate_probe_request(req: &v1::ProbeRequest) -> Result<(), ProtoError> {
    validate_identifier("partition_id", &req.partition_id)?;
    require_nonzero_epoch("epoch", req.epoch)?;
    let max_entries = req.max_entries as usize;
    if max_entries > MAX_ENTRIES_PER_PEER_RPC {
        return Err(ProtoError::CountOutOfBounds {
            field: "max_entries",
            count: max_entries,
            limit: MAX_ENTRIES_PER_PEER_RPC,
        });
    }
    Ok(())
}

/// Validates a `strata.peer.v1.ProbeResponse` at the gRPC boundary.
pub fn validate_probe_response(resp: &v1::ProbeResponse) -> Result<(), ProtoError> {
    match resp.result.as_ref() {
        None => Err(ProtoError::MissingField { field: "result" }),
        Some(v1::probe_response::Result::Fenced(fenced)) => {
            require_nonzero_epoch("fenced.promised_epoch", fenced.promised_epoch)
        }
        Some(v1::probe_response::Result::Ok(ok)) => validate_probe_ok(ok),
        Some(v1::probe_response::Result::WithReplayBase(reply)) => {
            validate_probe_with_replay_base(reply)
        }
    }
}

fn validate_probe_with_replay_base(reply: &v1::ProbeWithReplayBase) -> Result<(), ProtoError> {
    let log = reply
        .log
        .as_ref()
        .ok_or(ProtoError::MissingField { field: "log" })?;
    validate_probe_ok(log)?;
    let last = log_point_from_proto(log.last_point, "log.last_point")?;
    let base = log_point_from_proto(reply.replay_base, "replay_base")?;
    if base.position.0 == 0
        || base.position > last.position
        || base.epoch > last.epoch
        || (base.position == last.position && base != last)
        || log
            .entries
            .first()
            .is_some_and(|entry| entry.position <= base.position.0 || entry.epoch < base.epoch.0)
    {
        return Err(ProtoError::InvalidField {
            field: "replay_base",
            reason: "replay base must precede retained entries and be consistent with the tip"
                .into(),
        });
    }
    Ok(())
}

fn validate_probe_ok(ok: &v1::ProbeOk) -> Result<(), ProtoError> {
    require_nonzero_epoch("ok.promised_epoch", ok.promised_epoch)?;
    let last = log_point_from_proto(ok.last_point, "ok.last_point")?;
    if last.epoch.0 > ok.promised_epoch {
        return Err(ProtoError::InvalidField {
            field: "ok.last_point.epoch",
            reason: "last_point.epoch exceeds promised_epoch".to_owned(),
        });
    }
    if ok.commit_index > last.position.0 {
        return Err(ProtoError::InvalidField {
            field: "ok.commit_index",
            reason: format!(
                "commit_index ({}) exceeds last_point.position ({})",
                ok.commit_index, last.position.0
            ),
        });
    }
    let witness = log_point_from_proto(ok.min_witness_point, "ok.min_witness_point")?;
    if witness.epoch.0 > ok.promised_epoch {
        return Err(ProtoError::InvalidField {
            field: "ok.min_witness_point.epoch",
            reason: format!(
                "min_witness_point.epoch ({}) exceeds promised_epoch ({})",
                witness.epoch.0, ok.promised_epoch
            ),
        });
    }
    if ok.entries.len() > MAX_ENTRIES_PER_PEER_RPC {
        return Err(ProtoError::CountOutOfBounds {
            field: "ok.entries",
            count: ok.entries.len(),
            limit: MAX_ENTRIES_PER_PEER_RPC,
        });
    }
    validate_page_entries(&ok.entries, last.position.0, last.epoch.0, Some(last))
}

/// Validates a `strata.peer.v1.ReadIndexRequest` at the gRPC boundary.
pub fn validate_read_index_request(req: &v1::ReadIndexRequest) -> Result<(), ProtoError> {
    validate_identifier("partition_id", &req.partition_id)?;
    require_nonzero_epoch("epoch", req.epoch)
}

/// Validates a `strata.peer.v1.ReadIndexResponse` at the gRPC boundary.
pub fn validate_read_index_response(resp: &v1::ReadIndexResponse) -> Result<(), ProtoError> {
    match resp.result.as_ref() {
        None => Err(ProtoError::MissingField { field: "result" }),
        Some(v1::read_index_response::Result::Confirmed(c)) => {
            require_nonzero_epoch("confirmed.promised_epoch", c.promised_epoch)
        }
        Some(v1::read_index_response::Result::Fenced(f)) => {
            require_nonzero_epoch("fenced.promised_epoch", f.promised_epoch)
        }
    }
}

/// Validates a `strata.peer.v1.FetchLogRequest` at the gRPC boundary.
pub fn validate_fetch_log_request(req: &v1::FetchLogRequest) -> Result<(), ProtoError> {
    validate_identifier("partition_id", &req.partition_id)?;
    if req.from_position == 0 {
        return Err(ProtoError::InvalidField {
            field: "from_position",
            reason: "from_position must be >= 1".to_owned(),
        });
    }
    let max_entries = usize::try_from(req.max_entries).unwrap_or(usize::MAX);
    if max_entries == 0 || max_entries > MAX_ENTRIES_PER_PEER_RPC {
        return Err(ProtoError::CountOutOfBounds {
            field: "max_entries",
            count: max_entries,
            limit: MAX_ENTRIES_PER_PEER_RPC,
        });
    }
    if v1::FetchMode::try_from(req.mode).is_err() {
        return Err(ProtoError::InvalidField {
            field: "mode",
            reason: format!("unknown FetchMode {}", req.mode),
        });
    }
    Ok(())
}

/// Validates a `strata.peer.v1.FetchLogChunk` streamed during learner catch-up or feed tailing.
pub fn validate_fetch_log_chunk(chunk: &v1::FetchLogChunk) -> Result<(), ProtoError> {
    require_nonzero_epoch("epoch", chunk.epoch)?;
    if chunk.entries.len() > MAX_ENTRIES_PER_PEER_RPC {
        return Err(ProtoError::CountOutOfBounds {
            field: "entries",
            count: chunk.entries.len(),
            limit: MAX_ENTRIES_PER_PEER_RPC,
        });
    }
    validate_page_entries(&chunk.entries, chunk.commit_index, chunk.epoch, None)
}

/// Validates a `strata.peer.v1.HeartbeatRequest` at the gRPC boundary.
pub fn validate_heartbeat_request(req: &v1::HeartbeatRequest) -> Result<(), ProtoError> {
    validate_identifier("partition_id", &req.partition_id)?;
    require_nonzero_epoch("epoch", req.epoch)?;
    validate_identifier("owner_node_id", &req.owner_node_id)?;
    let commit = log_point_from_proto(req.commit_point, "commit_point")?;
    if commit.epoch.0 > req.epoch {
        return Err(ProtoError::InvalidField {
            field: "commit_point.epoch",
            reason: format!(
                "commit_point.epoch ({}) exceeds request epoch ({})",
                commit.epoch.0, req.epoch
            ),
        });
    }
    Ok(())
}

/// Validates a `strata.peer.v1.HeadChangedRequest` at the gRPC boundary.
pub fn validate_head_changed_request(req: &v1::HeadChangedRequest) -> Result<(), ProtoError> {
    validate_identifier("partition_id", &req.partition_id)?;
    require_nonzero_epoch("epoch", req.epoch)?;
    match v1::HeadChangeReason::try_from(req.reason) {
        Ok(v1::HeadChangeReason::Unspecified) | Err(_) => Err(ProtoError::InvalidField {
            field: "reason",
            reason: format!("head change reason must be specified (got {})", req.reason),
        }),
        Ok(_) => Ok(()),
    }
}

/// Validates a `strata.peer.v1.HeartbeatResponse` at the gRPC boundary.
pub fn validate_heartbeat_response(resp: &v1::HeartbeatResponse) -> Result<(), ProtoError> {
    match resp.result.as_ref() {
        None => Err(ProtoError::MissingField { field: "result" }),
        Some(v1::heartbeat_response::Result::Ack(ack)) => {
            require_nonzero_epoch("ack.promised_epoch", ack.promised_epoch)
        }
        Some(v1::heartbeat_response::Result::Fenced(fenced)) => {
            require_nonzero_epoch("fenced.promised_epoch", fenced.promised_epoch)
        }
    }
}

fn require_nonzero_epoch(field: &'static str, epoch: u64) -> Result<(), ProtoError> {
    if epoch == 0 {
        return Err(ProtoError::InvalidField {
            field,
            reason: "epoch must be >= 1".to_owned(),
        });
    }
    Ok(())
}

fn validate_contiguous_entries(
    entries: &[v1::LogEntry],
    prev_position: u64,
    prev_epoch: u64,
    max_epoch: u64,
) -> Result<(), ProtoError> {
    let mut expected_pos = prev_position;
    let mut min_epoch = prev_epoch;
    let mut total_payload = 0_usize;
    for entry in entries {
        expected_pos = expected_pos
            .checked_add(1)
            .ok_or_else(|| ProtoError::InvalidField {
                field: "entries.position",
                reason: "log position overflow".to_owned(),
            })?;
        if entry.position != expected_pos {
            return Err(ProtoError::InvalidField {
                field: "entries.position",
                reason: format!(
                    "non-contiguous entry position: expected {expected_pos}, got {}",
                    entry.position
                ),
            });
        }
        if entry.epoch == 0 || entry.epoch < min_epoch || entry.epoch > max_epoch {
            return Err(ProtoError::InvalidField {
                field: "entries.epoch",
                reason: format!(
                    "entry epoch {} out of valid range {min_epoch}..={max_epoch}",
                    entry.epoch
                ),
            });
        }
        validate_append_entry_bytes(&entry.payload, &entry.stle_frame, &mut total_payload)?;
        min_epoch = entry.epoch;
    }
    Ok(())
}

fn validate_page_entries(
    entries: &[v1::LogEntry],
    max_position: u64,
    max_epoch: u64,
    exact_tail: Option<LogPoint>,
) -> Result<(), ProtoError> {
    let mut prev_pos: Option<u64> = None;
    let mut prev_epoch = 0_u64;
    let mut total_payload = 0_usize;
    for entry in entries {
        validate_page_entry_position(entry.position, prev_pos, max_position)?;
        validate_page_entry_epoch(entry, prev_epoch, max_epoch, exact_tail)?;
        validate_page_entry_bytes(&entry.payload, &entry.stle_frame, &mut total_payload)?;
        prev_pos = Some(entry.position);
        prev_epoch = entry.epoch;
    }
    Ok(())
}

fn validate_page_entry_position(
    position: u64,
    prev_pos: Option<u64>,
    max_position: u64,
) -> Result<(), ProtoError> {
    if position == 0 || position > max_position {
        return Err(ProtoError::InvalidField {
            field: "entries.position",
            reason: format!("entry position {position} out of valid range 1..={max_position}"),
        });
    }
    if let Some(prev) = prev_pos {
        let expected = prev
            .checked_add(1)
            .ok_or_else(|| ProtoError::InvalidField {
                field: "entries.position",
                reason: "log position overflow".to_owned(),
            })?;
        if position != expected {
            return Err(ProtoError::InvalidField {
                field: "entries.position",
                reason: format!(
                    "non-contiguous entry position: expected {expected}, got {position}"
                ),
            });
        }
    }
    Ok(())
}

fn validate_page_entry_epoch(
    entry: &v1::LogEntry,
    prev_epoch: u64,
    max_epoch: u64,
    exact_tail: Option<LogPoint>,
) -> Result<(), ProtoError> {
    if entry.epoch == 0 || entry.epoch < prev_epoch || entry.epoch > max_epoch {
        return Err(ProtoError::InvalidField {
            field: "entries.epoch",
            reason: format!(
                "entry epoch {} out of valid range {prev_epoch}..={max_epoch}",
                entry.epoch
            ),
        });
    }
    if let Some(tail) = exact_tail
        && entry.position == tail.position.0
        && entry.epoch != tail.epoch.0
    {
        return Err(ProtoError::InvalidField {
            field: "entries.epoch",
            reason: format!(
                "tail entry epoch {} at position {} mismatches last_point epoch {}",
                entry.epoch, entry.position, tail.epoch.0
            ),
        });
    }
    Ok(())
}

fn validate_append_entry_bytes(
    payload: &[u8],
    stle_frame: &[u8],
    total_payload: &mut usize,
) -> Result<(), ProtoError> {
    if payload.is_empty() && stle_frame.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "entries.payload",
            reason: "entry payload must not be empty".to_owned(),
        });
    }
    validate_bounded_entry_bytes(payload, stle_frame, total_payload)
}

fn validate_page_entry_bytes(
    payload: &[u8],
    stle_frame: &[u8],
    total_payload: &mut usize,
) -> Result<(), ProtoError> {
    if payload.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "entries.payload",
            reason: "entry payload must not be empty".to_owned(),
        });
    }
    validate_bounded_entry_bytes(payload, stle_frame, total_payload)
}

fn validate_bounded_entry_bytes(
    payload: &[u8],
    stle_frame: &[u8],
    total_payload: &mut usize,
) -> Result<(), ProtoError> {
    if payload.len() > MAX_LOG_ENTRY_PAYLOAD_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "entries.payload",
            size: payload.len(),
            limit: MAX_LOG_ENTRY_PAYLOAD_BYTES,
        });
    }
    if stle_frame.len() > MAX_STLE_FRAME_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "entries.stle_frame",
            size: stle_frame.len(),
            limit: MAX_STLE_FRAME_BYTES,
        });
    }
    *total_payload = total_payload
        .saturating_add(payload.len())
        .saturating_add(stle_frame.len());
    if *total_payload > MAX_PEER_MESSAGE_BYTES {
        return Err(ProtoError::PayloadTooLarge {
            field: "entries",
            size: *total_payload,
            limit: MAX_PEER_MESSAGE_BYTES,
        });
    }
    Ok(())
}
