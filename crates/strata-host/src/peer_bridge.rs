//! Lossless, validated bridge between `strata-node::repl` domain RPCs and
//! `strata.peer.v1` protobuf wire messages.
//!
//! Shared by both [`crate::TonicPeerTransport`] (client side) and `strata-server`'s
//! `PeerReplication` service (server side) so wire validation and conversion stay
//! strictly symmetric.

use bytes::Bytes;
use strata_node::repl::{
    AppendRequest, AppendResponse, LogRecord, ProbeLog, ProbeRequest, ProbeResponse,
    ReadIndexRequest, ReadIndexResponse, StleKind, stle_from_log_entry, stle_to_log_entry,
};
use strata_proto::ProtoError;
use strata_proto::peer::v1;
use strata_proto::peer_codec::{
    MAX_PEER_MESSAGE_BYTES, log_entry_from_proto, log_entry_to_proto, log_point_from_proto,
    log_point_to_proto, validate_append_request, validate_append_response, validate_probe_request,
    validate_probe_response, validate_read_index_request, validate_read_index_response,
};
use strata_substrate::{Epoch, LogPosition};

/// Converts and validates a domain [`AppendRequest`] into a protobuf [`v1::AppendRequest`],
/// encoding each entry as a single canonical zero-re-encode binary `STLE` frame
/// (`specs/formats.md` §3.1) without duplicating raw bytes in `payload`.
pub fn append_request_to_proto(req: &AppendRequest) -> Result<v1::AppendRequest, ProtoError> {
    let mut entries = Vec::with_capacity(req.entries.len());
    let mut prev_epoch = req.prev.epoch;
    for entry in &req.entries {
        let mut proto_entry = log_entry_to_proto(entry)?;
        let kind = match LogRecord::decode(&entry.payload) {
            Ok(LogRecord::Barrier { .. } | LogRecord::SplitChildBarrier { .. }) => {
                StleKind::Barrier
            }
            Ok(LogRecord::Seal { .. }) => StleKind::Seal,
            Ok(LogRecord::ProfileSeal { .. }) => StleKind::ProfileSeal,
            _ => StleKind::Write,
        };
        let frame = stle_from_log_entry(0, kind, prev_epoch, 0, entry).map_err(|e| {
            ProtoError::InvalidField {
                field: "entries.stle_frame",
                reason: e.to_string(),
            }
        })?;
        proto_entry.payload = Bytes::new();
        proto_entry.stle_frame = frame;
        prev_epoch = entry.epoch;
        entries.push(proto_entry);
    }
    let proto = v1::AppendRequest {
        partition_id: req.partition_id.clone(),
        epoch: req.epoch.0,
        prev: Some(log_point_to_proto(req.prev)),
        entries,
        leader_commit: req.leader_commit.0,
        catchup_target: req.catchup_target.map(log_point_to_proto),
    };
    validate_append_request(&proto)?;
    Ok(proto)
}

/// Validates and converts a protobuf [`v1::AppendRequest`] into a domain [`AppendRequest`],
/// verifying any attached binary `STLE` frame CRC32C and coordinate parity without re-encoding.
pub fn append_request_from_proto(req: v1::AppendRequest) -> Result<AppendRequest, ProtoError> {
    validate_append_request(&req)?;
    let prev = log_point_from_proto(req.prev, "prev")?;
    let catchup_target = req
        .catchup_target
        .map(|pt| log_point_from_proto(Some(pt), "catchup_target"))
        .transpose()?;
    let mut entries = Vec::with_capacity(req.entries.len());
    let mut total_decompressed_bytes = 0_usize;
    for proto_entry in req.entries {
        let decoded = decode_append_entry(proto_entry)?;
        total_decompressed_bytes = total_decompressed_bytes.saturating_add(decoded.payload.len());
        if total_decompressed_bytes > MAX_PEER_MESSAGE_BYTES {
            return Err(ProtoError::PayloadTooLarge {
                field: "entries",
                size: total_decompressed_bytes,
                limit: MAX_PEER_MESSAGE_BYTES,
            });
        }
        entries.push(decoded);
    }
    Ok(AppendRequest {
        partition_id: req.partition_id,
        epoch: Epoch(req.epoch),
        prev,
        entries,
        leader_commit: LogPosition(req.leader_commit),
        catchup_target,
    })
}

fn decode_append_entry(
    proto_entry: v1::LogEntry,
) -> Result<strata_substrate::LogEntry, ProtoError> {
    if proto_entry.stle_frame.is_empty() {
        return log_entry_from_proto(proto_entry);
    }
    let (_, stle_entry) = stle_to_log_entry(&proto_entry.stle_frame)
        .map_err(|e| ProtoError::Decode(e.to_string()))?;
    if stle_entry.payload.is_empty() {
        return Err(ProtoError::InvalidField {
            field: "entries.stle_frame",
            reason: "STLE frame payload must not be empty".to_owned(),
        });
    }
    if stle_entry.position.0 != proto_entry.position
        || stle_entry.epoch.0 != proto_entry.epoch
        || (!proto_entry.payload.is_empty() && stle_entry.payload != proto_entry.payload)
    {
        return Err(ProtoError::InvalidField {
            field: "entries.stle_frame",
            reason: "STLE frame metadata/payload does not match LogEntry fields".to_owned(),
        });
    }
    Ok(stle_entry)
}

/// Converts and validates a domain [`AppendResponse`] into a protobuf [`v1::AppendResponse`].
pub fn append_response_to_proto(resp: &AppendResponse) -> Result<v1::AppendResponse, ProtoError> {
    let result = match resp {
        AppendResponse::Accepted {
            promised_epoch,
            durable_position,
        } => v1::append_response::Result::Accepted(v1::AppendAccepted {
            promised_epoch: promised_epoch.0,
            durable_position: durable_position.0,
        }),
        AppendResponse::Fenced { promised_epoch } => {
            v1::append_response::Result::Fenced(v1::PeerFenced {
                promised_epoch: promised_epoch.0,
            })
        }
        AppendResponse::LogMismatch {
            promised_epoch,
            last_point,
            conflict_position,
        } => v1::append_response::Result::LogMismatch(v1::AppendLogMismatch {
            promised_epoch: promised_epoch.0,
            last_point: Some(log_point_to_proto(*last_point)),
            conflict_position: conflict_position.0,
        }),
    };
    let proto = v1::AppendResponse {
        result: Some(result),
    };
    validate_append_response(&proto)?;
    Ok(proto)
}

/// Validates and converts a protobuf [`v1::AppendResponse`] into a domain [`AppendResponse`].
pub fn append_response_from_proto(resp: v1::AppendResponse) -> Result<AppendResponse, ProtoError> {
    validate_append_response(&resp)?;
    match resp.result {
        None => Err(ProtoError::MissingField { field: "result" }),
        Some(v1::append_response::Result::Accepted(acc)) => Ok(AppendResponse::Accepted {
            promised_epoch: Epoch(acc.promised_epoch),
            durable_position: LogPosition(acc.durable_position),
        }),
        Some(v1::append_response::Result::Fenced(f)) => Ok(AppendResponse::Fenced {
            promised_epoch: Epoch(f.promised_epoch),
        }),
        Some(v1::append_response::Result::LogMismatch(mm)) => Ok(AppendResponse::LogMismatch {
            promised_epoch: Epoch(mm.promised_epoch),
            last_point: log_point_from_proto(mm.last_point, "log_mismatch.last_point")?,
            conflict_position: LogPosition(mm.conflict_position),
        }),
    }
}

/// Converts and validates a domain [`ProbeRequest`] into a protobuf [`v1::ProbeRequest`].
pub fn probe_request_to_proto(req: &ProbeRequest) -> Result<v1::ProbeRequest, ProtoError> {
    let max_entries = u32::try_from(req.max_entries).map_err(|_| ProtoError::CountOutOfBounds {
        field: "max_entries",
        count: req.max_entries,
        limit: u32::MAX as usize,
    })?;
    let proto = v1::ProbeRequest {
        partition_id: req.partition_id.clone(),
        epoch: req.epoch.0,
        entries_after: req.entries_after.0,
        max_entries,
    };
    validate_probe_request(&proto)?;
    Ok(proto)
}

/// Validates and converts a protobuf [`v1::ProbeRequest`] into a domain [`ProbeRequest`].
pub fn probe_request_from_proto(req: v1::ProbeRequest) -> Result<ProbeRequest, ProtoError> {
    validate_probe_request(&req)?;
    Ok(ProbeRequest {
        partition_id: req.partition_id,
        epoch: Epoch(req.epoch),
        entries_after: LogPosition(req.entries_after),
        max_entries: req.max_entries as usize,
    })
}

/// Converts and validates a domain [`ProbeResponse`] into a protobuf [`v1::ProbeResponse`].
pub fn probe_response_to_proto(resp: &ProbeResponse) -> Result<v1::ProbeResponse, ProtoError> {
    let result = match resp {
        ProbeResponse::Ok(log) => v1::probe_response::Result::Ok(probe_log_to_proto(log)?),
        ProbeResponse::WithReplayBase { replay_base, log } => {
            v1::probe_response::Result::WithReplayBase(v1::ProbeWithReplayBase {
                replay_base: Some(log_point_to_proto(*replay_base)),
                log: Some(probe_log_to_proto(log)?),
            })
        }
        ProbeResponse::Fenced { promised_epoch } => {
            v1::probe_response::Result::Fenced(v1::PeerFenced {
                promised_epoch: promised_epoch.0,
            })
        }
    };
    let proto = v1::ProbeResponse {
        result: Some(result),
    };
    validate_probe_response(&proto)?;
    Ok(proto)
}

/// Validates and converts a protobuf [`v1::ProbeResponse`] into a domain [`ProbeResponse`].
pub fn probe_response_from_proto(resp: v1::ProbeResponse) -> Result<ProbeResponse, ProtoError> {
    validate_probe_response(&resp)?;
    match resp.result {
        None => Err(ProtoError::MissingField { field: "result" }),
        Some(v1::probe_response::Result::Fenced(f)) => Ok(ProbeResponse::Fenced {
            promised_epoch: Epoch(f.promised_epoch),
        }),
        Some(v1::probe_response::Result::Ok(ok)) => {
            Ok(ProbeResponse::Ok(probe_log_from_proto(ok)?))
        }
        Some(v1::probe_response::Result::WithReplayBase(reply)) => {
            let log = reply.log.ok_or(ProtoError::MissingField { field: "log" })?;
            Ok(ProbeResponse::WithReplayBase {
                replay_base: log_point_from_proto(reply.replay_base, "replay_base")?,
                log: probe_log_from_proto(log)?,
            })
        }
    }
}

fn probe_log_to_proto(log: &ProbeLog) -> Result<v1::ProbeOk, ProtoError> {
    Ok(v1::ProbeOk {
        promised_epoch: log.promised_epoch.0,
        last_point: Some(log_point_to_proto(log.last_point)),
        commit_index: log.commit_index.0,
        min_witness_point: Some(log_point_to_proto(log.min_witness_point)),
        entries: log
            .entries
            .iter()
            .map(log_entry_to_proto)
            .collect::<Result<_, _>>()?,
    })
}

fn probe_log_from_proto(log: v1::ProbeOk) -> Result<ProbeLog, ProtoError> {
    Ok(ProbeLog {
        promised_epoch: Epoch(log.promised_epoch),
        last_point: log_point_from_proto(log.last_point, "ok.last_point")?,
        commit_index: LogPosition(log.commit_index),
        min_witness_point: log_point_from_proto(log.min_witness_point, "ok.min_witness_point")?,
        entries: log
            .entries
            .into_iter()
            .map(log_entry_from_proto)
            .collect::<Result<_, _>>()?,
    })
}

/// Converts and validates a domain [`ReadIndexRequest`] into a protobuf [`v1::ReadIndexRequest`].
pub fn read_index_request_to_proto(
    req: &ReadIndexRequest,
) -> Result<v1::ReadIndexRequest, ProtoError> {
    let proto = v1::ReadIndexRequest {
        partition_id: req.partition_id.clone(),
        epoch: req.epoch.0,
        read_index: req.read_index.0,
    };
    validate_read_index_request(&proto)?;
    Ok(proto)
}

/// Validates and converts a protobuf [`v1::ReadIndexRequest`] into a domain [`ReadIndexRequest`].
pub fn read_index_request_from_proto(
    req: v1::ReadIndexRequest,
) -> Result<ReadIndexRequest, ProtoError> {
    validate_read_index_request(&req)?;
    Ok(ReadIndexRequest {
        partition_id: req.partition_id,
        epoch: Epoch(req.epoch),
        read_index: LogPosition(req.read_index),
    })
}

/// Converts and validates a domain [`ReadIndexResponse`] into a protobuf [`v1::ReadIndexResponse`].
pub fn read_index_response_to_proto(
    resp: &ReadIndexResponse,
) -> Result<v1::ReadIndexResponse, ProtoError> {
    let result = match resp {
        ReadIndexResponse::Confirmed { promised_epoch } => {
            v1::read_index_response::Result::Confirmed(v1::ReadIndexConfirmed {
                promised_epoch: promised_epoch.0,
            })
        }
        ReadIndexResponse::Fenced { promised_epoch } => {
            v1::read_index_response::Result::Fenced(v1::PeerFenced {
                promised_epoch: promised_epoch.0,
            })
        }
    };
    let proto = v1::ReadIndexResponse {
        result: Some(result),
    };
    validate_read_index_response(&proto)?;
    Ok(proto)
}

/// Validates and converts a protobuf [`v1::ReadIndexResponse`] into a domain [`ReadIndexResponse`].
pub fn read_index_response_from_proto(
    resp: v1::ReadIndexResponse,
) -> Result<ReadIndexResponse, ProtoError> {
    validate_read_index_response(&resp)?;
    match resp.result {
        None => Err(ProtoError::MissingField { field: "result" }),
        Some(v1::read_index_response::Result::Confirmed(c)) => Ok(ReadIndexResponse::Confirmed {
            promised_epoch: Epoch(c.promised_epoch),
        }),
        Some(v1::read_index_response::Result::Fenced(f)) => Ok(ReadIndexResponse::Fenced {
            promised_epoch: Epoch(f.promised_epoch),
        }),
    }
}

#[cfg(test)]
#[path = "peer_bridge_tests.rs"]
mod tests;
