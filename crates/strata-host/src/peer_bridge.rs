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
    log_entry_from_proto, log_entry_to_proto, log_point_from_proto, log_point_to_proto,
    validate_append_request, validate_append_response, validate_probe_request,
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
    for proto_entry in req.entries {
        if proto_entry.stle_frame.is_empty() {
            entries.push(log_entry_from_proto(proto_entry)?);
        } else {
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
            entries.push(stle_entry);
        }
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
mod tests {
    use strata_node::repl::{MAX_LOG_RECORD_BYTES, STLE_VERSION_V1, StleHeader, encode_stle};
    use strata_proto::peer_codec::{MAX_PEER_MESSAGE_BYTES, encode_bounded};
    use strata_substrate::{LogEntry, LogPoint};

    use super::*;

    fn make_data_entry(position: u64, epoch: u64, raw_len: usize) -> LogEntry {
        let payload = LogRecord::Data {
            payload: Bytes::from(vec![b'a'; raw_len]),
        }
        .encode()
        .expect("encode log record");
        LogEntry {
            position: LogPosition(position),
            epoch: Epoch(epoch),
            payload,
        }
    }

    #[test]
    fn append_request_single_8mib_and_dual_5mib_entries_fit_within_16mib_wire_limit() {
        // 1. Single MAX_LOG_RECORD_BYTES (8 MiB) entry must not double-serialize > 16 MiB.
        let max_entry = make_data_entry(1, 1, MAX_LOG_RECORD_BYTES - 1);
        let single_req = AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: Epoch(1),
            prev: LogPoint::default(),
            entries: vec![max_entry],
            leader_commit: LogPosition(0),
            catchup_target: None,
        };
        let proto_single = append_request_to_proto(&single_req).expect("8 MiB to proto");
        assert!(
            proto_single.entries[0].payload.is_empty(),
            "STLE-framed AppendRequest must omit duplicate raw payload bytes"
        );
        assert!(!proto_single.entries[0].stle_frame.is_empty());
        let wire_single = encode_bounded(&proto_single, "append_request", MAX_PEER_MESSAGE_BYTES)
            .expect("8 MiB STLE AppendRequest must fit inside 16 MiB gRPC limit");
        assert!(wire_single.len() < 9 * 1024 * 1024);
        assert_eq!(
            append_request_from_proto(proto_single).expect("8 MiB roundtrip"),
            single_req
        );

        // 2. Two 5 MiB entries (packed together by collect_bounded_range under 16 MiB base64 budget)
        //    must stay well under the 16 MiB gRPC message limit (~10 MiB instead of >20 MiB).
        let five_mib = 5 * 1024 * 1024;
        let dual_req = AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: Epoch(2),
            prev: LogPoint::default(),
            entries: vec![
                make_data_entry(1, 2, five_mib),
                make_data_entry(2, 2, five_mib),
            ],
            leader_commit: LogPosition(0),
            catchup_target: None,
        };
        let proto_dual = append_request_to_proto(&dual_req).expect("2x5 MiB to proto");
        let wire_dual = encode_bounded(&proto_dual, "append_request", MAX_PEER_MESSAGE_BYTES)
            .expect("2x5 MiB STLE AppendRequest must fit inside 16 MiB gRPC limit");
        assert!(wire_dual.len() < 11 * 1024 * 1024);
        assert_eq!(
            append_request_from_proto(proto_dual).expect("2x5 MiB roundtrip"),
            dual_req
        );
    }

    #[test]
    fn append_request_from_proto_handles_legacy_dual_mismatch_and_empty_stle_payload() {
        let entry = make_data_entry(1, 1, 16);
        let valid_frame =
            stle_from_log_entry(0, StleKind::Write, Epoch(0), 0, &entry).expect("valid stle frame");

        // Legacy payload-only entry (empty stle_frame) still decodes.
        let legacy = v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(log_point_to_proto(LogPoint::default())),
            entries: vec![v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: entry.payload.clone(),
                stle_frame: Bytes::new(),
            }],
            leader_commit: 0,
            catchup_target: None,
        };
        let decoded_legacy = append_request_from_proto(legacy).expect("legacy decodes");
        assert_eq!(decoded_legacy.entries, vec![entry.clone()]);

        // Dual-populated entry with matching payload + stle_frame decodes.
        let dual_ok = v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(log_point_to_proto(LogPoint::default())),
            entries: vec![v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: entry.payload.clone(),
                stle_frame: valid_frame.clone(),
            }],
            leader_commit: 0,
            catchup_target: None,
        };
        assert_eq!(
            append_request_from_proto(dual_ok)
                .expect("dual decodes")
                .entries,
            vec![entry]
        );

        // Dual-populated entry with mismatched payload vs stle_frame is rejected.
        let dual_mismatch = v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(log_point_to_proto(LogPoint::default())),
            entries: vec![v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: Bytes::from_static(b"\x02different"),
                stle_frame: valid_frame,
            }],
            leader_commit: 0,
            catchup_target: None,
        };
        assert!(matches!(
            append_request_from_proto(dual_mismatch),
            Err(ProtoError::InvalidField {
                field: "entries.stle_frame",
                ..
            })
        ));

        // STLE-only entry carrying a 0-byte payload is rejected.
        let empty_stle = encode_stle(
            &StleHeader {
                version: STLE_VERSION_V1,
                kind: StleKind::Write,
                flags: 0,
                partition_id: 0,
                epoch: Epoch(1),
                position: LogPosition(1),
                hlc_us: 0,
                prev_epoch: Epoch(0),
            },
            &[],
        )
        .expect("encode empty-payload stle");
        let empty_stle_req = v1::AppendRequest {
            partition_id: "p0".to_owned(),
            epoch: 1,
            prev: Some(log_point_to_proto(LogPoint::default())),
            entries: vec![v1::LogEntry {
                position: 1,
                epoch: 1,
                payload: Bytes::new(),
                stle_frame: empty_stle,
            }],
            leader_commit: 0,
            catchup_target: None,
        };
        assert!(matches!(
            append_request_from_proto(empty_stle_req),
            Err(ProtoError::InvalidField {
                field: "entries.stle_frame",
                ..
            })
        ));
    }
}
