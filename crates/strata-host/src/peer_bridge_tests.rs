use strata_node::repl::{
    MAX_LOG_RECORD_BYTES, STLE_FLAG_ZSTD, STLE_VERSION_V1, StleHeader, encode_stle,
};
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
    assert!(proto_single.entries[0].payload.is_empty());
    assert!(!proto_single.entries[0].stle_frame.is_empty());
    let wire_single = encode_bounded(&proto_single, "append_request", MAX_PEER_MESSAGE_BYTES)
        .expect("8 MiB STLE AppendRequest must fit inside 16 MiB gRPC limit");
    assert!(wire_single.len() < 9 * 1024 * 1024);
    assert_eq!(
        append_request_from_proto(proto_single).expect("8 MiB roundtrip"),
        single_req
    );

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
fn append_request_from_proto_rejects_multi_entry_zstd_decompression_bomb() {
    // Four highly compressible 5 MiB STLE frames fit in < 10 KiB on the wire,
    // but expand to 20 MiB > MAX_PEER_MESSAGE_BYTES (16 MiB).
    let five_mib_payload = vec![b'Z'; 5 * 1024 * 1024];
    let entries: Vec<v1::LogEntry> = (1..=4_u64)
        .map(|pos| {
            let stle_frame = encode_stle(
                &StleHeader {
                    version: STLE_VERSION_V1,
                    kind: StleKind::Write,
                    flags: STLE_FLAG_ZSTD,
                    partition_id: 0,
                    epoch: Epoch(1),
                    position: LogPosition(pos),
                    hlc_us: 0,
                    prev_epoch: Epoch(0),
                },
                &five_mib_payload,
            )
            .expect("encode zstd stle");
            v1::LogEntry {
                position: pos,
                epoch: 1,
                payload: Bytes::new(),
                stle_frame,
            }
        })
        .collect();
    let req = v1::AppendRequest {
        partition_id: "p0".to_owned(),
        epoch: 1,
        prev: Some(log_point_to_proto(LogPoint::default())),
        entries,
        leader_commit: 0,
        catchup_target: None,
    };
    assert!(matches!(
        append_request_from_proto(req),
        Err(ProtoError::PayloadTooLarge {
            field: "entries",
            ..
        })
    ));
}

#[test]
fn append_request_from_proto_handles_legacy_dual_mismatch_and_empty_stle_payload() {
    let entry = make_data_entry(1, 1, 16);
    let valid_frame =
        stle_from_log_entry(0, StleKind::Write, Epoch(0), 0, &entry).expect("valid stle frame");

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
    assert_eq!(
        append_request_from_proto(legacy)
            .expect("legacy decodes")
            .entries,
        vec![entry.clone()]
    );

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
