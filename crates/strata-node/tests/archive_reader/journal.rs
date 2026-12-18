use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind};
use strata_node::repl::{LogRecord, STLE_VERSION_JOURNAL, STLE_VERSION_V1, crc32c};

use super::*;

#[tokio::test]
async fn rejects_invalid_journal_records_and_retries_the_same_slot() {
    let store = MemoryObjectStore::default();
    create_head(&store, &head()).await.unwrap();
    let mut reader = reader(&store).await;

    let barrier = LogRecord::Barrier { epoch: Epoch(1) }.encode().unwrap();
    let wrong_epoch = LogRecord::Barrier { epoch: Epoch(2) }.encode().unwrap();
    let write = LogRecord::Data {
        payload: DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: 20,
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: vec![CommittedMutation::NoopDelete {
                key: Bytes::from_static(b"key"),
            }],
        }
        .encode()
        .unwrap(),
    }
    .encode()
    .unwrap();
    let truncated = write.slice(..write.len() - 1);

    let cases = [
        (
            "barrier epoch",
            &wrong_epoch,
            0,
            StleKind::Write,
            20,
            &write,
        ),
        (
            "truncated write",
            &barrier,
            0,
            StleKind::Write,
            20,
            &truncated,
        ),
        ("write kind", &barrier, 0, StleKind::Noop, 20, &write),
        ("write HLC", &barrier, 0, StleKind::Write, 21, &write),
        ("barrier HLC", &barrier, 1, StleKind::Write, 20, &write),
    ];
    for (case, barrier, barrier_hlc, write_kind, write_hlc, write) in cases {
        let first = legacy_frame(StleKind::Barrier, 1, barrier_hlc, barrier);
        let second = legacy_frame(write_kind, 2, write_hlc, write);
        put(&store, 1, journal_segment(first, second)).await;
        assert!(
            matches!(
                reader.next().await,
                Err(ArchiveReadError::Format(ArchiveError::Frame(_)))
            ),
            "accepted {case}"
        );
        store.delete(&slot(1)).await.unwrap();
        assert!(matches!(
            reader.next().await.unwrap(),
            ArchiveStep::Gap { sequence: 1 }
        ));
    }

    let first = legacy_frame(StleKind::Barrier, 1, 0, &barrier);
    let second = legacy_frame(StleKind::Write, 2, 20, &write);
    put(&store, 1, journal_segment(first, second)).await;
    let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
        panic!("expected corrected segment at sequence 1");
    };
    assert_eq!(result.header.sequence, 1);
    let [run] = result.runs() else {
        panic!("expected one trusted journal run");
    };
    assert_eq!(run.index().last_pos, LogPosition(2));
    assert!(matches!(
        reader.next().await.unwrap(),
        ArchiveStep::Gap { sequence: 2 }
    ));
}

fn legacy_frame(kind: StleKind, position: u64, hlc_us: u64, payload: &[u8]) -> Bytes {
    encode_stle(
        &StleHeader {
            version: STLE_VERSION_V1,
            kind,
            flags: 0,
            partition_id: 1,
            epoch: Epoch(1),
            position: LogPosition(position),
            hlc_us,
            prev_epoch: Epoch(position - 1),
        },
        payload,
    )
    .unwrap()
}

// Build the index using opaque v1 payloads, then replace the frame versions
// and checksums to model a stored segment from a writer without v3 validation.
fn journal_segment(first: Bytes, second: Bytes) -> Bytes {
    const SEGMENT_HEADER_LEN: usize = 32;
    let second_start = SEGMENT_HEADER_LEN + first.len();
    let mut raw = segment(1, NODE_EPOCH, &[(Epoch(1), first), (Epoch(1), second)]).to_vec();
    for start in [SEGMENT_HEADER_LEN, second_start] {
        raw[start + 4] = STLE_VERSION_JOURNAL;
        let crc = crc32c(&raw[start..start + 52]);
        raw[start + 52..start + 56].copy_from_slice(&crc.to_le_bytes());
    }
    let crc_start = raw.len() - 8;
    let crc = raw[..crc_start].iter().fold(u32::MAX, |crc, &byte| {
        (0..8).fold(crc ^ u32::from(byte), |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 * (crc & 1))
        })
    });
    raw[crc_start..crc_start + 4].copy_from_slice(&(!crc).to_le_bytes());
    raw.into()
}
