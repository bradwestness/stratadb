use bytes::Bytes;
use strata_node::archive::{
    ArchiveError, MAX_SEGMENT_BYTES, Segment, SegmentBuilder, SegmentFence, SegmentHeader,
    SegmentRun, segment_path,
};
use strata_node::coord::RetentionClass;
use strata_node::repl::{
    STLE_HEADER_LEN, STLE_TRAILER_LEN, StleHeader, StleKind, decode_stle, encode_stle,
};
use strata_substrate::{Epoch, LogPosition};

const SEGMENT_HEADER_LEN: usize = 32;
const HEADER: SegmentHeader = SegmentHeader {
    node_epoch: 43,
    sequence: 2,
    created_at_ms: 1234,
};

fn frame(partition_id: u64, position: u64, hlc_us: u64, payload: &[u8]) -> Bytes {
    encode_stle(
        &StleHeader {
            version: 1,
            kind: StleKind::Write,
            flags: 0,
            partition_id,
            epoch: Epoch(6),
            position: LogPosition(position),
            hlc_us,
            prev_epoch: Epoch(5),
        },
        payload,
    )
    .unwrap()
}

#[test]
fn segment_and_fence_share_the_canonical_path() {
    assert_eq!(
        segment_path(7, RetentionClass::Archive, "node-a.1", 43, 2)
            .unwrap()
            .as_str(),
        "gen-7/segments/archive/node-a.1/43/000000000002.stsg"
    );
    for invalid in ["", ".", "..", "/x", "x/../y", "nöde", &"a".repeat(129)] {
        assert!(segment_path(7, RetentionClass::Hot, invalid, 43, 2).is_err());
    }
    assert!(segment_path(7, RetentionClass::Standard, "node", 43, 0).is_err());
}

#[test]
fn extended_node_ids_use_reversible_portable_path_components() {
    for (node, expected) in [
        ("Node".to_owned(), "_4e6f6465".to_owned()),
        ("-node".to_owned(), "_2d6e6f6465".to_owned()),
        (
            "a".repeat(128),
            format!("_{}/{}", "61".repeat(64), "61".repeat(64)),
        ),
    ] {
        assert_eq!(
            segment_path(7, RetentionClass::Hot, &node, 43, 2)
                .unwrap()
                .as_str(),
            format!("gen-7/segments/hot/{expected}/43/000000000002.stsg"),
        );
    }
}

#[test]
fn fence_has_stable_wire_bytes_and_rejects_corruption() {
    let fence = SegmentFence {
        fenced_node_epoch: 43,
        sequence: 2,
        fenced_by_epoch: 45,
        created_at_ms: 1234,
    };
    let expected = b"STFN\x01\0\0\0\x2b\0\0\0\0\0\0\0\x02\0\0\0\0\0\0\0\x2d\0\0\0\0\0\0\0\xd2\x04\0\0\0\0\0\0\x8d\xc4\x81\x5c";
    assert_eq!(fence.encode().unwrap().as_ref(), expected);
    assert_eq!(SegmentFence::decode(expected).unwrap(), fence);
    for n in 0..expected.len() {
        assert!(SegmentFence::decode(&expected[..n]).is_err());
        let mut bad = *expected;
        bad[n] ^= 0x80;
        assert!(SegmentFence::decode(&bad).is_err());
    }
    assert!(
        SegmentFence {
            sequence: 0,
            ..fence
        }
        .encode()
        .is_err()
    );
}

#[test]
fn empty_segment_has_stable_wire_bytes() {
    let expected = b"STSG\x01\0\0\0\x2b\0\0\0\0\0\0\0\x02\0\0\0\0\0\0\0\xd2\x04\0\0\0\0\0\0\x20\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\x94\xcb\x3c\x6eGSTZ\xde\x69\x0b\x5c\0\0\0\0";
    let raw = SegmentBuilder::new(HEADER).unwrap().finish();
    assert_eq!(raw.as_ref(), expected);
    let empty = Segment::decode(&raw).unwrap();
    assert_eq!(empty.header, HEADER);
    assert!(empty.runs().is_empty());
}

#[test]
fn segment_groups_only_adjacent_positions_from_the_same_partition_and_upload_epoch() {
    let frames = [
        frame(1, 4, 50, b"old"),
        frame(1, 5, 40, b"new"),
        frame(2, 5, 30, b"other partition"),
        frame(1, 6, 20, b"separate run"),
        frame(1, 7, 10, b"next upload epoch"),
    ];
    let mut builder = SegmentBuilder::new(HEADER).unwrap();
    for (index, bytes) in frames.iter().enumerate() {
        let epoch = if index == 4 { Epoch(8) } else { Epoch(7) };
        builder.push(epoch, bytes).unwrap();
    }
    let expected_index = builder.index().to_vec();
    let raw = builder.finish();
    let segment = Segment::decode(&raw).unwrap();
    assert_eq!(segment.header, HEADER);
    assert_eq!(segment.runs().len(), 4);
    let actual_index: Vec<_> = segment.runs().iter().map(|r| *r.index()).collect();
    assert_eq!(actual_index, expected_index);
    let first = actual_index[0];
    assert_eq!(first.upload_epoch, Epoch(7));
    assert_eq!((first.first_pos.0, first.last_pos.0), (4, 5));
    assert_eq!((first.min_hlc_us, first.max_hlc_us), (40, 50));
    assert_eq!(first.byte_offset, 32);
    assert_eq!(first.byte_len, (frames[0].len() + frames[1].len()) as u64);
    assert_eq!(
        segment
            .runs()
            .iter()
            .flat_map(SegmentRun::frames)
            .collect::<Vec<_>>(),
        frames
    );
    assert_eq!(
        segment.runs()[0].frames().next().unwrap().as_ptr(),
        raw[32..].as_ptr()
    );
}

#[test]
fn segment_rejects_torn_and_corrupt_bytes() {
    let mut builder = SegmentBuilder::new(HEADER).unwrap();
    builder
        .push(Epoch(7), &frame(1, 1, 63, b"payload"))
        .unwrap();
    let raw = builder.finish();
    for n in 0..raw.len() {
        assert!(
            Segment::decode(&raw.slice(..n)).is_err(),
            "truncated at {n}"
        );
        let mut bad = raw.to_vec();
        bad[n] ^= 0x80;
        assert!(
            Segment::decode(&Bytes::from(bad)).is_err(),
            "corrupt at {n}"
        );
    }
}

#[test]
fn segment_rejects_stale_payload_with_valid_frame_checksum() {
    const BLOCK_LEN: usize = 512;
    const PREFIX_PAYLOAD_LEN: usize =
        BLOCK_LEN - SEGMENT_HEADER_LEN - 2 * STLE_HEADER_LEN - STLE_TRAILER_LEN;
    let prefix = frame(1, 1, 62, &[0; PREFIX_PAYLOAD_LEN]);
    let old = [0x5a; BLOCK_LEN - STLE_TRAILER_LEN];
    let new = [0xa5; BLOCK_LEN - STLE_TRAILER_LEN];
    let stale = frame(1, 2, 63, &old);
    let current = frame(1, 2, 63, &new);
    let mut builder = SegmentBuilder::new(HEADER).unwrap();
    builder.push(Epoch(7), &prefix).unwrap();
    builder.push(Epoch(7), &current).unwrap();
    let raw = builder.finish();
    Segment::decode(&raw).unwrap();

    let mut corrupt = raw.to_vec();
    corrupt[BLOCK_LEN..2 * BLOCK_LEN].copy_from_slice(&stale[STLE_HEADER_LEN..]);
    let corrupt = Bytes::from(corrupt);
    let frame_start = SEGMENT_HEADER_LEN + prefix.len();
    let decoded = decode_stle(&corrupt.slice(frame_start..2 * BLOCK_LEN)).unwrap();
    assert_eq!(decoded.payload.as_ref(), &old);
    assert!(matches!(
        Segment::decode(&corrupt).unwrap_err(),
        ArchiveError::Format("STSG segment checksum mismatch")
    ));
}

#[test]
fn segment_rejects_swapped_payloads_with_valid_frame_checksums() {
    let first = frame(1, 1, 62, b"before");
    let second = frame(1, 2, 63, b"second");
    let mut builder = SegmentBuilder::new(HEADER).unwrap();
    builder.push(Epoch(7), &first).unwrap();
    builder.push(Epoch(7), &second).unwrap();
    let raw = builder.finish();
    Segment::decode(&raw).unwrap();

    let second_start = SEGMENT_HEADER_LEN + first.len();
    let body_end = second_start + second.len();
    let mut corrupt = raw.to_vec();
    corrupt[SEGMENT_HEADER_LEN + STLE_HEADER_LEN..second_start]
        .copy_from_slice(&second[STLE_HEADER_LEN..]);
    corrupt[second_start + STLE_HEADER_LEN..body_end].copy_from_slice(&first[STLE_HEADER_LEN..]);
    let corrupt = Bytes::from(corrupt);
    let decoded_first = decode_stle(&corrupt.slice(SEGMENT_HEADER_LEN..second_start)).unwrap();
    let decoded_second = decode_stle(&corrupt.slice(second_start..body_end)).unwrap();
    assert_eq!(decoded_first.payload.as_ref(), b"second");
    assert_eq!(decoded_second.payload.as_ref(), b"before");
    assert!(matches!(
        Segment::decode(&corrupt).unwrap_err(),
        ArchiveError::Format("STSG segment checksum mismatch")
    ));
}

#[test]
fn segment_validates_index_and_embedded_frame_even_with_valid_outer_checksums() {
    let bytes = frame(1, 1, 63, b"payload");
    let mut builder = SegmentBuilder::new(HEADER).unwrap();
    builder.push(Epoch(7), &bytes).unwrap();
    let raw = builder.finish();
    let index_start = SEGMENT_HEADER_LEN + bytes.len();
    let total_crc_offset = raw.len() - 8;
    for offset in [
        SEGMENT_HEADER_LEN + STLE_HEADER_LEN,
        index_start,
        index_start + 32,
        index_start + 40,
    ] {
        let mut corrupt = raw.to_vec();
        corrupt[offset] ^= 0x01;
        let crc = reference_crc32(&corrupt[..total_crc_offset]);
        corrupt[total_crc_offset..total_crc_offset + 4].copy_from_slice(&crc.to_le_bytes());
        let error = Segment::decode(&Bytes::from(corrupt)).unwrap_err();
        assert!(
            matches!(
                error,
                ArchiveError::Frame(_)
                    | ArchiveError::Format(
                        "STSG index disagrees with frames"
                            | "STSG run begins outside expected offset"
                            | "truncated STSG frame body"
                    )
            ),
            "offset {offset}: {error}"
        );
    }
}

// Bitwise IEEE CRC-32 reference for rebuilding the checksum of malformed fixtures.
fn reference_crc32(raw: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in raw {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 * (crc & 1));
        }
    }
    !crc
}

#[test]
fn segment_limit_includes_framing_and_a_failed_push_preserves_state() {
    let mut builder = SegmentBuilder::new(HEADER).unwrap();
    let large = frame(1, 1, 1, &vec![0; 8 * 1024 * 1024]);
    let medium = frame(1, 2, 2, &vec![0; 8 * 1024 * 1024 - 248]);
    let small = frame(1, 3, 3, b"");
    builder.push(Epoch(7), &large).unwrap();
    builder.push(Epoch(7), &medium).unwrap();
    assert!(matches!(
        builder.push(Epoch(7), &small),
        Err(ArchiveError::SegmentFull)
    ));
    assert!(builder.push(Epoch(5), &small).is_err());
    assert_eq!(builder.index()[0].last_pos, LogPosition(2));
    let raw = builder.finish();
    assert_eq!(raw.len(), MAX_SEGMENT_BYTES);
    assert_eq!(Segment::decode(&raw).unwrap().runs()[0].frames().count(), 2);
}
