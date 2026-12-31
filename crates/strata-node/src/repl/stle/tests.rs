use super::*;

fn raw_frame(version: u8, kind: StleKind, flags: u16, wire_payload: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(STLE_HEADER_LEN + wire_payload.len() + STLE_TRAILER_LEN);
    buf.put_slice(&STLE_MAGIC);
    buf.put_u8(version);
    buf.put_u8(kind as u8);
    buf.put_u16_le(flags);
    buf.put_u64_le(7);
    buf.put_u64_le(1);
    buf.put_u64_le(1);
    buf.put_u64_le(100);
    buf.put_u64_le(0);
    buf.put_u32_le(u32::try_from(wire_payload.len()).expect("len"));
    let hdr_crc = crc32c(&buf[..52]);
    buf.put_u32_le(hdr_crc);
    buf.put_slice(wire_payload);
    buf.put_u32_le(crc32c(wire_payload));
    buf.freeze()
}

#[test]
fn crc32c_matches_rfc3720_test_vector() {
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
}

#[test]
fn stle_roundtrips_zero_copy_and_detects_corruption() {
    let entry = LogEntry {
        position: LogPosition(7),
        epoch: Epoch(3),
        payload: Bytes::from_static(br#"{"sku":"wh1000xm5"}"#),
    };
    let raw = stle_from_log_entry(42, StleKind::Write, Epoch(2), 1_700_000_000_123, &entry)
        .expect("encode stle");
    assert_eq!(
        raw.len(),
        STLE_HEADER_LEN + entry.payload.len() + STLE_TRAILER_LEN
    );

    let (hdr, decoded) = stle_to_log_entry(&raw).expect("decode stle");
    assert_eq!(hdr.partition_id, 42);
    assert_eq!(hdr.kind, StleKind::Write);
    assert_eq!(hdr.prev_epoch, Epoch(2));
    assert_eq!(hdr.hlc_us, 1_700_000_000_123);
    assert_eq!(decoded, entry);

    let mut bad_hdr = raw.to_vec();
    bad_hdr[10] ^= 0x01;
    assert!(matches!(
        decode_stle(&Bytes::from(bad_hdr)),
        Err(ReplError::Codec(_))
    ));

    let mut bad_payload = raw.to_vec();
    bad_payload[STLE_HEADER_LEN] ^= 0x80;
    assert!(matches!(
        decode_stle(&Bytes::from(bad_payload)),
        Err(ReplError::Codec(_))
    ));
}

#[test]
fn stle_zstd_roundtrips_and_rejects_invalid_trailing_and_bomb_payloads() {
    let large_payload = Bytes::from(
        r#"{"category":"electronics","brand":"strata","desc":"repeated payload text"}"#.repeat(64),
    );
    let zstd_hdr = StleHeader {
        version: STLE_VERSION_V1,
        kind: StleKind::Write,
        flags: STLE_FLAG_ZSTD,
        partition_id: 7,
        epoch: Epoch(1),
        position: LogPosition(1),
        hlc_us: 100,
        prev_epoch: Epoch(0),
    };
    let encoded = encode_stle(&zstd_hdr, &large_payload).expect("encode zstd");
    assert!(
        encoded.len() < large_payload.len(),
        "zstd frame ({}) should shrink repetitive payload ({})",
        encoded.len(),
        large_payload.len()
    );
    let decoded = decode_stle(&encoded).expect("decode zstd");
    assert_eq!(decoded.header, zstd_hdr);
    assert_eq!(decoded.payload, large_payload);

    // Journal v3 frame combining STLE_FLAG_ZSTD | STLE_FLAG_STAGED_A5 round-trips and validates.
    let barrier_rec = LogRecord::Barrier { epoch: Epoch(1) };
    let v3_hdr = StleHeader {
        version: STLE_VERSION_JOURNAL,
        kind: StleKind::Barrier,
        flags: STLE_FLAG_ZSTD | STLE_FLAG_STAGED_A5,
        partition_id: 9,
        epoch: Epoch(1),
        position: LogPosition(1),
        hlc_us: 0,
        prev_epoch: Epoch(0),
    };
    let v3_payload = barrier_rec.encode().expect("encode barrier");
    let v3_raw = encode_stle(&v3_hdr, &v3_payload).expect("encode v3 zstd");
    let v3_dec = decode_stle(&v3_raw).expect("decode v3 zstd");
    assert_eq!(v3_dec.payload, v3_payload);

    // Invalid zstd payload with valid CRC32C fails closed.
    let bogus = raw_frame(
        STLE_VERSION_V1,
        StleKind::Write,
        STLE_FLAG_ZSTD,
        b"not-zstd",
    );
    assert!(matches!(decode_stle(&bogus), Err(ReplError::Codec(_))));

    // Trailing garbage appended after a valid zstd frame fails closed.
    let mut with_trailing = zstd::bulk::compress(b"hello", 3).expect("compress");
    with_trailing.extend_from_slice(b"junk");
    let trailing_raw = raw_frame(
        STLE_VERSION_V1,
        StleKind::Write,
        STLE_FLAG_ZSTD,
        &with_trailing,
    );
    assert!(matches!(
        decode_stle(&trailing_raw),
        Err(ReplError::Codec(_))
    ));

    // Decompressed size > MAX_LOG_RECORD_BYTES (zip-bomb) fails closed.
    let bomb_plain = vec![b'A'; MAX_LOG_RECORD_BYTES + 1024];
    let bomb_compressed = zstd::bulk::compress(&bomb_plain, 3).expect("compress bomb");
    assert!(bomb_compressed.len() < 4096);
    let bomb_raw = raw_frame(
        STLE_VERSION_V1,
        StleKind::Write,
        STLE_FLAG_ZSTD,
        &bomb_compressed,
    );
    assert!(matches!(decode_stle(&bomb_raw), Err(ReplError::Codec(_))));
}

#[test]
fn stle_fails_closed_on_unknown_and_mismatched_version_flags() {
    let base = StleHeader {
        version: STLE_VERSION_V1,
        kind: StleKind::Write,
        flags: 0x0004,
        partition_id: 7,
        epoch: Epoch(1),
        position: LogPosition(1),
        hlc_us: 100,
        prev_epoch: Epoch(0),
    };
    assert!(matches!(
        encode_stle(&base, b"payload"),
        Err(ReplError::Codec(_))
    ));
    let staged_v1 = StleHeader {
        flags: STLE_FLAG_STAGED_A5,
        ..base
    };
    assert!(matches!(
        encode_stle(&staged_v1, b"payload"),
        Err(ReplError::Codec(_))
    ));
}
