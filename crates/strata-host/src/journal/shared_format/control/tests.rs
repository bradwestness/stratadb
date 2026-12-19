use super::*;

fn record(kind: ControlKind) -> ControlRecord {
    ControlRecord {
        kind,
        partition_id: 0x0807_0605_0403_0201,
        epoch: Epoch(3),
        point: LogPoint {
            position: LogPosition(42),
            epoch: Epoch(2),
        },
    }
}

#[test]
fn control_records_have_the_exact_little_endian_layout() {
    for (kind, tag) in [(ControlKind::Reset, 1), (ControlKind::Truncate, 2)] {
        let control = record(kind);
        let raw = control.encode().unwrap();
        assert_eq!(&raw[0..8], &[b'S', b'T', b'J', b'C', 1, tag, 0, 0]);
        assert_eq!(&raw[8..16], &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(&raw[16..24], &[3, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&raw[24..32], &[42, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&raw[32..44], &[2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&raw[44..], &crc32c(&raw[..44]).to_le_bytes());
        assert_eq!(ControlRecord::decode(&raw).unwrap(), control);
    }
}

#[test]
fn control_decoder_rejects_byte_damage_and_noncanonical_records() {
    let raw = record(ControlKind::Reset).encode().unwrap();
    for offset in 0..raw.len() {
        let mut damaged = raw;
        damaged[offset] ^= 1;
        assert!(ControlRecord::decode(&damaged).is_err(), "byte {offset}");
    }
    for (offset, value) in [(4, 9), (5, 0), (6, 1), (40, 1), (32, 4)] {
        let mut invalid = raw;
        invalid[offset] = value;
        let checksum = crc32c(&invalid[..CHECKSUM_OFFSET]);
        invalid[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
        assert!(ControlRecord::decode(&invalid).is_err(), "byte {offset}");
    }
    for end in 0..raw.len() {
        assert!(ControlRecord::decode(&raw[..end]).is_err());
    }
}

#[test]
fn control_records_preserve_the_empty_boundary_in_partition_zero() {
    let record = ControlRecord {
        kind: ControlKind::Reset,
        partition_id: 0,
        epoch: Epoch(0),
        point: LogPoint::default(),
    };
    let raw = record.encode().unwrap();
    assert_eq!(ControlRecord::decode(&raw).unwrap(), record);
    let invalid = ControlRecord {
        point: LogPoint {
            position: LogPosition(1),
            epoch: Epoch(0),
        },
        ..record
    };
    assert!(invalid.encode().is_err());
}
