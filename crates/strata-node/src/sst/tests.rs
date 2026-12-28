use std::ops::Range;
use std::sync::{Arc, Weak};

use bytes::Bytes;
use rand::{RngCore, SeedableRng, rngs::SmallRng};
use strata_keys::MAX_ENCODED_KEY_BYTES;
use strata_substrate::{Epoch, LogPosition};

use crate::doc::{DocumentExpiry, DocumentVersion, MAX_DOCUMENT_BYTES};

use super::footer::{FOOTER_BYTES, Footer, VERSION_V2};
use super::{
    MAX_SST_BYTES, SST_BLOCK_TARGET, SstBuilder, SstError, SstReader, SstRecord, block, wire,
};

const FOOTER_INDEX_CHECKSUM_OFFSET: usize = 20;
const FOOTER_FILTER_CHECKSUM_OFFSET: usize = 36;

fn record(key: &'static [u8], value: Option<Bytes>) -> SstRecord {
    SstRecord {
        key: Bytes::from_static(key),
        version: DocumentVersion {
            epoch: Epoch(u64::MAX),
            position: LogPosition(u64::MAX - 1),
        },
        updated_at_micros: -123,
        value,
        expiry: DocumentExpiry::default(),
    }
}

fn table(records: &[SstRecord]) -> Bytes {
    let mut builder = SstBuilder::new();
    for record in records {
        builder.add(record).unwrap();
    }
    builder.finish().unwrap()
}

fn table_v1(records: &[SstRecord]) -> Bytes {
    let mut builder = SstBuilder::new_v1();
    for record in records {
        builder.add(record).unwrap();
    }
    builder.finish().unwrap()
}

#[test]
fn round_trip_preserves_full_versions_tombstones_and_maximum_documents() {
    let records = [
        record(b"\0", Some(Bytes::from(vec![b'x'; SST_BLOCK_TARGET - 32]))),
        record(b"a", None),
        record(b"b", Some(Bytes::from(vec![b'y'; MAX_DOCUMENT_BYTES]))),
        record(b"\xff", Some(Bytes::from_static(b"{}"))),
    ];
    let reader = SstReader::open(table(&records)).unwrap();
    assert_eq!(reader.record_count(), records.len());
    assert_eq!(reader.block_count(), 4);
    for (index, expected) in records.into_iter().enumerate() {
        let key = expected.key.as_ref();
        assert_eq!(reader.block_keys(index), Some(key..=key));
        assert_eq!(reader.get(key).unwrap().as_ref(), Some(&expected));
        assert_eq!(reader.read_block(index).unwrap().unwrap(), [expected]);
    }
    assert_eq!(reader.get(b"aa").unwrap(), None);
    assert_eq!(reader.read_block(4).unwrap(), None);
}

#[test]
fn point_reads_cover_shared_block_boundaries_and_full_binary_keys() {
    let records = [
        record(b"a\0", Some(Bytes::from_static(b"{}"))),
        record(b"a\xff", None),
        record(b"b", Some(Bytes::from_static(b"{\"x\":1}"))),
    ];
    let reader = SstReader::open(table(&records)).unwrap();
    assert_eq!(reader.block_count(), 1);
    assert_eq!(reader.read_block(0).unwrap().unwrap(), records);
    assert_eq!(reader.block_keys(0).unwrap().start(), &b"a\0".as_slice());
    assert_eq!(reader.block_keys(0).unwrap().end(), &b"b".as_slice());
    for expected in &records {
        assert_eq!(reader.get(&expected.key).unwrap().as_ref(), Some(expected));
    }
    assert_eq!(reader.get(b"a\x01").unwrap(), None);
}

#[test]
fn v1_wire_record_contains_both_parts_of_the_version() {
    let original = SstRecord {
        key: Bytes::from_static(b"k"),
        version: DocumentVersion {
            position: LogPosition(42),
            epoch: Epoch(3),
        },
        updated_at_micros: -2,
        value: Some(Bytes::from_static(b"{}")),
        expiry: DocumentExpiry::default(),
    };
    let table = table_v1(std::slice::from_ref(&original));
    let reader = SstReader::open(table.clone()).unwrap();
    assert_eq!(reader.format_version(), 1);
    assert_eq!(reader.get(b"k").unwrap(), Some(original));
    let footer = Footer::read(&table).unwrap();
    let compressed =
        wire::checked_section(table.slice(..footer.index.range.start), "data block", None).unwrap();
    let filter = wire::checked_section(table.slice(footer.filter.range), "filter", None).unwrap();
    assert_eq!(filter.as_ref(), &[0x6d, 0x03]);
    let record = zstd::bulk::decompress(&compressed, 34).unwrap();
    assert_eq!(
        record,
        [
            1, 0, b'k', // key length and key
            42, 0, 0, 0, 0, 0, 0, 0, // position
            3, 0, 0, 0, 0, 0, 0, 0, // epoch
            254, 255, 255, 255, 255, 255, 255, 255, // signed timestamp
            0,   // flags
            2, 0, 0, 0, b'{', b'}', // value length and value
        ]
    );
    assert_eq!(
        &table[table.len() - FOOTER_BYTES..][..8],
        b"STST\x01\x00\x00\x00"
    );
}

#[test]
fn v1_wire_metadata_records_expected_section_checksums() {
    let table = table_v1(&[record(b"k", None)]);
    let footer_bytes = &table[table.len() - 48..];
    let footer = Footer::read(&table).unwrap();
    let index = &table[footer.index.range];
    let filter = &table[footer.filter.range];
    let data = &table[..table.len() - 48 - filter.len() - index.len()];

    assert_eq!(index.len(), 38);
    assert_eq!(&index[30..34], &data[data.len() - 4..]);
    assert_eq!(
        &footer_bytes[FOOTER_INDEX_CHECKSUM_OFFSET..24],
        &index[index.len() - 4..]
    );
    assert_eq!(
        &footer_bytes[FOOTER_FILTER_CHECKSUM_OFFSET..40],
        &filter[filter.len() - 4..]
    );
    assert_eq!(&footer_bytes[40..44], &[0; 4]);
    assert_eq!(
        &footer_bytes[44..48],
        &crate::repl::crc32c(&footer_bytes[..44]).to_le_bytes()
    );
}

#[test]
fn rejects_corrupted_sections_before_they_can_hide_or_modify_a_key() {
    let table = table(&[record(b"k", Some(Bytes::from_static(b"{}")))]);
    let footer = Footer::read(&table).unwrap();
    for (at, section) in [
        (table.len() - FOOTER_BYTES, "footer"),
        (footer.index.range.start, "index"),
        (footer.filter.range.start, "filter"),
    ] {
        let mut bad = table.to_vec();
        bad[at] ^= 1;
        assert!(matches!(
            SstReader::open(Bytes::from(bad)),
            Err(SstError::Checksum(found)) if found == section
        ));
    }
    let mut damaged = table.to_vec();
    damaged[0] ^= 1;
    assert!(matches!(
        SstReader::open(Bytes::from(damaged)),
        Err(SstError::Checksum("data block"))
    ));
}

#[test]
fn a_checksummed_index_from_another_table_cannot_hide_a_tombstone() {
    let original = table(&[record(b"k", None)]);
    let other = table(&[record(b"a", None)]);
    let original_index = Footer::read(&original).unwrap().index.range;
    let other_index = Footer::read(&other).unwrap().index.range;
    assert_eq!(original_index, other_index);
    let mut bad = original.to_vec();
    bad[original_index].copy_from_slice(&other[other_index]);

    assert!(matches!(
        SstReader::open(Bytes::from(bad)),
        Err(SstError::Checksum("index"))
    ));
}

#[test]
fn checksummed_incorrect_index_bounds_cannot_hide_a_tombstone() {
    let original = table(&[record(b"k", None)]);
    let index = Footer::read(&original).unwrap().index.range;
    let mut bad = original.to_vec();
    // The index starts with a u32 count and two length-prefixed one-byte keys.
    bad[index.start + 6] = b'a';
    bad[index.start + 9] = b'a';
    refresh_metadata_checksums(&mut bad, index, FOOTER_INDEX_CHECKSUM_OFFSET);

    assert!(matches!(
        SstReader::open(Bytes::from(bad)),
        Err(SstError::Format(
            "data block does not match the indexed key bounds"
        ))
    ));
}

#[test]
fn a_checksummed_block_from_another_table_cannot_change_a_commit_version() {
    let newer = record(b"k", None);
    let mut older = newer.clone();
    older.version.position = LogPosition(u64::MAX - 2);
    let original = table(&[newer]);
    let other = table(&[older]);
    let data_end = Footer::read(&original).unwrap().index.range.start;
    assert_eq!(data_end, Footer::read(&other).unwrap().index.range.start);
    let mut bad = original.to_vec();
    bad[..data_end].copy_from_slice(&other[..data_end]);

    assert!(matches!(
        SstReader::open(Bytes::from(bad)),
        Err(SstError::Checksum("data block"))
    ));
}

#[test]
fn a_checksummed_filter_from_another_table_cannot_hide_a_tombstone() {
    let tombstone = record(b"k", None);
    let original = table(std::slice::from_ref(&tombstone));
    let other = table(&[record(b"a", None)]);
    let original_filter = Footer::read(&original).unwrap().filter.range;
    let other_filter = Footer::read(&other).unwrap().filter.range;
    let mut bad = original.to_vec();
    bad[original_filter].copy_from_slice(&other[other_filter]);

    assert!(matches!(
        SstReader::open(Bytes::from(bad)),
        Err(SstError::Checksum("filter"))
    ));
}

#[test]
fn a_matching_filter_checksum_does_not_allow_false_negatives() {
    let original = table(&[record(b"k", None)]);
    let filter = Footer::read(&original).unwrap().filter.range;
    let mut bad = original.to_vec();
    bad[filter.start..filter.end - wire::CRC_BYTES].fill(0);
    refresh_metadata_checksums(&mut bad, filter, FOOTER_FILTER_CHECKSUM_OFFSET);

    assert!(matches!(
        SstReader::open(Bytes::from(bad)),
        Err(SstError::Format("filter excludes a stored key"))
    ));
}

#[test]
fn checksummed_invalid_index_and_footer_are_still_rejected() {
    let table = table(&[record(b"k", None)]);
    let footer = Footer::read(&table).unwrap();
    let footer_offset = table.len() - FOOTER_BYTES;
    let mut bad = table.to_vec();
    bad[footer_offset + 4..footer_offset + 6].copy_from_slice(&3u16.to_le_bytes());
    replace_checksum(&mut bad, footer_offset, table.len());
    assert!(matches!(
        SstReader::open(Bytes::from(bad)),
        Err(SstError::Version(3))
    ));

    let mut bad = table.to_vec();
    bad[footer.index.range.start..][..4].copy_from_slice(&u32::MAX.to_le_bytes());
    refresh_metadata_checksums(&mut bad, footer.index.range, FOOTER_INDEX_CHECKSUM_OFFSET);
    assert!(matches!(
        SstReader::open(Bytes::from(bad)),
        Err(SstError::Format("invalid number of blocks"))
    ));
}

#[test]
fn an_invalid_append_leaves_the_previous_builder_state_intact() {
    let mut builder = SstBuilder::new();
    assert!(matches!(
        SstBuilder::new().finish(),
        Err(SstError::Format("empty table"))
    ));
    let first = record(b"b", None);
    builder.add(&first).unwrap();
    assert!(matches!(builder.add(&first), Err(SstError::KeyOrder)));
    assert!(matches!(
        builder.add(&record(b"a", None)),
        Err(SstError::KeyOrder)
    ));
    assert!(matches!(
        builder.add(&record(b"c", Some(Bytes::new()))),
        Err(SstError::InvalidRecord(_))
    ));
    assert!(matches!(
        builder.add(&record(b"", None)),
        Err(SstError::InvalidRecord(_))
    ));
    let last = record(b"c", None);
    builder.add(&last).unwrap();
    let reader = SstReader::open(builder.finish().unwrap()).unwrap();
    assert_eq!(reader.read_block(0).unwrap().unwrap(), [first, last]);
}

#[test]
fn raw_limit_preserves_key_order_errors_at_rollover() {
    let overhead = record(b"\0", None).encoded_len().unwrap();
    let value = Bytes::from(vec![b'x'; MAX_DOCUMENT_BYTES - overhead]);
    let entry = |key| SstRecord {
        key: Bytes::copy_from_slice(&[key]),
        ..record(b"", Some(value.clone()))
    };
    let count = u8::try_from(MAX_SST_BYTES / MAX_DOCUMENT_BYTES).unwrap();
    assert_eq!(
        entry(0).encoded_len().unwrap() * usize::from(count),
        MAX_SST_BYTES
    );

    let mut builder = SstBuilder::new();
    for key in 0..count {
        builder.add(&entry(key)).unwrap();
    }
    let last = entry(count - 1);
    assert!(matches!(builder.add(&last), Err(SstError::KeyOrder)));
    assert!(matches!(builder.add(&entry(0)), Err(SstError::KeyOrder)));
    assert!(matches!(
        builder.add(&entry(count)),
        Err(SstError::SizeLimit {
            section: "uncompressed table",
            limit: MAX_SST_BYTES,
        })
    ));
    let reader = SstReader::open(builder.finish().unwrap()).unwrap();
    assert_eq!(reader.record_count(), usize::from(count));
    assert_eq!(reader.get(&last.key).unwrap(), Some(last));
}

#[test]
fn encoded_limit_rejects_the_append_and_allows_lossless_rollover() {
    let mut rng = SmallRng::seed_from_u64(7);
    let mut value = vec![0; MAX_DOCUMENT_BYTES - 2048];
    rng.fill_bytes(&mut value);
    let mut key = vec![0; MAX_ENCODED_KEY_BYTES];
    rng.fill_bytes(&mut key);
    let value = Bytes::from(value);
    let records: Vec<_> = (0..32)
        .map(|index| {
            key[0] = index;
            SstRecord {
                key: Bytes::copy_from_slice(&key),
                ..record(b"", Some(value.clone()))
            }
        })
        .collect();
    let (last, prefix) = records.split_last().unwrap();
    let before_rejection = record(b"\x1f", None);
    let after_rejection = record(b"\x1f\x00", None);
    assert!(
        records.len() * last.encoded_len().unwrap()
            + before_rejection.encoded_len().unwrap()
            + after_rejection.encoded_len().unwrap()
            <= MAX_SST_BYTES
    );

    let mut builder = SstBuilder::new();
    for entry in prefix {
        builder.add(entry).unwrap();
    }
    builder.add(&before_rejection).unwrap();
    assert!(matches!(
        builder.add(last),
        Err(SstError::SizeLimit {
            section: "encoded table",
            limit: MAX_SST_BYTES,
        })
    ));
    builder.add(&after_rejection).unwrap();

    let prefix_table = SstReader::open(builder.finish().unwrap()).unwrap();
    assert_eq!(prefix_table.block_count(), prefix.len() + 1);
    assert_eq!(
        prefix_table.read_block(prefix.len()).unwrap().unwrap(),
        [before_rejection.clone(), after_rejection.clone()]
    );
    let next_table = SstReader::open(table(std::slice::from_ref(last))).unwrap();
    assert_eq!(prefix_table.record_count(), prefix.len() + 2);
    for entry in prefix.iter().chain([&before_rejection, &after_rejection]) {
        assert_eq!(prefix_table.get(&entry.key).unwrap().as_ref(), Some(entry));
    }
    assert_eq!(next_table.record_count(), 1);
    assert_eq!(next_table.get(&last.key).unwrap().as_ref(), Some(last));
}

#[test]
fn block_boundaries_release_sliced_source_buffers() {
    let mut builder = SstBuilder::new();
    let (pending, owner) = sliced_key(b'a');
    builder.add(&pending).unwrap();
    drop(pending);
    assert!(owner.upgrade().is_none());

    let (flushed, owner) = sliced_key(b'b');
    builder.add(&flushed).unwrap();
    drop(flushed);
    builder.add(&record(b"c", None)).unwrap();
    assert!(owner.upgrade().is_none());

    let reader = SstReader::open(builder.finish().unwrap()).unwrap();
    assert_eq!(
        reader.block_keys(0),
        Some(b"a".as_slice()..=b"a".as_slice())
    );
    assert_eq!(
        reader.block_keys(1),
        Some(b"b".as_slice()..=b"b".as_slice())
    );
}

fn sliced_key(byte: u8) -> (SstRecord, Weak<[u8]>) {
    let backing = Arc::<[u8]>::from(vec![byte; MAX_DOCUMENT_BYTES]);
    let owner = Arc::downgrade(&backing);
    let entry = SstRecord {
        key: Bytes::from_owner(backing).slice(..1),
        ..record(b"", Some(Bytes::from(vec![byte; SST_BLOCK_TARGET])))
    };
    (entry, owner)
}

#[test]
fn a_block_cannot_expand_beyond_its_checked_length_or_hide_an_extra_frame() {
    let mut raw = Vec::new();
    record(b"k", Some(Bytes::from(vec![b'k'; 128])))
        .append(&mut raw)
        .unwrap();
    let encoded = block::compress(&raw).unwrap();
    assert!(
        block::decode(
            VERSION_V2,
            Bytes::copy_from_slice(&encoded.bytes),
            raw.len() - 1,
            1,
            encoded.checksum
        )
        .is_err()
    );
    assert!(matches!(
        block::decode(
            VERSION_V2,
            Bytes::copy_from_slice(&encoded.bytes),
            super::record::max_record_bytes(VERSION_V2) + 1,
            1,
            encoded.checksum
        ),
        Err(SstError::Format("invalid data block record or byte count"))
    ));
    let mut extra = encoded.bytes;
    extra.truncate(extra.len() - wire::CRC_BYTES);
    extra.push(0);
    let checksum = wire::append_checksum(&mut extra, 0);
    assert!(matches!(
        block::decode(VERSION_V2, Bytes::from(extra), raw.len(), 1, checksum),
        Err(SstError::Format(
            "trailing bytes after the zstd block frame"
        ))
    ));
}

fn refresh_metadata_checksums(data: &mut [u8], range: Range<usize>, checksum_offset: usize) {
    replace_checksum(data, range.start, range.end);
    let footer_start = data.len() - FOOTER_BYTES;
    data.copy_within(
        range.end - wire::CRC_BYTES..range.end,
        footer_start + checksum_offset,
    );
    replace_checksum(data, footer_start, data.len());
}

fn replace_checksum(data: &mut [u8], start: usize, end: usize) {
    let checksum = end - wire::CRC_BYTES;
    let crc = crate::repl::crc32c(&data[start..checksum]);
    data[checksum..end].copy_from_slice(&crc.to_le_bytes());
}
