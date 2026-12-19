use std::io::Cursor;

use super::*;

const START: u64 = 32;
const END: u64 = 184;

fn extent(partition_id: u64, offset: u64, bytes: u64) -> JournalExtent {
    JournalExtent {
        partition_id,
        min_position: LogPosition(0),
        max_position: LogPosition(2),
        byte_offset: offset,
        byte_len: bytes,
    }
}

fn example() -> SegmentIndex {
    SegmentIndex::new(
        START..END,
        vec![extent(9, START, 48), extent(0, 80, 56), extent(9, 136, 48)],
    )
    .unwrap()
}

fn encoded_segment(index: &SegmentIndex) -> Vec<u8> {
    let mut bytes = vec![0; usize::try_from(index.record_bytes.end).unwrap()];
    index.write_to(&mut bytes).unwrap();
    bytes
}

#[test]
fn index_reads_interleaved_extents_without_reading_record_bytes() {
    let index = example();
    let bytes = encoded_segment(&index);
    let table = &bytes[usize::try_from(END).unwrap()..];
    assert_eq!(&table[..8], &9_u64.to_le_bytes());
    assert_eq!(&table[24..32], &START.to_le_bytes());
    assert_eq!(&table[32..40], &48_u64.to_le_bytes());
    let footer = &table[3 * EXTENT_BYTES..];
    assert_eq!(&footer[..8], b"STJX\x01\0\0\0");
    assert_eq!(&footer[8..16], &END.to_le_bytes());
    assert_eq!(&footer[16..24], &120_u64.to_le_bytes());
    assert_eq!(&footer[24..28], &3_u32.to_le_bytes());
    let mut reader = IndexOnly {
        cursor: Cursor::new(bytes),
    };
    let decoded = SegmentIndex::read_from(&mut reader, START).unwrap();
    assert_eq!(decoded.record_bytes(), START..END);
    assert_eq!(decoded.extents(), index.extents());
}

#[test]
fn checked_index_rows_bind_record_digests_without_reading_records() {
    let digests = vec![[1; 32], [2; 32], [3; 32]];
    let index = SegmentIndex::with_digests(START..END, example().extents, digests.clone()).unwrap();
    let mut bytes = encoded_segment(&index);
    let table_start = usize::try_from(END).unwrap();
    let footer_start = bytes.len() - SEGMENT_FOOTER_BYTES;
    assert_eq!(
        &bytes[table_start + EXTENT_BYTES..table_start + 72],
        &digests[0]
    );
    assert_eq!(&bytes[footer_start..footer_start + 8], b"STJX\x02\0\0\0");
    assert_eq!(footer_start - table_start, 72 * digests.len());
    let mut reader = IndexOnly {
        cursor: Cursor::new(bytes.clone()),
    };
    let decoded = SegmentIndex::read_from(&mut reader, START).unwrap();
    assert_eq!(decoded, index);
    assert_eq!(
        decoded
            .checked_extents()
            .unwrap()
            .map(|(_, digest)| *digest)
            .collect::<Vec<_>>(),
        digests
    );

    bytes[table_start + EXTENT_BYTES] ^= 1;
    assert!(matches!(
        SegmentIndex::read_from(&mut Cursor::new(bytes), START),
        Err(LogError::Corrupt(message)) if message.contains("CRC32C")
    ));
}

#[test]
fn sealed_index_cannot_downgrade_to_the_extent_only_format() {
    let bytes = encoded_segment(&example());
    let checksum = (&bytes[bytes.len() - 4..]).get_u32_le();
    assert!(matches!(
        SegmentIndex::read_checked(&mut Cursor::new(bytes), START, Some(checksum)),
        Err(LogError::Corrupt(message)) if message.contains("missing extent digests")
    ));
}

struct IndexOnly {
    cursor: Cursor<Vec<u8>>,
}

impl Read for IndexOnly {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        assert!(
            self.cursor.position() >= END,
            "index read touched journal records"
        );
        self.cursor.read(buf)
    }
}

impl Seek for IndexOnly {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.cursor.seek(position)
    }
}

enum EofAt {
    Seek(SeekFrom),
    ReadOffset(u64),
}

struct IndexWithEof<'a> {
    cursor: Cursor<&'a [u8]>,
    eof_at: EofAt,
}

impl Read for IndexWithEof<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if matches!(self.eof_at, EofAt::ReadOffset(offset) if self.cursor.position() == offset) {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.cursor.read(buf)
    }
}

impl Seek for IndexWithEof<'_> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        if matches!(self.eof_at, EofAt::Seek(target) if position == target) {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.cursor.seek(position)
    }
}

#[test]
fn index_reports_unexpected_eof_from_seeks_as_io_errors() {
    let segment = encoded_segment(&example());
    let footer_offset = (segment.len() - SEGMENT_FOOTER_BYTES) as u64;
    for position in [
        SeekFrom::End(0),
        SeekFrom::Start(footer_offset),
        SeekFrom::Start(END),
    ] {
        let mut reader = IndexWithEof {
            cursor: Cursor::new(&segment),
            eof_at: EofAt::Seek(position),
        };
        let result = SegmentIndex::read_from(&mut reader, START);
        assert!(
            matches!(result, Err(LogError::Io(_))),
            "{position:?}: {result:?}"
        );
    }
}

#[test]
fn index_reports_unexpected_eof_from_reads_as_truncation() {
    let segment = encoded_segment(&example());
    let footer_offset = (segment.len() - SEGMENT_FOOTER_BYTES) as u64;
    for offset in [footer_offset, END] {
        let mut reader = IndexWithEof {
            cursor: Cursor::new(&segment),
            eof_at: EofAt::ReadOffset(offset),
        };
        let result = SegmentIndex::read_from(&mut reader, START);
        assert!(
            matches!(&result, Err(LogError::Corrupt(message)) if message.contains("truncated")),
            "offset {offset}: {result:?}"
        );
    }
}

#[test]
fn index_checks_crc_and_exact_file_length() {
    let segment = encoded_segment(&example());
    let mut corrupted = segment.clone();
    corrupted[usize::try_from(END).unwrap()] ^= 1;
    assert!(matches!(
        SegmentIndex::read_from(&mut Cursor::new(corrupted), START),
        Err(LogError::Corrupt(message)) if message.contains("CRC32C")
    ));
    let mut appended = segment.clone();
    appended.push(0);
    assert!(SegmentIndex::read_from(&mut Cursor::new(appended), START).is_err());
    let len = segment.len();
    for removed in 1..=SEGMENT_FOOTER_BYTES {
        let truncated = &segment[..len - removed];
        assert!(SegmentIndex::read_from(&mut Cursor::new(truncated), START).is_err());
    }
}

#[test]
fn index_rejects_layout_errors_and_excessive_counts_before_allocating() {
    for invalid in [
        extent(0, START + 1, END - START - 1),
        extent(0, START, u64::MAX),
        extent(0, START, 0),
        extent(0, START, END - START - 1),
    ] {
        assert!(SegmentIndex::new(START..END, vec![invalid]).is_err());
    }
    let reversed = JournalExtent {
        min_position: LogPosition(3),
        ..extent(0, START, END - START)
    };
    assert!(SegmentIndex::new(START..END, vec![reversed]).is_err());
    assert!(SegmentIndex::new(u64::MAX..u64::MAX, vec![]).is_err());

    let invalid = IndexFooter {
        index_offset: END,
        entry_count: u32::try_from(MAX_INDEX_EXTENTS + 1).unwrap(),
        has_digests: false,
    };
    assert!(matches!(
        IndexFooter::decode(&invalid.encode(0), START, invalid.footer_offset().unwrap()),
        Err(LogError::Corrupt(message)) if message.contains("format limit")
    ));
}

#[test]
fn index_rejects_impossible_extent_counts_before_seeking_to_the_table() {
    for record_len in [0, 1] {
        let index_offset = START + record_len;
        let footer = IndexFooter {
            index_offset,
            entry_count: 2,
            has_digests: false,
        };
        let mut segment = vec![0; usize::try_from(index_offset).unwrap()];
        let table = [0; 2 * EXTENT_BYTES];
        segment.extend_from_slice(&table);
        segment.extend_from_slice(&footer.encode(crc32c_append(0, &table)));
        let mut reader = IndexWithEof {
            cursor: Cursor::new(&segment),
            eof_at: EofAt::Seek(SeekFrom::Start(index_offset)),
        };
        let result = SegmentIndex::read_from(&mut reader, START);
        assert!(
            matches!(result, Err(LogError::Corrupt(_))),
            "record length {record_len}: {result:?}"
        );
    }
}

#[test]
fn empty_record_area_has_an_empty_extent_table() {
    let empty = SegmentIndex::new(START..START, vec![]).unwrap();
    let raw = encoded_segment(&empty);
    assert_eq!(
        raw.len(),
        usize::try_from(START).unwrap() + SEGMENT_FOOTER_BYTES
    );
    assert_eq!(
        SegmentIndex::read_from(&mut Cursor::new(raw), START).unwrap(),
        empty
    );
}
