//! Merges sorted table rows while holding one decoded block per input.

use super::super::{SstError, SstReader, SstRecord};

pub(super) struct TableMerge {
    cursors: Vec<TableCursor>,
}

impl TableMerge {
    pub(super) fn new(readers: Vec<SstReader>) -> Result<Self, SstError> {
        let cursors = readers
            .into_iter()
            .map(TableCursor::open)
            .collect::<Result<_, _>>()?;
        Ok(Self { cursors })
    }

    pub(super) fn next(&mut self) -> Result<Option<SstRecord>, SstError> {
        let Some(key) = self
            .cursors
            .iter()
            .filter_map(|cursor| cursor.head.as_ref())
            .map(|record| &record.key)
            .min()
            .cloned()
        else {
            return Ok(None);
        };
        let mut best: Option<SstRecord> = None;
        for cursor in &mut self.cursors {
            if let Some(record) = cursor.head.take_if(|record| record.key == key) {
                // Cursor order is manifest order. Keep the first record for equal versions.
                if best
                    .as_ref()
                    .is_none_or(|prior| record.version > prior.version)
                {
                    best = Some(record);
                }
                cursor.advance()?;
            }
        }
        Ok(best)
    }
}

struct TableCursor {
    reader: SstReader,
    block: std::vec::IntoIter<SstRecord>,
    next_block: usize,
    head: Option<SstRecord>,
}

impl TableCursor {
    fn open(reader: SstReader) -> Result<Self, SstError> {
        let mut cursor = Self {
            reader,
            block: Vec::new().into_iter(),
            next_block: 0,
            head: None,
        };
        cursor.advance()?;
        Ok(cursor)
    }

    fn advance(&mut self) -> Result<(), SstError> {
        if self.block.len() == 0
            && let Some(records) = self.reader.read_block(self.next_block)?
        {
            self.block = records.into_iter();
            self.next_block += 1;
        }
        self.head = self.block.next();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_substrate::{Epoch, LogPosition};

    use super::*;
    use crate::doc::DocumentVersion;
    use crate::sst::SstBuilder;

    fn row(id: u16, position: u64, value: Option<Bytes>) -> SstRecord {
        SstRecord {
            key: Bytes::copy_from_slice(&id.to_be_bytes()),
            version: DocumentVersion {
                epoch: Epoch(1),
                position: LogPosition(position),
            },
            updated_at_micros: 1,
            value,
            expiry: crate::doc::DocumentExpiry::default(),
        }
    }

    #[test]
    fn streams_uneven_input_blocks_through_the_last_key() {
        let mut long = SstBuilder::new();
        let value = Bytes::from(vec![b'x'; 1024]);
        for id in 0..256 {
            long.add(&row(id, 1, Some(value.clone()))).unwrap();
        }
        let long = SstReader::open(long.finish().unwrap()).unwrap();
        assert!(long.block_count() > 1);
        let mut short = SstBuilder::new();
        short.add(&row(0, 2, None)).unwrap();
        short.add(&row(255, 2, None)).unwrap();
        let short = SstReader::open(short.finish().unwrap()).unwrap();
        let mut merge = TableMerge::new(vec![long, short]).unwrap();
        for id in 0u16..256 {
            let entry = merge.next().unwrap().unwrap();
            assert_eq!(entry.key.as_ref(), id.to_be_bytes());
            assert_eq!(entry.value.is_none(), id == 0 || id == 255);
        }
        assert!(merge.next().unwrap().is_none());
    }
}
