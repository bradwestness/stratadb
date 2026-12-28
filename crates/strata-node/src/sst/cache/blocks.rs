//! Retained decoded blocks and single-flight decoding for concurrent misses.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
};

use strata_substrate::ObjectPath;

use super::{Lru, locked};
use crate::sst::{SstError, SstReader, SstRecord, SstStoreError, reader::find};

type BlockKey = (ObjectPath, usize);
type Records = Arc<Vec<SstRecord>>;
type Decoded = Result<Records, Arc<SstStoreError>>;

#[derive(Default)]
struct InFlight {
    decoded: Arc<OnceLock<Decoded>>,
    callers: usize,
}

struct State {
    retained: Lru<BlockKey, Vec<SstRecord>>,
    in_flight: BTreeMap<BlockKey, InFlight>,
}

pub(super) struct Blocks(Mutex<State>);

enum Access<'a> {
    Hit(Records),
    Decode(Flight<'a>),
}

struct Flight<'a> {
    state: &'a Mutex<State>,
    block: &'a BlockKey,
    decoded: Arc<OnceLock<Decoded>>,
}

impl Blocks {
    pub(super) fn new() -> Self {
        Self(Mutex::new(State {
            retained: Lru::new(512, 32 * 1024 * 1024),
            in_flight: BTreeMap::new(),
        }))
    }

    pub(super) fn get(
        &self,
        reader: &SstReader,
        path: &ObjectPath,
        key: &[u8],
    ) -> Result<Option<SstRecord>, SstStoreError> {
        let Some((index, meta)) = reader.lookup_block(key) else {
            return Ok(None);
        };
        let block = (path.clone(), index);
        let records = match self.access(&block) {
            Access::Hit(records) => records,
            Access::Decode(flight) => flight.records(meta.raw_len, || reader.decode(meta))?,
        };
        Ok(find(&records, key))
    }

    fn access<'a>(&'a self, block: &'a BlockKey) -> Access<'a> {
        locked(&self.0, |state| {
            if let Some(records) = state.retained.get(block) {
                return Access::Hit(records);
            }
            let flight = state.in_flight.entry(block.clone()).or_default();
            flight.callers += 1;
            Access::Decode(Flight {
                state: &self.0,
                block,
                decoded: Arc::clone(&flight.decoded),
            })
        })
    }
}

impl Flight<'_> {
    fn records(
        &self,
        raw_len: usize,
        decode: impl FnOnce() -> Result<Vec<SstRecord>, SstError>,
    ) -> Result<Records, SstStoreError> {
        self.decoded
            .get_or_init(|| {
                let records = Arc::new(decode().map_err(|err| Arc::new(err.into()))?);
                let weight = raw_len
                    + records.capacity() * size_of::<SstRecord>()
                    + self.block.0.as_str().len();
                locked(self.state, |state| {
                    state
                        .retained
                        .insert(self.block.clone(), Arc::clone(&records), weight);
                });
                Ok(records)
            })
            .clone()
            .map_err(SstStoreError::from_shared_fill)
    }
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        locked(self.state, |state| {
            if let Some(flight) = state.in_flight.get_mut(self.block) {
                flight.callers -= 1;
                if flight.callers == 0 {
                    state.in_flight.remove(self.block);
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread};

    use bytes::Bytes;
    use strata_substrate::{Epoch, LogPosition};

    use super::*;
    use crate::{doc::DocumentVersion, sst::SstBuilder};

    #[test]
    fn overlapping_block_misses_decode_once_and_share_record_bytes() {
        let blocks = Blocks::new();
        let key = b"large";
        let record = SstRecord {
            key: Bytes::from_static(key),
            value: Some(Bytes::from(vec![7; crate::doc::MAX_DOCUMENT_BYTES])),
            version: DocumentVersion {
                epoch: Epoch(1),
                position: LogPosition(1),
            },
            updated_at_micros: 1,
            expiry: crate::doc::DocumentExpiry::default(),
        };
        let mut table = SstBuilder::new();
        table.add(&record).unwrap();
        let reader = SstReader::open(table.finish().unwrap()).unwrap();
        let (index, meta) = reader.lookup_block(key).unwrap();
        let block = (ObjectPath::parse("table").unwrap(), index);
        let barrier = Barrier::new(2);

        let (first, second) = thread::scope(|scope| {
            let lookup = || {
                let Access::Decode(flight) = blocks.access(&block) else {
                    panic!("both workers must observe a cache miss");
                };
                barrier.wait();
                let records = flight
                    .records(meta.raw_len, || reader.decode(meta))
                    .unwrap();
                find(&records, key).unwrap()
            };
            let first = scope.spawn(lookup);
            let second = lookup();
            (first.join().unwrap(), second)
        });
        assert_eq!(first, record);
        assert_eq!(
            first.value.unwrap().as_ptr(),
            second.value.unwrap().as_ptr()
        );
        assert!(locked(&blocks.0, |state| state.in_flight.is_empty()));
    }
}
