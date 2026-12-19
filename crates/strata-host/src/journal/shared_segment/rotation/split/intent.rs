//! Records the split layout and the next sealed sequence to relocate.

use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::path::Path;

use bytes::Buf;
use strata_substrate::LogError;

use crate::journal::crc32c::crc32c;
use crate::journal::segment_io::write_temp;
use crate::journal::shared_segment::record::read_exact;

use super::super::{Staging, open_segment_file};
use super::relocate::Move;
use super::{LockedDirectory, RECORD_START, inspect, rotation_io};

pub(super) const INTENT_NAME: &str = ".shared-journal-split";
const MAGIC: &[u8; 8] = b"STNJSPL2";
const CHECKSUM_OFFSET: usize = 56;
const INTENT_BYTES: usize = 60;

#[derive(Clone, Copy)]
pub(super) struct Intent {
    pub(super) first: u64,
    pub(super) output_last: u64,
    pub(super) last: u64,
    pub(super) end: u64,
    pub(super) next: Option<Move>,
}

impl Intent {
    pub(super) fn read(dir: &Path) -> Result<Option<Self>, LogError> {
        let path = dir.join(INTENT_NAME);
        if inspect(&path)?.is_none() {
            return Ok(None);
        }
        let mut file = open_segment_file(&path)?;
        let mut raw = [0; INTENT_BYTES];
        read_exact(&mut file, &mut raw, "shared journal split intent")?;
        if file.read(&mut [0]).map_err(|err| rotation_io(&err))? != 0 {
            return Err(invalid_intent());
        }
        Self::decode(&raw).map(Some)
    }

    fn decode(raw: &[u8; INTENT_BYTES]) -> Result<Self, LogError> {
        let (mut fields, mut checksum) = raw.split_at(CHECKSUM_OFFSET);
        if checksum.get_u32_le() != crc32c(fields)
            || fields.get_u64_le() != u64::from_le_bytes(*MAGIC)
        {
            return Err(invalid_intent());
        }
        let first = fields.get_u64_le();
        let output_last = fields.get_u64_le();
        let last = fields.get_u64_le();
        let end = fields.get_u64_le();
        let source = fields.get_u64_le();
        let destination = fields.get_u64_le();
        if first == 0 || output_last <= first || last < output_last || end <= RECORD_START {
            return Err(invalid_intent());
        }
        let next = match (source, destination) {
            (0, 0) => None,
            (src, dst) if src > first && dst > output_last && dst <= last => {
                Some(Move::new(src, dst)?)
            }
            _ => return Err(invalid_intent()),
        };
        Ok(Self {
            first,
            output_last,
            last,
            end,
            next,
        })
    }

    pub(super) fn publish(self, journal: &LockedDirectory) -> Result<(), LogError> {
        let staging = Staging::open(journal.path())?;
        staging.reconcile(journal)?;
        let (source, destination) = self
            .next
            .map_or((0, 0), |next| (next.source.get(), next.destination.get()));
        let mut raw = [0; INTENT_BYTES];
        raw[..8].copy_from_slice(MAGIC);
        let fields = [
            self.first,
            self.output_last,
            self.last,
            self.end,
            source,
            destination,
        ];
        let (encoded, _) = raw[8..CHECKSUM_OFFSET].as_chunks_mut::<8>();
        for (slot, field) in encoded.iter_mut().zip(fields) {
            *slot = field.to_le_bytes();
        }
        let checksum = crc32c(&raw[..CHECKSUM_OFFSET]);
        raw[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());

        let (file, ()) = write_temp(
            OpenOptions::new().write(true).create_new(true),
            staging.path(),
            |file| {
                file.write_all(&raw)
                    .and_then(|()| file.sync_all())
                    .map_err(|err| rotation_io(&err))
            },
        )?;
        staging.replace(journal, &file, &journal.path().join(INTENT_NAME))?;
        Ok(())
    }
}

fn invalid_intent() -> LogError {
    LogError::Corrupt("invalid shared journal split intent".into())
}
