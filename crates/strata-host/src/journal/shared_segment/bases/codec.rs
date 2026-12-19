use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::{Buf, BufMut};
use strata_substrate::{Epoch, LogError, LogPoint, LogPosition, LogRecoveryCheckpoint};

use crate::journal::crc32c::crc32c;

use super::{Coverage, CoveredBases, JournalBase, JournalBases, MAX_BASE_PARTITIONS};

const MAGIC: &[u8; 8] = b"STNJBAS1";
const TRIMMED_MAGIC: &[u8; 8] = b"STNJTRM2";
const HEADER_BYTES: usize = 32;
const ROW_BYTES: usize = 80;
const CHECKSUM_BYTES: usize = 4;
const MIN_BYTES: usize = HEADER_BYTES + CHECKSUM_BYTES;
const MAX_BYTES: usize = MIN_BYTES + MAX_BASE_PARTITIONS * ROW_BYTES;

pub(super) fn file_len(bytes: u64) -> Result<usize, LogError> {
    usize::try_from(bytes)
        .ok()
        .filter(|&len| {
            (MIN_BYTES..=MAX_BYTES).contains(&len) && (len - MIN_BYTES).is_multiple_of(ROW_BYTES)
        })
        .ok_or_else(|| invalid("invalid table length"))
}

pub(super) fn encode(bases: &CoveredBases) -> Vec<u8> {
    let table = &bases.table;
    let mut bytes = Vec::with_capacity(MIN_BYTES + table.partitions().len() * ROW_BYTES);
    let (magic, sequence) = match bases.coverage {
        Coverage::Prepared { first_sealed } => (MAGIC, first_sealed),
        Coverage::Committed { suffix_through } => (TRIMMED_MAGIC, suffix_through),
    };
    bytes.extend_from_slice(magic);
    bytes.put_u64_le(sequence.get());
    bytes.put_u64_le(table.sealed_through().get());
    bytes.put_u64_le(table.partitions().len() as u64);
    for (&partition, base) in table.partitions() {
        bytes.put_u64_le(partition);
        put_point(&mut bytes, base.point);
        if let Some(checkpoint) = base.checkpoint {
            bytes.put_u64_le(1);
            put_point(&mut bytes, checkpoint.point);
            bytes.extend_from_slice(&checkpoint.digest);
        } else {
            bytes.extend_from_slice(&[0; 56]);
        }
    }
    let checksum = crc32c(&bytes);
    bytes.put_u32_le(checksum);
    bytes
}

pub(super) fn decode(bytes: &[u8]) -> Result<CoveredBases, LogError> {
    let len = file_len(bytes.len() as u64)?;
    let (mut data, mut checksum) = bytes.split_at(len - CHECKSUM_BYTES);
    if checksum.get_u32_le() != crc32c(data) {
        return Err(invalid("invalid checksum"));
    }
    let magic = data.get_u64_le().to_le_bytes();
    let sequence =
        NonZeroU64::new(data.get_u64_le()).ok_or_else(|| invalid("zero coverage sequence"))?;
    let sealed_through =
        NonZeroU64::new(data.get_u64_le()).ok_or_else(|| invalid("zero sealed boundary"))?;
    let coverage = match &magic {
        MAGIC if sequence <= sealed_through => Coverage::Prepared {
            first_sealed: sequence,
        },
        TRIMMED_MAGIC if sequence > sealed_through => Coverage::Committed {
            suffix_through: sequence,
        },
        MAGIC | TRIMMED_MAGIC => return Err(invalid("invalid coverage sequence for boundary")),
        _ => return Err(invalid("invalid table magic")),
    };
    if data.get_u64_le() != ((len - MIN_BYTES) / ROW_BYTES) as u64 {
        return Err(invalid("wrong partition row count"));
    }
    let mut partitions = BTreeMap::new();
    for fixed in data.as_chunks::<ROW_BYTES>().0 {
        let mut row = fixed.as_slice();
        let partition = row.get_u64_le();
        if partitions
            .last_key_value()
            .is_some_and(|(&last, _)| partition <= last)
        {
            return Err(invalid("partition rows must be strictly ordered"));
        }
        let point = read_point(&mut row);
        let checkpoint = read_checkpoint(row)?;
        partitions.insert(partition, JournalBase { point, checkpoint });
    }
    Ok(CoveredBases {
        table: JournalBases::new(sealed_through, partitions)?,
        coverage,
    })
}

fn put_point(bytes: &mut Vec<u8>, point: LogPoint) {
    bytes.put_u64_le(point.position.0);
    bytes.put_u64_le(point.epoch.0);
}

fn read_point(bytes: &mut &[u8]) -> LogPoint {
    LogPoint {
        position: LogPosition(bytes.get_u64_le()),
        epoch: Epoch(bytes.get_u64_le()),
    }
}

fn read_checkpoint(mut bytes: &[u8]) -> Result<Option<LogRecoveryCheckpoint>, LogError> {
    match bytes.get_u64_le() {
        0 if bytes.iter().all(|&byte| byte == 0) => Ok(None),
        1 => {
            let point = read_point(&mut bytes);
            let mut digest = [0; 32];
            bytes.copy_to_slice(&mut digest);
            Ok(Some(LogRecoveryCheckpoint { point, digest }))
        }
        _ => Err(invalid("invalid checkpoint fields")),
    }
}

pub(super) fn invalid(reason: &str) -> LogError {
    LogError::Corrupt(format!("shared journal bases: {reason}"))
}
