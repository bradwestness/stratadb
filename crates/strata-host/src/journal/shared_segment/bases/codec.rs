use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::{Buf, BufMut};
use strata_substrate::{
    Epoch, LogError, LogPoint, LogPosition, LogRecoveryCheckpoint, MAX_LOG_REPLAY_CONTEXT_BYTES,
};

use crate::journal::crc32c::crc32c;

use super::{Coverage, CoveredBases, JournalBase, JournalBases, MAX_BASE_PARTITIONS};

const MAGIC: &[u8; 8] = b"STNJBAS1";
const TRIMMED_MAGIC: &[u8; 8] = b"STNJTRM2";
const CONTEXT_MAGIC: &[u8; 8] = b"STNJTRM3";
const HEADER_BYTES: usize = 32;
const ROW_BYTES: usize = 80;
const CONTEXT_HEADER_BYTES: usize = 16;
const CHECKSUM_BYTES: usize = 4;
const MIN_BYTES: usize = HEADER_BYTES + CHECKSUM_BYTES;
const MAX_BYTES: usize = MIN_BYTES
    + MAX_BASE_PARTITIONS * (ROW_BYTES + CONTEXT_HEADER_BYTES + MAX_LOG_REPLAY_CONTEXT_BYTES);

pub(super) fn file_len(bytes: u64) -> Result<usize, LogError> {
    usize::try_from(bytes)
        .ok()
        .filter(|len| (MIN_BYTES..=MAX_BYTES).contains(len))
        .ok_or_else(|| invalid("invalid table length"))
}

pub(super) fn encode(bases: &CoveredBases) -> Vec<u8> {
    let table = &bases.table;
    let contexts = table.replay_contexts();
    let context_bytes = contexts
        .values()
        .map(|context| CONTEXT_HEADER_BYTES + context.len())
        .sum::<usize>();
    let mut bytes =
        Vec::with_capacity(MIN_BYTES + table.partitions().len() * ROW_BYTES + context_bytes);
    let (magic, sequence) = match bases.coverage {
        Coverage::Prepared { first_sealed } => (MAGIC, first_sealed),
        Coverage::Committed { suffix_through } if table.requires_replay_context() => {
            (CONTEXT_MAGIC, suffix_through)
        }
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
    for (&partition, context) in contexts {
        bytes.put_u64_le(partition);
        bytes.put_u64_le(context.len() as u64);
        bytes.extend_from_slice(context);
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
    let coverage = read_coverage(magic, sequence, sealed_through)?;
    let row_count = usize::try_from(data.get_u64_le())
        .ok()
        .filter(|&count| count <= MAX_BASE_PARTITIONS)
        .ok_or_else(|| invalid("invalid partition row count"))?;
    let (rows, contexts) = data
        .split_at_checked(row_count * ROW_BYTES)
        .ok_or_else(|| invalid("wrong partition row count"))?;
    if &magic != CONTEXT_MAGIC && !contexts.is_empty() {
        return Err(invalid("wrong replay context section for table magic"));
    }
    let mut table = JournalBases::new(sealed_through, read_rows(rows)?)?;
    if &magic == CONTEXT_MAGIC {
        read_contexts(contexts, &mut table)?;
        if !table.covers_replay_contexts() {
            return Err(invalid(
                "missing replay context for a nonzero partition base",
            ));
        }
        table.require_replay_context();
    }
    Ok(CoveredBases { table, coverage })
}

fn read_coverage(
    magic: [u8; 8],
    sequence: NonZeroU64,
    sealed_through: NonZeroU64,
) -> Result<Coverage, LogError> {
    match &magic {
        MAGIC if sequence <= sealed_through => Ok(Coverage::Prepared {
            first_sealed: sequence,
        }),
        TRIMMED_MAGIC | CONTEXT_MAGIC if sequence > sealed_through => Ok(Coverage::Committed {
            suffix_through: sequence,
        }),
        MAGIC | TRIMMED_MAGIC | CONTEXT_MAGIC => {
            Err(invalid("invalid coverage sequence for boundary"))
        }
        _ => Err(invalid("invalid table magic")),
    }
}

fn read_rows(data: &[u8]) -> Result<BTreeMap<u64, JournalBase>, LogError> {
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
    Ok(partitions)
}

fn read_contexts(mut data: &[u8], table: &mut JournalBases) -> Result<(), LogError> {
    let mut prior = None;
    while !data.is_empty() {
        if data.len() < CONTEXT_HEADER_BYTES {
            return Err(invalid("truncated replay context header"));
        }
        let partition = data.get_u64_le();
        if prior.is_some_and(|prior| partition <= prior) {
            return Err(invalid("replay contexts must be strictly ordered"));
        }
        let size = usize::try_from(data.get_u64_le())
            .ok()
            .filter(|size| (1..=MAX_LOG_REPLAY_CONTEXT_BYTES).contains(size))
            .ok_or_else(|| invalid("invalid replay context size"))?;
        let (context, rest) = data
            .split_at_checked(size)
            .ok_or_else(|| invalid("truncated replay context"))?;
        let base = table
            .partitions()
            .get(&partition)
            .ok_or_else(|| invalid("replay context has no partition base"))?;
        table.set_replay_context(partition, base.point, context)?;
        prior = Some(partition);
        data = rest;
    }
    Ok(())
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
