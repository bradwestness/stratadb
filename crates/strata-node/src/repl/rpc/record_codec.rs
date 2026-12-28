//! Compact tagged binary codec for [`super::LogRecord`].

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use crate::TierProfile;
use crate::coord::error::validate_segment_id;
use crate::repl::error::ReplError;

use super::{LogRecord, MAX_LOG_RECORD_BYTES};

pub(super) const RECORD_TAG_BARRIER: u8 = 0x01;
pub(super) const RECORD_TAG_DATA: u8 = 0x02;
pub(super) const RECORD_TAG_SEAL: u8 = 0x03;
pub(super) const RECORD_TAG_SPLIT_CHILD_BARRIER: u8 = 0x04;
pub(super) const RECORD_TAG_PROFILE_SEAL: u8 = 0x05;

pub(super) fn encode_barrier(epoch: Epoch) -> Result<Bytes, ReplError> {
    if epoch.0 == 0 {
        return Err(ReplError::Codec(
            "barrier log record epoch must be >= 1".to_owned(),
        ));
    }
    let mut buf = Vec::with_capacity(9);
    buf.push(RECORD_TAG_BARRIER);
    buf.extend_from_slice(&epoch.0.to_be_bytes());
    Ok(Bytes::from(buf))
}

pub(super) fn decode_barrier(bytes: &[u8]) -> Result<LogRecord, ReplError> {
    if bytes.len() != 9 {
        return Err(ReplError::Codec(format!(
            "invalid barrier record length {}",
            bytes.len()
        )));
    }
    let raw_epoch = u64::from_be_bytes([
        bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7], bytes[8],
    ]);
    if raw_epoch == 0 {
        return Err(ReplError::Codec(
            "barrier log record epoch must be >= 1".to_owned(),
        ));
    }
    Ok(LogRecord::Barrier {
        epoch: Epoch(raw_epoch),
    })
}

pub(super) fn encode_data(payload: &Bytes) -> Result<Bytes, ReplError> {
    let encoded_len = payload.len().saturating_add(1);
    if encoded_len > MAX_LOG_RECORD_BYTES {
        return Err(ReplError::Codec(format!(
            "encoded log record ({encoded_len} bytes) exceeds {MAX_LOG_RECORD_BYTES} bytes"
        )));
    }
    let mut buf = Vec::with_capacity(encoded_len);
    buf.push(RECORD_TAG_DATA);
    buf.extend_from_slice(payload);
    Ok(Bytes::from(buf))
}

pub(super) fn encode_seal(
    split_key: &Bytes,
    left_child_id: &str,
    right_child_id: &str,
) -> Result<Bytes, ReplError> {
    if split_key.is_empty() {
        return Err(ReplError::Codec(
            "seal split_key must be non-empty".to_owned(),
        ));
    }
    validate_segment_id(left_child_id).map_err(ReplError::Coord)?;
    validate_segment_id(right_child_id).map_err(ReplError::Coord)?;
    let key_len = u32::try_from(split_key.len())
        .map_err(|_| ReplError::Codec("seal split_key too large".to_owned()))?;
    let left_len = u16::try_from(left_child_id.len())
        .map_err(|_| ReplError::Codec("seal left_child_id too large".to_owned()))?;
    let right_len = u16::try_from(right_child_id.len())
        .map_err(|_| ReplError::Codec("seal right_child_id too large".to_owned()))?;
    let total = 1 + 4 + split_key.len() + 2 + left_child_id.len() + 2 + right_child_id.len();
    if total > MAX_LOG_RECORD_BYTES {
        return Err(ReplError::Codec(
            "seal record exceeds max log record bytes".to_owned(),
        ));
    }
    let mut buf = Vec::with_capacity(total);
    buf.push(RECORD_TAG_SEAL);
    buf.extend_from_slice(&key_len.to_be_bytes());
    buf.extend_from_slice(split_key);
    buf.extend_from_slice(&left_len.to_be_bytes());
    buf.extend_from_slice(left_child_id.as_bytes());
    buf.extend_from_slice(&right_len.to_be_bytes());
    buf.extend_from_slice(right_child_id.as_bytes());
    Ok(Bytes::from(buf))
}

pub(super) fn decode_seal(body: &[u8]) -> Result<LogRecord, ReplError> {
    if body.len() < 4 {
        return Err(ReplError::Codec("truncated seal record".to_owned()));
    }
    let key_len = u32::from_be_bytes([body[0], body[1], body[2], body[3]]) as usize;
    let rest = body
        .get(4..)
        .ok_or_else(|| ReplError::Codec("truncated seal key".to_owned()))?;
    let split_key = rest
        .get(..key_len)
        .filter(|k| !k.is_empty())
        .ok_or_else(|| ReplError::Codec("invalid seal split_key".to_owned()))?;
    let rest = &rest[key_len..];
    let (left_child_id, rest) = read_u16_str(rest, "left_child_id")?;
    let (right_child_id, tail) = read_u16_str(rest, "right_child_id")?;
    if !tail.is_empty() {
        return Err(ReplError::Codec("trailing bytes in seal record".to_owned()));
    }
    validate_segment_id(&left_child_id).map_err(ReplError::Coord)?;
    validate_segment_id(&right_child_id).map_err(ReplError::Coord)?;
    Ok(LogRecord::Seal {
        split_key: Bytes::copy_from_slice(split_key),
        left_child_id,
        right_child_id,
    })
}

pub(super) fn encode_split_child_barrier(
    epoch: Epoch,
    parent_partition_id: &str,
    parent_seal_position: LogPosition,
) -> Result<Bytes, ReplError> {
    if epoch.0 == 0 || parent_seal_position.0 == 0 {
        return Err(ReplError::Codec(
            "split child barrier requires epoch >= 1 and parent_seal_position >= 1".to_owned(),
        ));
    }
    validate_segment_id(parent_partition_id).map_err(ReplError::Coord)?;
    let pid_len = u16::try_from(parent_partition_id.len())
        .map_err(|_| ReplError::Codec("parent_partition_id too large".to_owned()))?;
    let mut buf = Vec::with_capacity(1 + 8 + 8 + 2 + parent_partition_id.len());
    buf.push(RECORD_TAG_SPLIT_CHILD_BARRIER);
    buf.extend_from_slice(&epoch.0.to_be_bytes());
    buf.extend_from_slice(&parent_seal_position.0.to_be_bytes());
    buf.extend_from_slice(&pid_len.to_be_bytes());
    buf.extend_from_slice(parent_partition_id.as_bytes());
    Ok(Bytes::from(buf))
}

pub(super) fn decode_split_child_barrier(body: &[u8]) -> Result<LogRecord, ReplError> {
    if body.len() < 18 {
        return Err(ReplError::Codec("truncated split child barrier".to_owned()));
    }
    let epoch = Epoch(u64::from_be_bytes([
        body[0], body[1], body[2], body[3], body[4], body[5], body[6], body[7],
    ]));
    let parent_seal_position = LogPosition(u64::from_be_bytes([
        body[8], body[9], body[10], body[11], body[12], body[13], body[14], body[15],
    ]));
    let (parent_partition_id, tail) = read_u16_str(&body[16..], "parent_partition_id")?;
    if !tail.is_empty() || epoch.0 == 0 || parent_seal_position.0 == 0 {
        return Err(ReplError::Codec("invalid split child barrier".to_owned()));
    }
    validate_segment_id(&parent_partition_id).map_err(ReplError::Coord)?;
    Ok(LogRecord::SplitChildBarrier {
        epoch,
        parent_partition_id,
        parent_seal_position,
    })
}

fn read_u16_str<'a>(buf: &'a [u8], field: &str) -> Result<(String, &'a [u8]), ReplError> {
    if buf.len() < 2 {
        return Err(ReplError::Codec(format!("truncated {field} length")));
    }
    let len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let body = buf
        .get(2..2 + len)
        .ok_or_else(|| ReplError::Codec(format!("truncated {field}")))?;
    let s = std::str::from_utf8(body)
        .map_err(|_| ReplError::Codec(format!("non-utf8 {field}")))?
        .to_owned();
    Ok((s, &buf[2 + len..]))
}

pub(super) fn encode_profile_seal(from: TierProfile, to: TierProfile) -> Result<Bytes, ReplError> {
    if from == to {
        return Err(ReplError::Codec(format!(
            "profile seal requires distinct profiles, got {from:?}"
        )));
    }
    Ok(Bytes::from(vec![
        RECORD_TAG_PROFILE_SEAL,
        encode_tier_profile(from),
        encode_tier_profile(to),
    ]))
}

pub(super) fn decode_profile_seal(body: &[u8]) -> Result<LogRecord, ReplError> {
    if body.len() != 2 {
        return Err(ReplError::Codec(format!(
            "invalid profile seal record length {}",
            body.len().saturating_add(1)
        )));
    }
    let from = decode_tier_profile(body[0])?;
    let to = decode_tier_profile(body[1])?;
    if from == to {
        return Err(ReplError::Codec(format!(
            "profile seal requires distinct profiles, got {from:?}"
        )));
    }
    Ok(LogRecord::ProfileSeal { from, to })
}

const fn encode_tier_profile(profile: TierProfile) -> u8 {
    match profile {
        TierProfile::Object => 1,
        TierProfile::MemoryObject => 2,
        TierProfile::Full => 3,
    }
}

fn decode_tier_profile(byte: u8) -> Result<TierProfile, ReplError> {
    match byte {
        1 => Ok(TierProfile::Object),
        2 => Ok(TierProfile::MemoryObject),
        3 => Ok(TierProfile::Full),
        other => Err(ReplError::Codec(format!(
            "unknown profile seal tier byte 0x{other:02x}"
        ))),
    }
}
