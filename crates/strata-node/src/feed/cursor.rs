//! Portable multi-partition change-feed `CursorSet` token (`"v1.<base64url>"`) and
//! gap-free `Snapshot -> Subscribe` handoff segment filtering (`specs/client-behavior.md` §5).

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::LogPosition;

use crate::catalog::{decode_hex, encode_hex};

use super::{FeedError, LineageEvent};

const TOKEN_PREFIX: &str = "v1.";
const MAX_CURSOR_TOKEN_BYTES: usize = 64 * 1024;
const B64URL_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Key-range snapshot cut recorded during `Snapshot -> Subscribe` handoff.
///
/// Keys covered by `[min_key_inclusive, max_key_inclusive]` (or unbounded upper if `None`)
/// already reflect all mutations at or below `snapshot_position`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HandoffSegment {
    pub min_key_inclusive: Bytes,
    pub max_key_inclusive: Option<Bytes>,
    pub snapshot_position: LogPosition,
}

impl HandoffSegment {
    /// Returns `true` if `key` lies within this segment's key bounds.
    #[must_use]
    pub fn contains_key(&self, key: &[u8]) -> bool {
        key >= self.min_key_inclusive.as_ref()
            && self
                .max_key_inclusive
                .as_ref()
                .is_none_or(|max| key <= max.as_ref())
    }
}

/// Portable multi-partition change-feed cursor with optional `Snapshot -> Subscribe` handoff
/// suppression segments (`specs/client-behavior.md` §5).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CursorSet {
    /// Last delivered position per active partition (`Subscribe` resumes at `pos + 1`).
    pub partitions: BTreeMap<String, LogPosition>,
    /// Optional per-partition handoff segments active until stream position passes `max(snapshot_position)`.
    pub handoff: BTreeMap<String, Vec<HandoffSegment>>,
}

impl CursorSet {
    /// Creates an empty [`CursorSet`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            partitions: BTreeMap::new(),
            handoff: BTreeMap::new(),
        }
    }

    /// Returns `true` if a feed record for `(partition_id, key)` at `position` should be
    /// delivered to the application (or `false` if already reflected in a snapshot segment).
    #[must_use]
    pub fn should_deliver(&self, partition_id: &str, key: &[u8], position: LogPosition) -> bool {
        let Some(segments) = self.handoff.get(partition_id) else {
            return true;
        };
        for seg in segments {
            if seg.contains_key(key) {
                return position > seg.snapshot_position;
            }
        }
        true
    }

    /// Advances `partition_id`'s cursor position and automatically drops its handoff segments
    /// once `position` reaches or exceeds `max(segment.snapshot_position)`.
    pub fn advance(&mut self, partition_id: &str, position: LogPosition) {
        let entry = self
            .partitions
            .entry(partition_id.to_owned())
            .or_insert(LogPosition(0));
        if position > *entry {
            *entry = position;
        }
        let drop_handoff = self.handoff.get(partition_id).is_some_and(|segs| {
            segs.iter()
                .map(|s| s.snapshot_position)
                .max()
                .is_none_or(|max_snap| position >= max_snap)
        });
        if drop_handoff {
            self.handoff.remove(partition_id);
        }
    }

    /// Applies a transparent split [`LineageEvent`] (`I8`): removes the sealed parent partition,
    /// inserts every child starting at `LogPosition(0)` (since each split child begins its own
    /// log at position 1 after inheriting parent SSTs), and carries forward any remaining handoff
    /// segments onto the children.
    pub fn apply_lineage(&mut self, lineage: &LineageEvent) {
        self.partitions.remove(&lineage.partition_id);
        let parent_handoff = self.handoff.remove(&lineage.partition_id);
        for child_id in &lineage.child_partition_ids {
            self.partitions
                .entry(child_id.clone())
                .or_insert(LogPosition(0));
            if let Some(segs) = &parent_handoff {
                self.handoff.insert(child_id.clone(), segs.clone());
            }
        }
    }

    /// Encodes this [`CursorSet`] into a deterministic portable `"v1.<base64url>"` token.
    pub fn encode_token(&self) -> Result<String, FeedError> {
        let wire = WireCursorSet::from_domain(self);
        let json = serde_json::to_vec(&wire)
            .map_err(|e| FeedError::Codec(format!("encode CursorSet: {e}")))?;
        let mut token = String::with_capacity(TOKEN_PREFIX.len() + json.len().div_ceil(3) * 4);
        token.push_str(TOKEN_PREFIX);
        encode_base64url_no_pad(&json, &mut token);
        Ok(token)
    }

    /// Decodes and validates a portable `"v1.<base64url>"` cursor token.
    pub fn decode_token(token: &str) -> Result<Self, FeedError> {
        if token.len() > MAX_CURSOR_TOKEN_BYTES {
            return Err(FeedError::InvalidRequest(
                "cursor token exceeds 64 KiB limit".to_owned(),
            ));
        }
        let Some(payload) = token.strip_prefix(TOKEN_PREFIX) else {
            return Err(FeedError::InvalidRequest(
                "cursor token must start with \"v1.\"".to_owned(),
            ));
        };
        let raw = decode_base64url_no_pad(payload)?;
        let wire: WireCursorSet = serde_json::from_slice(&raw)
            .map_err(|e| FeedError::InvalidRequest(format!("invalid CursorSet payload: {e}")))?;
        wire.into_domain()
    }
}

#[derive(Serialize, Deserialize)]
struct WireCursorSet {
    #[serde(default)]
    p: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    h: BTreeMap<String, Vec<WireSegment>>,
}

#[derive(Serialize, Deserialize)]
struct WireSegment {
    min: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max: Option<String>,
    pos: u64,
}

impl WireCursorSet {
    fn from_domain(set: &CursorSet) -> Self {
        let p = set
            .partitions
            .iter()
            .map(|(pid, pos)| (pid.clone(), pos.0))
            .collect();
        let h = set
            .handoff
            .iter()
            .map(|(pid, segs)| {
                let wire_segs = segs
                    .iter()
                    .map(|s| WireSegment {
                        min: encode_hex(&s.min_key_inclusive),
                        max: s.max_key_inclusive.as_deref().map(encode_hex),
                        pos: s.snapshot_position.0,
                    })
                    .collect();
                (pid.clone(), wire_segs)
            })
            .collect();
        Self { p, h }
    }

    fn into_domain(self) -> Result<CursorSet, FeedError> {
        let partitions = self
            .p
            .into_iter()
            .map(|(pid, pos)| (pid, LogPosition(pos)))
            .collect();
        let mut handoff = BTreeMap::new();
        for (pid, segs) in self.h {
            let mut decoded = Vec::with_capacity(segs.len());
            for seg in segs {
                let min_key_inclusive = decode_hex(&seg.min)
                    .map_err(|e| FeedError::InvalidRequest(format!("invalid handoff min: {e}")))?;
                let max_key_inclusive = seg
                    .max
                    .as_deref()
                    .map(decode_hex)
                    .transpose()
                    .map_err(|e| FeedError::InvalidRequest(format!("invalid handoff max: {e}")))?;
                decoded.push(HandoffSegment {
                    min_key_inclusive,
                    max_key_inclusive,
                    snapshot_position: LogPosition(seg.pos),
                });
            }
            handoff.insert(pid, decoded);
        }
        Ok(CursorSet {
            partitions,
            handoff,
        })
    }
}

fn encode_base64url_no_pad(bytes: &[u8], out: &mut String) {
    let (chunks, rem) = bytes.as_chunks::<3>();
    for chunk in chunks {
        let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
        out.push(B64URL_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[((n >> 6) & 0x3F) as usize] as char);
        out.push(B64URL_ALPHABET[(n & 0x3F) as usize] as char);
    }
    match rem {
        [a] => {
            let n = u32::from(*a) << 16;
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
        }
        [a, b] => {
            let n = (u32::from(*a) << 16) | (u32::from(*b) << 8);
            out.push(B64URL_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
            out.push(B64URL_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
            out.push(B64URL_ALPHABET[((n >> 6) & 0x3F) as usize] as char);
        }
        _ => {}
    }
}

fn decode_base64url_no_pad(input: &str) -> Result<Vec<u8>, FeedError> {
    if input.len() % 4 == 1 {
        return Err(FeedError::InvalidRequest(
            "invalid base64url length in cursor token".to_owned(),
        ));
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3 + 2);
    let mut i = 0;
    while i < bytes.len() {
        let rem = bytes.len() - i;
        let v0 = b64_val(bytes[i])?;
        let v1 = b64_val(bytes[i + 1])?;
        if rem == 2 && (v1 & 0x0F) != 0 {
            return Err(FeedError::InvalidRequest(
                "non-canonical base64url trailing bits in cursor token".to_owned(),
            ));
        }
        out.push((v0 << 2) | (v1 >> 4));
        if rem >= 3 {
            let v2 = b64_val(bytes[i + 2])?;
            if rem == 3 && (v2 & 0x03) != 0 {
                return Err(FeedError::InvalidRequest(
                    "non-canonical base64url trailing bits in cursor token".to_owned(),
                ));
            }
            out.push((v1 << 4) | (v2 >> 2));
            if rem >= 4 {
                let v3 = b64_val(bytes[i + 3])?;
                out.push((v2 << 6) | v3);
            }
        }
        i += 4;
    }
    Ok(out)
}

fn b64_val(byte: u8) -> Result<u8, FeedError> {
    match byte {
        b'A'..=b'Z' => Ok(byte - b'A'),
        b'a'..=b'z' => Ok(byte - b'a' + 26),
        b'0'..=b'9' => Ok(byte - b'0' + 52),
        b'-' => Ok(62),
        b'_' => Ok(63),
        _ => Err(FeedError::InvalidRequest(
            "invalid base64url character in cursor token".to_owned(),
        )),
    }
}
