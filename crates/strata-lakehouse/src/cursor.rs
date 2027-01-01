//! Cursor-token fencing preconditions and monotonic StrataDB `v1.` `CursorSet` merging.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;

const TOKEN_PREFIX: &str = "v1.";
const MAX_CURSOR_TOKEN_BYTES: usize = 64 * 1024;
const B64URL_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Precondition checked against the table's persisted `cursor_token` on every CAS commit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum CursorCondition {
    /// Allow concurrent appends without fencing on a specific prior cursor.
    ///
    /// When both the existing and incoming tokens decode as StrataDB `"v1.<base64url>"`
    /// `CursorSet` tokens, per-partition positions are merged monotonically (`max`) so a late
    /// CAS retry never regresses `cursor_token` backwards.
    #[default]
    Any,
    /// Require the table's current `cursor_token` to equal the expected value before committing.
    ///
    /// If another writer has already advanced `cursor_token`, the commit aborts immediately with
    /// [`LakehouseError::CommitConflict`] instead of retrying and duplicating overlapping batches
    /// or initial snapshots.
    Expected(Option<String>),
}

/// Verifies `current` satisfies `condition`, returning [`LakehouseError::CommitConflict`] on mismatch.
pub(crate) fn check_cursor_condition(
    current: Option<&str>,
    condition: &CursorCondition,
) -> Result<(), LakehouseError> {
    if let CursorCondition::Expected(expected) = condition
        && current != expected.as_deref()
    {
        return Err(LakehouseError::CommitConflict(format!(
            "cursor_token changed concurrently (expected {:?}, found {:?})",
            expected.as_deref(),
            current
        )));
    }
    Ok(())
}

/// Resolves the next persisted `cursor_token` from `prev` and `next` under `condition`.
pub(crate) fn resolve_next_cursor(
    prev: Option<&str>,
    next: Option<&str>,
    condition: &CursorCondition,
) -> Result<Option<String>, LakehouseError> {
    check_cursor_condition(prev, condition)?;
    match condition {
        CursorCondition::Expected(_) => Ok(next
            .map(ToOwned::to_owned)
            .or_else(|| prev.map(ToOwned::to_owned))),
        CursorCondition::Any => Ok(merge_cursor_tokens(prev, next)),
    }
}

/// Monotonically merges two optional cursor tokens.
///
/// When both decode as StrataDB `"v1.<base64url>"` `CursorSet` tokens, keeps the maximum
/// position for every partition and prunes handoff segments already covered by the merged
/// position. Falls back to `next` for non-`CursorSet` opaque tokens.
#[must_use]
pub(crate) fn merge_cursor_tokens(prev: Option<&str>, next: Option<&str>) -> Option<String> {
    match (prev, next) {
        (None, None) => None,
        (Some(p), None) => Some(p.to_owned()),
        (None, Some(n)) => Some(n.to_owned()),
        (Some(p), Some(n)) if p == n => Some(n.to_owned()),
        (Some(p), Some(n)) => {
            if let (Some(prev_set), Some(next_set)) =
                (decode_wire_cursor_set(p), decode_wire_cursor_set(n))
            {
                let merged = merge_wire_cursor_sets(&prev_set, &next_set);
                if let Some(encoded) = encode_wire_cursor_set(&merged) {
                    return Some(encoded);
                }
            }
            Some(n.to_owned())
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WireCursorSet {
    #[serde(default)]
    p: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    h: BTreeMap<String, Vec<WireSegment>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WireSegment {
    min: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max: Option<String>,
    pos: u64,
}

fn merge_wire_cursor_sets(prev: &WireCursorSet, next: &WireCursorSet) -> WireCursorSet {
    let mut partitions = prev.p.clone();
    for (pid, pos) in &next.p {
        let entry = partitions.entry(pid.clone()).or_insert(0);
        *entry = (*entry).max(*pos);
    }

    let mut handoff = BTreeMap::new();
    for (pid, &merged_pos) in &partitions {
        let prev_pos = prev.p.get(pid).copied().unwrap_or(0);
        let next_pos = next.p.get(pid).copied().unwrap_or(0);
        let chosen = if next_pos >= prev_pos {
            next.h.get(pid).or_else(|| prev.h.get(pid))
        } else {
            prev.h.get(pid).or_else(|| next.h.get(pid))
        };
        if let Some(segs) = chosen {
            let still_active = segs
                .iter()
                .map(|s| s.pos)
                .max()
                .is_some_and(|max_snap| merged_pos < max_snap);
            if still_active {
                handoff.insert(pid.clone(), segs.clone());
            }
        }
    }

    WireCursorSet {
        p: partitions,
        h: handoff,
    }
}

fn decode_wire_cursor_set(token: &str) -> Option<WireCursorSet> {
    if token.len() > MAX_CURSOR_TOKEN_BYTES {
        return None;
    }
    let payload = token.strip_prefix(TOKEN_PREFIX)?;
    let raw = decode_base64url_no_pad(payload)?;
    serde_json::from_slice(&raw).ok()
}

fn encode_wire_cursor_set(set: &WireCursorSet) -> Option<String> {
    let json = serde_json::to_vec(set).ok()?;
    let mut token = String::with_capacity(TOKEN_PREFIX.len() + json.len().div_ceil(3) * 4);
    token.push_str(TOKEN_PREFIX);
    encode_base64url_no_pad(&json, &mut token);
    Some(token)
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

fn decode_base64url_no_pad(input: &str) -> Option<Vec<u8>> {
    if input.len() % 4 == 1 {
        return None;
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3 + 2);
    let mut i = 0;
    while i < bytes.len() {
        let rem = bytes.len() - i;
        let v0 = b64_val(bytes[i])?;
        let v1 = b64_val(bytes[i + 1])?;
        if rem == 2 && (v1 & 0x0F) != 0 {
            return None;
        }
        out.push((v0 << 2) | (v1 >> 4));
        if rem >= 3 {
            let v2 = b64_val(bytes[i + 2])?;
            if rem == 3 && (v2 & 0x03) != 0 {
                return None;
            }
            out.push((v1 << 4) | (v2 >> 2));
            if rem >= 4 {
                let v3 = b64_val(bytes[i + 3])?;
                out.push((v2 << 6) | v3);
            }
        }
        i += 4;
    }
    Some(out)
}

fn b64_val(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) fn encode_positions_token(positions: &BTreeMap<String, u64>) -> String {
    encode_wire_cursor_set(&WireCursorSet {
        p: positions.clone(),
        h: BTreeMap::new(),
    })
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token_for(entries: &[(&str, u64)]) -> String {
        let p = entries
            .iter()
            .map(|(pid, pos)| ((*pid).to_owned(), *pos))
            .collect();
        encode_wire_cursor_set(&WireCursorSet {
            p,
            h: BTreeMap::new(),
        })
        .unwrap()
    }

    #[test]
    fn expected_condition_rejects_mismatched_cursor() {
        let tok_a = token_for(&[("p0", 100)]);
        let tok_b = token_for(&[("p0", 300)]);
        let tok_c = token_for(&[("p0", 150)]);
        let err = resolve_next_cursor(
            Some(&tok_b),
            Some(&tok_c),
            &CursorCondition::Expected(Some(tok_a)),
        )
        .unwrap_err();
        assert!(matches!(err, LakehouseError::CommitConflict(_)));
    }

    #[test]
    fn expected_condition_preserves_split_lineage_replacement() {
        let parent = token_for(&[("p0", 100)]);
        let children = token_for(&[("p0_l", 0), ("p0_r", 0)]);
        let out = resolve_next_cursor(
            Some(&parent),
            Some(&children),
            &CursorCondition::Expected(Some(parent.clone())),
        )
        .unwrap();
        assert_eq!(out.as_deref(), Some(children.as_str()));
    }

    #[test]
    fn any_condition_merges_valid_cursor_sets_monotonically() {
        let advanced = token_for(&[("p0", 300), ("p1", 50)]);
        let stale = token_for(&[("p0", 150), ("p2", 20)]);
        let merged = resolve_next_cursor(Some(&advanced), Some(&stale), &CursorCondition::Any)
            .unwrap()
            .unwrap();
        let decoded = decode_wire_cursor_set(&merged).unwrap();
        assert_eq!(decoded.p.get("p0"), Some(&300));
        assert_eq!(decoded.p.get("p1"), Some(&50));
        assert_eq!(decoded.p.get("p2"), Some(&20));
    }

    #[test]
    fn merge_prunes_satisfied_handoff_segments() {
        let with_handoff = encode_wire_cursor_set(&WireCursorSet {
            p: BTreeMap::from([("p0".to_owned(), 10)]),
            h: BTreeMap::from([(
                "p0".to_owned(),
                vec![WireSegment {
                    min: "00".to_owned(),
                    max: None,
                    pos: 20,
                }],
            )]),
        })
        .unwrap();
        let past_handoff = token_for(&[("p0", 25)]);
        let merged = merge_cursor_tokens(Some(&with_handoff), Some(&past_handoff)).unwrap();
        let decoded = decode_wire_cursor_set(&merged).unwrap();
        assert_eq!(decoded.p.get("p0"), Some(&25));
        assert!(decoded.h.is_empty());
    }
}
