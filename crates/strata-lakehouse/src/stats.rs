//! Iceberg v2 single-value binary column statistics accumulator (`specs/Appendix D`).

use std::collections::BTreeMap;

/// Maximum Unicode scalar values retained in Iceberg string column min/max bounds
/// (matching the Apache Iceberg v2 default `truncate(16)` metrics policy so multi-megabyte
/// JSON documents are never embedded verbatim into Avro manifest files).
const MAX_STRING_BOUND_CHARS: usize = 16;

/// Truncates `val` to at most `MAX_STRING_BOUND_CHARS` Unicode scalar values for a sound lower bound.
fn truncate_lower_bound(val: &str) -> &[u8] {
    match val.char_indices().nth(MAX_STRING_BOUND_CHARS) {
        Some((idx, _)) => &val.as_bytes()[..idx],
        None => val.as_bytes(),
    }
}

/// Truncates `val` to at most `MAX_STRING_BOUND_CHARS` Unicode scalar values and increments the
/// final scalar (per Apache Iceberg v2 `truncate_upper`) so the resulting bound is `>= val`.
/// Returns `None` when `val` exceeds the limit and cannot be incremented cleanly.
fn truncate_upper_bound(val: &str) -> Option<Vec<u8>> {
    let Some((idx, _)) = val.char_indices().nth(MAX_STRING_BOUND_CHARS) else {
        return Some(val.as_bytes().to_vec());
    };
    let prefix = &val[..idx];
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(ch) = chars.pop() {
        let next_u32 = u32::from(ch).checked_add(1)?;
        let candidate = if (0xD800..=0xDFFF).contains(&next_u32) {
            char::from_u32(0xE000)
        } else {
            char::from_u32(next_u32)
        };
        if let Some(inc) = candidate {
            chars.push(inc);
            let s: String = chars.into_iter().collect();
            return Some(s.into_bytes());
        }
    }
    None
}

/// Accumulates per-column value counts, null counts, and Iceberg binary min/max bounds.
#[derive(Default)]
pub(crate) struct StatsAccum {
    pub(crate) value_counts: BTreeMap<i32, i64>,
    pub(crate) null_value_counts: BTreeMap<i32, i64>,
    pub(crate) lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub(crate) upper_bounds: BTreeMap<i32, Vec<u8>>,
}

impl StatsAccum {
    pub(crate) fn record_null(&mut self, field_id: i32) {
        *self.value_counts.entry(field_id).or_insert(0) += 1;
        *self.null_value_counts.entry(field_id).or_insert(0) += 1;
    }

    pub(crate) fn record_non_null(&mut self, field_id: i32) {
        *self.value_counts.entry(field_id).or_insert(0) += 1;
        self.null_value_counts.entry(field_id).or_insert(0);
    }

    pub(crate) fn record_str(&mut self, field_id: i32, val: &str) {
        self.record_non_null(field_id);
        let lower = truncate_lower_bound(val);
        self.lower_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if lower < cur.as_slice() {
                    cur.clear();
                    cur.extend_from_slice(lower);
                }
            })
            .or_insert_with(|| lower.to_vec());
        if let Some(upper) = truncate_upper_bound(val) {
            self.upper_bounds
                .entry(field_id)
                .and_modify(|cur| {
                    if upper.as_slice() > cur.as_slice() {
                        cur.clone_from(&upper);
                    }
                })
                .or_insert(upper);
        } else {
            self.upper_bounds.remove(&field_id);
        }
    }

    pub(crate) fn record_i64(&mut self, field_id: i32, val: i64) {
        self.record_non_null(field_id);
        let enc = val.to_le_bytes().to_vec();
        self.lower_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if let Ok(arr) = <[u8; 8]>::try_from(cur.as_slice())
                    && val < i64::from_le_bytes(arr)
                {
                    cur.clone_from(&enc);
                }
            })
            .or_insert_with(|| enc.clone());
        self.upper_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if let Ok(arr) = <[u8; 8]>::try_from(cur.as_slice())
                    && val > i64::from_le_bytes(arr)
                {
                    cur.clone_from(&enc);
                }
            })
            .or_insert(enc);
    }

    pub(crate) fn record_f64(&mut self, field_id: i32, val: f64) {
        self.record_non_null(field_id);
        if val.is_nan() {
            return;
        }
        let enc = val.to_le_bytes().to_vec();
        self.lower_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if let Ok(arr) = <[u8; 8]>::try_from(cur.as_slice())
                    && val < f64::from_le_bytes(arr)
                {
                    cur.clone_from(&enc);
                }
            })
            .or_insert_with(|| enc.clone());
        self.upper_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if let Ok(arr) = <[u8; 8]>::try_from(cur.as_slice())
                    && val > f64::from_le_bytes(arr)
                {
                    cur.clone_from(&enc);
                }
            })
            .or_insert(enc);
    }

    pub(crate) fn record_bool(&mut self, field_id: i32, val: bool) {
        self.record_non_null(field_id);
        let b = u8::from(val);
        self.lower_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if cur.first().is_some_and(|&prev| b < prev) {
                    cur[0] = b;
                }
            })
            .or_insert_with(|| vec![b]);
        self.upper_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if cur.first().is_some_and(|&prev| b > prev) {
                    cur[0] = b;
                }
            })
            .or_insert_with(|| vec![b]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_str_truncates_multi_megabyte_values_to_sound_16_char_iceberg_bounds() {
        let mut stats = StatsAccum::default();
        let big = format!("abcdefghijklmnopq{}", "z".repeat(4096));
        stats.record_str(1, &big);
        let lo = std::str::from_utf8(&stats.lower_bounds[&1]).expect("utf8 lo");
        let hi = std::str::from_utf8(&stats.upper_bounds[&1]).expect("utf8 hi");
        assert_eq!(lo, "abcdefghijklmnop");
        assert_eq!(hi, "abcdefghijklmnoq");
        assert!(lo <= big.as_str());
        assert!(hi >= big.as_str());
    }
}
