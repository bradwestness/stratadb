//! Iceberg v2 single-value binary column statistics accumulator (`specs/Appendix D`).

use std::collections::BTreeMap;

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
        let bytes = val.as_bytes();
        self.lower_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if bytes < cur.as_slice() {
                    cur.clear();
                    cur.extend_from_slice(bytes);
                }
            })
            .or_insert_with(|| bytes.to_vec());
        self.upper_bounds
            .entry(field_id)
            .and_modify(|cur| {
                if bytes > cur.as_slice() {
                    cur.clear();
                    cur.extend_from_slice(bytes);
                }
            })
            .or_insert_with(|| bytes.to_vec());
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
