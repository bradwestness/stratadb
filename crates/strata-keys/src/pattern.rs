//! Hierarchical key pattern matching and skip-scan range planning.

use std::cmp::Ordering;

use bytes::Bytes;

use crate::codec::{KeyElement, KeyError, KeyTuple, encode_tuple, exclusive_prefix_end};

/// One level constraint inside a [`KeyPattern`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PatternElem {
    /// Exact match on this tuple level.
    Eq(KeyElement),
    /// Match any value at this level (triggers skip-scan if followed by an `Eq`).
    Any,
}

/// Pattern matched against hierarchical key tuples.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyPattern(pub Vec<PatternElem>);

impl KeyPattern {
    /// Creates an empty pattern.
    #[must_use]
    pub fn new() -> Self {
        Self(Vec::new())
    }

    /// Appends an exact-match constraint.
    #[must_use]
    pub fn eq(mut self, elem: KeyElement) -> Self {
        self.0.push(PatternElem::Eq(elem));
        self
    }

    /// Appends a wildcard constraint (`*`).
    #[must_use]
    pub fn any(mut self) -> Self {
        self.0.push(PatternElem::Any);
        self
    }

    /// Checks whether `tuple` matches every constraint in this pattern.
    #[must_use]
    pub fn matches(&self, tuple: &KeyTuple) -> bool {
        if tuple.len() < self.0.len() {
            return false;
        }
        self.0.iter().enumerate().all(|(idx, pat)| match pat {
            PatternElem::Any => true,
            PatternElem::Eq(expected) => &tuple.0[idx] == expected,
        })
    }
}

/// Execution plan derived from a [`KeyPattern`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RangePlan {
    /// Full key exact point lookup (all `key_levels` constrained with `Eq`).
    Exact { key: Bytes },
    /// Single contiguous prefix scan `[start, end)` (`end = None` means unbounded full scan).
    Prefix { start: Bytes, end: Option<Bytes> },
    /// Wildcard before an exact level: scan `[start, end)` while seeking past non-matching subtrees.
    SkipScan {
        start: Bytes,
        end: Option<Bytes>,
        /// Level indices containing `Any` that precede at least one `Eq`.
        skip_levels: Vec<usize>,
    },
}

/// Compiles a [`KeyPattern`] into a [`RangePlan`] for a keyspace with `total_levels` key levels.
pub fn plan_pattern(pattern: &KeyPattern, total_levels: usize) -> Result<RangePlan, KeyError> {
    // Validate every Eq element (including post-wildcard levels) and ensure the
    // shortest possible matching tuple fits within MAX_ENCODED_KEY_BYTES.
    let min_tuple: Vec<KeyElement> = pattern
        .0
        .iter()
        .map(|elem| match elem {
            PatternElem::Eq(v) => v.clone(),
            PatternElem::Any => KeyElement::Null,
        })
        .collect();
    encode_tuple(&min_tuple)?;

    let mut leading_eq = Vec::new();
    let mut first_any = None;
    for (idx, elem) in pattern.0.iter().enumerate() {
        match elem {
            PatternElem::Eq(v) if first_any.is_none() => leading_eq.push(v.clone()),
            PatternElem::Any if first_any.is_none() => first_any = Some(idx),
            PatternElem::Eq(_) | PatternElem::Any => {}
        }
    }

    if first_any.is_none() && leading_eq.len() == total_levels && total_levels > 0 {
        return Ok(RangePlan::Exact {
            key: encode_tuple(&leading_eq)?,
        });
    }

    let (start, end) = if leading_eq.is_empty() {
        (Bytes::new(), None)
    } else {
        (
            encode_tuple(&leading_eq)?,
            Some(exclusive_prefix_end(&leading_eq)?),
        )
    };

    let last_eq = pattern
        .0
        .iter()
        .rposition(|elem| matches!(elem, PatternElem::Eq(_)));

    let skip_levels: Vec<usize> = match last_eq {
        Some(last_eq_idx) => pattern
            .0
            .iter()
            .enumerate()
            .filter_map(|(idx, elem)| {
                (idx < last_eq_idx && matches!(elem, PatternElem::Any)).then_some(idx)
            })
            .collect(),
        None => Vec::new(),
    };

    if skip_levels.is_empty() {
        Ok(RangePlan::Prefix { start, end })
    } else {
        Ok(RangePlan::SkipScan {
            start,
            end,
            skip_levels,
        })
    }
}

/// Computes the next seek target key when a skip-scan encounters a non-matching tuple.
///
/// Given a `current` key that failed a pattern match (either because `current` is shorter
/// than `pattern` or because an `Eq` level diverged), this constructs either:
/// - the smallest matching tuple strictly greater than `current` (filling remaining `Any`
///   levels with `KeyElement::Null` and `Eq` levels with their target values), or
/// - `exclusive_prefix_end(current[..=wildcard_level])` to jump straight to the next
///   distinct value at the nearest preceding wildcard level when `cur_elem > target` or
///   when no valid stored key (`<= MAX_ENCODED_KEY_BYTES`) can match under that prefix.
pub fn next_skip_seek_key(
    pattern: &KeyPattern,
    current: &KeyTuple,
) -> Result<Option<Bytes>, KeyError> {
    for (idx, pat) in pattern.0.iter().enumerate() {
        let Some(cur_elem) = current.0.get(idx) else {
            return build_min_matching_seek(pattern, current, current.0.len());
        };
        let PatternElem::Eq(target) = pat else {
            continue;
        };
        match cur_elem.cmp(target) {
            Ordering::Less => return build_min_matching_seek(pattern, current, idx),
            Ordering::Greater => return skip_past_wildcard(pattern, current, idx),
            Ordering::Equal => {}
        }
    }
    Ok(None)
}

fn build_min_matching_seek(
    pattern: &KeyPattern,
    current: &KeyTuple,
    diverge_idx: usize,
) -> Result<Option<Bytes>, KeyError> {
    let mut seek = Vec::with_capacity(pattern.0.len());
    seek.extend_from_slice(&current.0[..diverge_idx]);
    for pat in &pattern.0[diverge_idx..] {
        match pat {
            PatternElem::Eq(v) => seek.push(v.clone()),
            PatternElem::Any => seek.push(KeyElement::Null),
        }
    }
    match encode_tuple(&seek) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(KeyError::TooLarge { .. }) => skip_past_wildcard(pattern, current, diverge_idx),
        Err(err) => Err(err),
    }
}

fn skip_past_wildcard(
    pattern: &KeyPattern,
    current: &KeyTuple,
    before_idx: usize,
) -> Result<Option<Bytes>, KeyError> {
    let prev_any = pattern.0[..before_idx]
        .iter()
        .rposition(|p| matches!(p, PatternElem::Any));
    match prev_any {
        Some(wild_idx) => Ok(Some(exclusive_prefix_end(&current.0[..=wild_idx])?)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    #[test]
    fn plans_exact_prefix_and_skip_scan_queries() {
        let order_id = Uuid::nil();
        let exact = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .eq(KeyElement::str("cust-alfki"))
            .eq(KeyElement::Uuid(order_id))
            .eq(KeyElement::str("line-001"));
        assert!(matches!(
            plan_pattern(&exact, 4).expect("plan"),
            RangePlan::Exact { .. }
        ));

        let prefix = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .eq(KeyElement::str("cust-alfki"))
            .any()
            .any();
        assert!(matches!(
            plan_pattern(&prefix, 4).expect("plan"),
            RangePlan::Prefix { end: Some(_), .. }
        ));

        let skip = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .any()
            .any()
            .eq(KeyElement::str("header"));
        match plan_pattern(&skip, 4).expect("plan") {
            RangePlan::SkipScan { skip_levels, .. } => assert_eq!(skip_levels, vec![1, 2]),
            other => panic!("expected SkipScan, got {other:?}"),
        }
    }

    #[test]
    fn skip_scan_seeks_match_full_scan_oracle() {
        let keys = [
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("order-1001"),
                KeyElement::str("header"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("order-1001"),
                KeyElement::str("line-001"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("order-1001"),
                KeyElement::str("line-002"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("order-1002"),
                KeyElement::str("header"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-anatr"),
                KeyElement::str("order-2001"),
                KeyElement::str("header"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-anatr"),
                KeyElement::str("order-2001"),
                KeyElement::str("line-001"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-anton"),
                KeyElement::str("order-3001"),
                KeyElement::str("line-001"),
            ]),
        ];
        let encoded: Vec<(Bytes, KeyTuple)> = keys
            .iter()
            .map(|k| (k.encode().expect("encode"), k.clone()))
            .collect();

        let pattern = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .any()
            .any()
            .eq(KeyElement::str("header"));

        let expected: Vec<KeyTuple> = keys
            .iter()
            .filter(|k| pattern.matches(k))
            .cloned()
            .collect();

        // Simulate skip-scan iterator using binary search over sorted keys.
        let mut results = Vec::new();
        let mut cursor = 0usize;
        while cursor < encoded.len() {
            let (_, ref tuple) = encoded[cursor];
            if pattern.matches(tuple) {
                results.push(tuple.clone());
                cursor += 1;
            } else if let Some(seek_key) = next_skip_seek_key(&pattern, tuple).expect("seek") {
                let next_idx = encoded.partition_point(|(k, _)| k < &seek_key);
                assert!(next_idx > cursor, "skip-scan seek must strictly advance");
                cursor = next_idx;
            } else {
                break;
            }
        }

        assert_eq!(results, expected);
        assert_eq!(results.len(), 3);
    }

    fn run_skip_scan_against_oracle(keys: &[KeyTuple], pattern: &KeyPattern) -> Vec<KeyTuple> {
        let mut encoded: Vec<(Bytes, KeyTuple)> = keys
            .iter()
            .map(|k| (k.encode().expect("encode"), k.clone()))
            .collect();
        encoded.sort_by(|a, b| a.0.cmp(&b.0));

        let expected: Vec<KeyTuple> = encoded
            .iter()
            .filter(|(_, k)| pattern.matches(k))
            .map(|(_, k)| k.clone())
            .collect();

        let mut results = Vec::new();
        let mut cursor = 0usize;
        while cursor < encoded.len() {
            let (_, ref tuple) = encoded[cursor];
            if pattern.matches(tuple) {
                results.push(tuple.clone());
                cursor += 1;
            } else if let Some(seek_key) = next_skip_seek_key(pattern, tuple).expect("seek") {
                let next_idx = encoded.partition_point(|(k, _)| k < &seek_key);
                assert!(next_idx > cursor, "skip-scan seek must strictly advance");
                cursor = next_idx;
            } else {
                break;
            }
        }

        assert_eq!(results, expected);
        results
    }

    #[test]
    fn skip_scan_handles_shorter_prefix_tuples_and_trailing_wildcards() {
        let keys = [
            KeyTuple::new([KeyElement::str("us-west")]),
            KeyTuple::new([KeyElement::str("us-west"), KeyElement::str("cust-alfki")]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("order-1001"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("order-1001"),
                KeyElement::str("header"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("header"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-alfki"),
                KeyElement::str("header"),
                KeyElement::str("line-1"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-anatr"),
                KeyElement::str("order-2001"),
                KeyElement::str("header"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("cust-anatr"),
                KeyElement::str("header"),
                KeyElement::Null,
            ]),
        ];

        // Pattern ending in Eq with shorter parent tuples in the range.
        let pat_eq_end = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .any()
            .any()
            .eq(KeyElement::str("header"));
        let found = run_skip_scan_against_oracle(&keys, &pat_eq_end);
        assert_eq!(found.len(), 2);

        // Pattern ending in Any after an Eq (still planned as SkipScan).
        let pat_trailing_any = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .any()
            .eq(KeyElement::str("header"))
            .any();
        assert!(matches!(
            plan_pattern(&pat_trailing_any, 4).expect("plan"),
            RangePlan::SkipScan { .. }
        ));
        let found_trailing = run_skip_scan_against_oracle(&keys, &pat_trailing_any);
        assert_eq!(found_trailing.len(), 2);

        // Pattern with only leading Eq + trailing Any when parent tuple precedes children.
        let pat_prefix_any = KeyPattern::new().eq(KeyElement::str("us-west")).any();
        let found_prefix = run_skip_scan_against_oracle(&keys, &pat_prefix_any);
        assert_eq!(found_prefix.len(), keys.len() - 1);
    }

    #[test]
    fn skip_scan_skips_subtree_when_synthetic_seek_exceeds_max_key_bytes() {
        let target = KeyElement::str("z".repeat(600));
        let keys = [
            // Shorter prefix tuple whose extended seek exceeds 1024 bytes.
            KeyTuple::new([KeyElement::str("a".repeat(700))]),
            // cur_elem < target where prefix + target exceeds 1024 bytes.
            KeyTuple::new([KeyElement::str("a".repeat(700)), KeyElement::str("b")]),
            // Valid matching key after the long wildcard subtree.
            KeyTuple::new([KeyElement::str("c"), target.clone()]),
            KeyTuple::new([
                KeyElement::str("d"),
                target.clone(),
                KeyElement::str("extra"),
            ]),
        ];

        let pattern = KeyPattern::new().any().eq(target);
        assert!(matches!(
            plan_pattern(&pattern, 2).expect("plan"),
            RangePlan::SkipScan { .. }
        ));
        let found = run_skip_scan_against_oracle(&keys, &pattern);
        assert_eq!(found.len(), 2);
    }

    #[test]
    fn plan_pattern_validates_post_wildcard_eq_constraints() {
        let nan_pat = KeyPattern::new().any().eq(KeyElement::Float64(f64::NAN));
        assert_eq!(plan_pattern(&nan_pat, 2), Err(KeyError::NanFloat));

        let huge_pat = KeyPattern::new()
            .any()
            .eq(KeyElement::str("x".repeat(1024)));
        assert!(matches!(
            plan_pattern(&huge_pat, 2),
            Err(KeyError::TooLarge { .. })
        ));
    }
}
