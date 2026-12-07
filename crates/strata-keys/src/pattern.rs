//! Hierarchical key pattern matching and skip-scan range planning.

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
/// Given a `current` key that failed a pattern match at some `Eq` level after a
/// wildcard, this constructs either:
/// - the exact target key prefix with the constrained level substituted (if the current
///   element is less than the desired value), or
/// - `exclusive_prefix_end(current[..=wildcard_level])` to jump straight to the next
///   distinct value at the nearest preceding wildcard level.
pub fn next_skip_seek_key(
    pattern: &KeyPattern,
    current: &KeyTuple,
) -> Result<Option<Bytes>, KeyError> {
    for (idx, pat) in pattern.0.iter().enumerate() {
        let PatternElem::Eq(target) = pat else {
            continue;
        };
        let Some(cur_elem) = current.0.get(idx) else {
            return Ok(None);
        };
        if cur_elem < target {
            // Keep prefix up to `idx` and jump directly to `target` at level `idx`.
            let mut prefix = current.0[..idx].to_vec();
            prefix.push(target.clone());
            return Ok(Some(encode_tuple(&prefix)?));
        }
        if cur_elem > target {
            // Find nearest preceding wildcard level and jump past its current subtree.
            let prev_any = pattern.0[..idx]
                .iter()
                .rposition(|p| matches!(p, PatternElem::Any));
            return match prev_any {
                Some(wild_idx) => Ok(Some(exclusive_prefix_end(&current.0[..=wild_idx])?)),
                None => Ok(None),
            };
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    #[test]
    fn plans_exact_prefix_and_skip_scan_queries() {
        let dev = Uuid::nil();
        let exact = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .eq(KeyElement::str("dc-01"))
            .eq(KeyElement::str("rack-04"))
            .eq(KeyElement::str("sensor"))
            .eq(KeyElement::Uuid(dev));
        assert!(matches!(
            plan_pattern(&exact, 5).expect("plan"),
            RangePlan::Exact { .. }
        ));

        let prefix = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .eq(KeyElement::str("dc-01"))
            .any()
            .any()
            .any();
        assert!(matches!(
            plan_pattern(&prefix, 5).expect("plan"),
            RangePlan::Prefix { end: Some(_), .. }
        ));

        let skip = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .any()
            .eq(KeyElement::str("rack-04"))
            .eq(KeyElement::str("sensor"))
            .any();
        match plan_pattern(&skip, 5).expect("plan") {
            RangePlan::SkipScan { skip_levels, .. } => assert_eq!(skip_levels, vec![1]),
            other => panic!("expected SkipScan, got {other:?}"),
        }
    }

    #[test]
    fn skip_scan_seeks_match_full_scan_oracle() {
        let keys = [
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("dc-01"),
                KeyElement::str("rack-01"),
                KeyElement::str("sensor"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("dc-01"),
                KeyElement::str("rack-04"),
                KeyElement::str("fan"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("dc-01"),
                KeyElement::str("rack-04"),
                KeyElement::str("sensor"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("dc-01"),
                KeyElement::str("rack-09"),
                KeyElement::str("sensor"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("dc-02"),
                KeyElement::str("rack-02"),
                KeyElement::str("sensor"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("dc-02"),
                KeyElement::str("rack-04"),
                KeyElement::str("sensor"),
            ]),
            KeyTuple::new([
                KeyElement::str("us-west"),
                KeyElement::str("dc-03"),
                KeyElement::str("rack-05"),
                KeyElement::str("sensor"),
            ]),
        ];
        let encoded: Vec<(Bytes, KeyTuple)> = keys
            .iter()
            .map(|k| (k.encode().expect("encode"), k.clone()))
            .collect();

        let pattern = KeyPattern::new()
            .eq(KeyElement::str("us-west"))
            .any()
            .eq(KeyElement::str("rack-04"))
            .eq(KeyElement::str("sensor"));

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
        assert_eq!(results.len(), 2);
    }
}
