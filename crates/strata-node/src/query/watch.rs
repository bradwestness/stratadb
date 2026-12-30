//! Deterministic live-query (`Watch`) transition classifier (`ENTERED` / `UPDATED` / `LEFT`).

use strata_keys::KeyTuple;

use crate::cel::{CelMatch, CelProgram};
use crate::doc::ScanPattern;

/// Membership transition for a document with respect to a live query (`pattern` + `filter_cel`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchTransition {
    /// Document did not previously match (or did not exist) and now matches.
    Entered,
    /// Document matched before the mutation and still matches afterward.
    Updated,
    /// Document matched before the mutation and no longer matches (deleted, expired, or edited out).
    Left,
}

/// Evaluates whether an initial snapshot document matches a `Watch` query's `pattern` and optional
/// `filter_cel`.
#[must_use]
pub fn matches_initial_watch(
    pattern: &ScanPattern,
    filter: Option<&CelProgram>,
    key: &KeyTuple,
    doc_json: &[u8],
) -> bool {
    pattern.matches_tuple(key) && eval_optional_cel(filter, doc_json, key)
}

/// Classifies a committed mutation into `ENTERED`, `UPDATED`, `LEFT`, or `None` (irrelevant).
#[must_use]
pub fn classify_watch_transition(
    pattern: &ScanPattern,
    filter: Option<&CelProgram>,
    key: &KeyTuple,
    is_delete: bool,
    old_json: Option<&[u8]>,
    new_json: Option<&[u8]>,
) -> Option<WatchTransition> {
    if !pattern.matches_tuple(key) {
        return None;
    }
    let old_matches = old_json.is_some_and(|bytes| eval_optional_cel(filter, bytes, key));
    let new_matches =
        !is_delete && new_json.is_some_and(|bytes| eval_optional_cel(filter, bytes, key));

    match (old_matches, new_matches) {
        (false, true) => Some(WatchTransition::Entered),
        (true, true) => Some(WatchTransition::Updated),
        (true, false) => Some(WatchTransition::Left),
        (false, false) => None,
    }
}

fn eval_optional_cel(filter: Option<&CelProgram>, doc_json: &[u8], key: &KeyTuple) -> bool {
    match filter {
        None => true,
        Some(program) => program.eval_bool(doc_json, key) == CelMatch::Matched,
    }
}

#[cfg(test)]
mod tests {
    use strata_keys::{KeyElement, KeyTuple};

    use crate::doc::{ScanComponent, ScanPattern};

    use super::*;

    #[test]
    fn watch_transitions_cover_enter_update_leave_delete_and_pattern_mismatch() {
        let pattern = ScanPattern {
            components: vec![
                ScanComponent::Exact(KeyElement::str("electronics")),
                ScanComponent::Any,
                ScanComponent::Exact(KeyElement::str("acoustix")),
            ],
        };
        let cel = CelProgram::compile("doc.stock <= 5").expect("compile cel");

        let matching_key = KeyTuple::new(vec![
            KeyElement::str("electronics"),
            KeyElement::str("audio"),
            KeyElement::str("acoustix"),
        ]);
        let other_key = KeyTuple::new(vec![
            KeyElement::str("home"),
            KeyElement::str("audio"),
            KeyElement::str("acoustix"),
        ]);

        // Unmatched key is ignored even when doc matches CEL.
        assert_eq!(
            classify_watch_transition(
                &pattern,
                Some(&cel),
                &other_key,
                false,
                None,
                Some(br#"{"stock":2}"#),
            ),
            None
        );

        // Insert with stock=10 doesn't match CEL -> None.
        assert_eq!(
            classify_watch_transition(
                &pattern,
                Some(&cel),
                &matching_key,
                false,
                None,
                Some(br#"{"stock":10}"#),
            ),
            None
        );

        // Update stock 10 -> 4 crosses into filter -> Entered.
        assert_eq!(
            classify_watch_transition(
                &pattern,
                Some(&cel),
                &matching_key,
                false,
                Some(br#"{"stock":10}"#),
                Some(br#"{"stock":4}"#),
            ),
            Some(WatchTransition::Entered)
        );

        // Update stock 4 -> 2 stays in filter -> Updated.
        assert_eq!(
            classify_watch_transition(
                &pattern,
                Some(&cel),
                &matching_key,
                false,
                Some(br#"{"stock":4}"#),
                Some(br#"{"stock":2}"#),
            ),
            Some(WatchTransition::Updated)
        );

        // Update stock 2 -> 9 exits filter -> Left.
        assert_eq!(
            classify_watch_transition(
                &pattern,
                Some(&cel),
                &matching_key,
                false,
                Some(br#"{"stock":2}"#),
                Some(br#"{"stock":9}"#),
            ),
            Some(WatchTransition::Left)
        );

        // Delete while stock=2 -> Left.
        assert_eq!(
            classify_watch_transition(
                &pattern,
                Some(&cel),
                &matching_key,
                true,
                Some(br#"{"stock":2}"#),
                None,
            ),
            Some(WatchTransition::Left)
        );

        // Delete while stock=9 (never matched) -> None.
        assert_eq!(
            classify_watch_transition(
                &pattern,
                Some(&cel),
                &matching_key,
                true,
                Some(br#"{"stock":9}"#),
                None,
            ),
            None
        );
    }
}
