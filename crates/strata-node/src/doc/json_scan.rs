//! RFC 6901 JSON Pointer parser and targeted byte-span path locator over UTF-8 JSON bytes.

use super::error::PatchError;
pub use super::json_lexer::MAX_JSON_DEPTH;
pub(crate) use super::json_lexer::{Span, validate_json_bytes, validate_json_bytes_with_depth};
use super::json_lexer::{json_string_equals, skip_string, skip_value, skip_ws, trim_trailing_ws};
use super::json_pointer::parse_array_index;
pub use super::json_pointer::{MAX_JSON_POINTER_BYTES, parse_json_pointer};

/// Container context of a located target value for in-place replacement, insertion, or removal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TargetKind {
    Root,
    ObjectMember {
        /// All ascending, disjoint byte spans needed to remove every occurrence of this member.
        remove_spans: Vec<Span>,
        /// Ascending, disjoint byte spans of earlier shadowed duplicate occurrences strictly
        /// preceding the matched `value_span`.
        earlier_remove_spans: Vec<Span>,
    },
    ArrayElement {
        remove_span: Span,
    },
}

/// Resolution result of walking a JSON Pointer through a UTF-8 JSON document byte slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PathLocation {
    /// Target exists at `value_span`.
    Found {
        value_span: Span,
        kind: TargetKind,
        /// Earlier shadowed duplicate member spans in ancestor objects strictly before the leaf.
        shadowed_removes: Vec<Span>,
    },
    /// Deepest existing container is an object; `missing_segments` contains 1+ missing keys.
    MissingInObject {
        insert_pos: usize,
        needs_leading_comma: bool,
        missing_segments: Vec<String>,
        shadowed_removes: Vec<Span>,
    },
    /// Parent is an array and the final segment is `"-"` or equals `len` (append position).
    ArrayAppend {
        insert_pos: usize,
        needs_leading_comma: bool,
        shadowed_removes: Vec<Span>,
    },
}

/// Walks `segments` through a validated UTF-8 JSON document in a single `O(N)` pass,
/// returning the exact byte location of the target or insertion point without building
/// a DOM tree or rescanning subtrees across nesting levels.
pub(crate) fn locate_path(doc: &[u8], segments: &[String]) -> Result<PathLocation, PatchError> {
    let root_start = skip_ws(doc, 0);
    let root_end = trim_trailing_ws(doc, root_start);
    if root_start >= root_end {
        return Err(PatchError::InvalidJson("empty JSON value".to_owned()));
    }
    if segments.is_empty() {
        return Ok(PathLocation::Found {
            value_span: Span {
                start: root_start,
                end: root_end,
            },
            kind: TargetKind::Root,
            shadowed_removes: Vec::new(),
        });
    }

    let mut shadowed_removes = Vec::new();
    let state = ScanState {
        depth: 0,
        need_end: false,
    };
    let (outcome, _) =
        scan_value_for_path(doc, root_start, segments, state, &mut shadowed_removes)?;
    let mut location = outcome?;
    set_shadowed_removes(&mut location, shadowed_removes);
    Ok(location)
}

type PathOutcome = Result<PathLocation, PatchError>;

#[derive(Clone, Copy)]
struct ScanState {
    depth: usize,
    need_end: bool,
}

struct ObjectMatch {
    item_start: usize,
    value_span: Span,
    comma_after: Option<usize>,
}

fn set_shadowed_removes(location: &mut PathLocation, removes: Vec<Span>) {
    match location {
        PathLocation::Found {
            shadowed_removes, ..
        }
        | PathLocation::MissingInObject {
            shadowed_removes, ..
        }
        | PathLocation::ArrayAppend {
            shadowed_removes, ..
        } => {
            *shadowed_removes = removes;
        }
    }
}

fn check_depth(depth: usize) -> Result<(), PatchError> {
    if depth > MAX_JSON_DEPTH {
        return Err(PatchError::InvalidJson(format!(
            "JSON nesting exceeds max depth {MAX_JSON_DEPTH}"
        )));
    }
    Ok(())
}

fn missing_in_object(
    insert_pos: usize,
    needs_leading_comma: bool,
    segments: &[String],
) -> PathLocation {
    PathLocation::MissingInObject {
        insert_pos,
        needs_leading_comma,
        missing_segments: segments.to_vec(),
        shadowed_removes: Vec::new(),
    }
}

fn scan_value_for_path(
    doc: &[u8],
    val_start: usize,
    segments: &[String],
    state: ScanState,
    shadowed_removes: &mut Vec<Span>,
) -> Result<(PathOutcome, usize), PatchError> {
    let Some(&ch) = doc.get(val_start) else {
        return Err(PatchError::InvalidJson("unexpected end of JSON".to_owned()));
    };
    let child_state = ScanState {
        depth: state.depth + 1,
        need_end: state.need_end,
    };
    match ch {
        b'{' => scan_object_for_path(
            doc,
            val_start,
            segments,
            child_state.depth,
            shadowed_removes,
        ),
        b'[' => scan_array_for_path(doc, val_start, segments, child_state, shadowed_removes),
        _ => {
            let end = if state.need_end {
                skip_value(doc, val_start, state.depth)?
            } else {
                val_start
            };
            let seg = &segments[0];
            Ok((
                Err(PatchError::TypeMismatch(format!(
                    "cannot traverse segment {seg:?} into non-container JSON value"
                ))),
                end,
            ))
        }
    }
}

fn scan_object_for_path(
    doc: &[u8],
    obj_start: usize,
    segments: &[String],
    depth: usize,
    shadowed_removes: &mut Vec<Span>,
) -> Result<(PathOutcome, usize), PatchError> {
    check_depth(depth)?;
    let pos = skip_ws(doc, obj_start + 1);
    if doc.get(pos) == Some(&b'}') {
        return Ok((Ok(missing_in_object(pos, false, segments)), pos + 1));
    }
    if segments.len() == 1 {
        return scan_object_leaf(doc, pos, segments, depth);
    }
    scan_object_branch(doc, pos, segments, depth, shadowed_removes)
}

fn read_object_member_header(
    doc: &[u8],
    pos: usize,
    target_key: &str,
) -> Result<(usize, usize, bool), PatchError> {
    let key_start = skip_ws(doc, pos);
    let key_end = skip_string(doc, key_start)?;
    let is_match = json_string_equals(&doc[key_start..key_end], target_key)?;
    let colon = skip_ws(doc, key_end);
    if doc.get(colon) != Some(&b':') {
        return Err(PatchError::InvalidJson("expected ':' in object".to_owned()));
    }
    Ok((key_start, skip_ws(doc, colon + 1), is_match))
}

fn scan_object_leaf(
    doc: &[u8],
    mut pos: usize,
    segments: &[String],
    depth: usize,
) -> Result<(PathOutcome, usize), PatchError> {
    let target_key = &segments[0];
    let mut matches: Vec<ObjectMatch> = Vec::new();
    let mut last_non_match_comma: Option<usize> = None;

    loop {
        let (key_start, val_start, is_match) = read_object_member_header(doc, pos, target_key)?;
        let val_end = skip_value(doc, val_start, depth)?;
        let after_val = skip_ws(doc, val_end);
        let comma_after = (doc.get(after_val) == Some(&b',')).then_some(after_val);

        if is_match {
            matches.push(ObjectMatch {
                item_start: key_start,
                value_span: Span {
                    start: val_start,
                    end: val_end,
                },
                comma_after,
            });
        } else {
            last_non_match_comma = comma_after;
        }

        if let Some(comma_pos) = comma_after {
            pos = comma_pos + 1;
        } else if doc.get(after_val) == Some(&b'}') {
            let outcome = if let Some(last) = matches.last() {
                let remove_spans = build_object_remove_spans(&matches, last_non_match_comma);
                let earlier_remove_spans = matches[..matches.len() - 1]
                    .iter()
                    .filter_map(|m| {
                        m.comma_after.map(|c| Span {
                            start: m.item_start,
                            end: c + 1,
                        })
                    })
                    .collect();
                Ok(PathLocation::Found {
                    value_span: last.value_span,
                    kind: TargetKind::ObjectMember {
                        remove_spans,
                        earlier_remove_spans,
                    },
                    shadowed_removes: Vec::new(),
                })
            } else {
                Ok(missing_in_object(after_val, true, segments))
            };
            return Ok((outcome, after_val + 1));
        } else {
            return Err(PatchError::InvalidJson(
                "expected ',' or '}' in object".to_owned(),
            ));
        }
    }
}

fn scan_object_branch(
    doc: &[u8],
    mut pos: usize,
    segments: &[String],
    depth: usize,
    shadowed_removes: &mut Vec<Span>,
) -> Result<(PathOutcome, usize), PatchError> {
    let target_key = &segments[0];
    let rest = &segments[1..];
    let mut saved_shadowed_len = shadowed_removes.len();
    let mut prev_match_span: Option<Span> = None;
    let mut last_outcome: Option<PathOutcome> = None;

    loop {
        let (key_start, val_start, is_match) = read_object_member_header(doc, pos, target_key)?;
        let val_end = if is_match {
            if let Some(prev_span) = prev_match_span {
                shadowed_removes.truncate(saved_shadowed_len);
                shadowed_removes.push(prev_span);
                saved_shadowed_len = shadowed_removes.len();
            }
            let child_state = ScanState {
                depth,
                need_end: true,
            };
            let (child_outcome, end) =
                scan_value_for_path(doc, val_start, rest, child_state, shadowed_removes)?;
            last_outcome = Some(child_outcome);
            end
        } else {
            skip_value(doc, val_start, depth)?
        };

        let after_val = skip_ws(doc, val_end);
        if doc.get(after_val) == Some(&b',') {
            if is_match {
                prev_match_span = Some(Span {
                    start: key_start,
                    end: after_val + 1,
                });
            }
            pos = after_val + 1;
        } else if doc.get(after_val) == Some(&b'}') {
            let outcome =
                last_outcome.unwrap_or_else(|| Ok(missing_in_object(after_val, true, segments)));
            return Ok((outcome, after_val + 1));
        } else {
            return Err(PatchError::InvalidJson(
                "expected ',' or '}' in object".to_owned(),
            ));
        }
    }
}

fn build_object_remove_spans(
    matches: &[ObjectMatch],
    last_non_match_comma: Option<usize>,
) -> Vec<Span> {
    let mut spans = Vec::with_capacity(matches.len() + 1);
    let mut remove_prev_comma = false;
    for item in matches {
        if let Some(comma_after) = item.comma_after {
            spans.push(Span {
                start: item.item_start,
                end: comma_after + 1,
            });
        } else {
            remove_prev_comma = last_non_match_comma.is_some();
            spans.push(Span {
                start: item.item_start,
                end: item.value_span.end,
            });
        }
    }
    if remove_prev_comma && let Some(comma) = last_non_match_comma {
        spans.push(Span {
            start: comma,
            end: comma + 1,
        });
        spans.sort_unstable_by_key(|s| s.start);
    }
    spans
}

fn scan_array_for_path(
    doc: &[u8],
    arr_start: usize,
    segments: &[String],
    state: ScanState,
    shadowed_removes: &mut Vec<Span>,
) -> Result<(PathOutcome, usize), PatchError> {
    check_depth(state.depth)?;
    let seg = &segments[0];
    let rest = &segments[1..];
    let want_index = match parse_array_index(seg) {
        Ok(idx) => idx,
        Err(err) => {
            let end = if state.need_end {
                skip_value(doc, arr_start, state.depth - 1)?
            } else {
                arr_start
            };
            return Ok((Err(err), end));
        }
    };

    let mut pos = skip_ws(doc, arr_start + 1);
    if doc.get(pos) == Some(&b']') {
        let outcome = array_end_outcome(want_index, 0, pos, seg, rest.is_empty(), false);
        return Ok((outcome, pos + 1));
    }

    let mut cur_index = 0_usize;
    let mut prev_comma: Option<usize> = None;
    loop {
        let val_start = skip_ws(doc, pos);
        if want_index == Some(cur_index) {
            return finish_array_match(doc, val_start, prev_comma, rest, state, shadowed_removes);
        }
        let val_end = skip_value(doc, val_start, state.depth)?;
        let after_val = skip_ws(doc, val_end);
        cur_index += 1;
        if doc.get(after_val) == Some(&b',') {
            prev_comma = Some(after_val);
            pos = after_val + 1;
        } else if doc.get(after_val) == Some(&b']') {
            let outcome =
                array_end_outcome(want_index, cur_index, after_val, seg, rest.is_empty(), true);
            return Ok((outcome, after_val + 1));
        } else {
            return Err(PatchError::InvalidJson(
                "expected ',' or ']' in array".to_owned(),
            ));
        }
    }
}

fn finish_array_match(
    doc: &[u8],
    val_start: usize,
    prev_comma: Option<usize>,
    rest: &[String],
    state: ScanState,
    shadowed_removes: &mut Vec<Span>,
) -> Result<(PathOutcome, usize), PatchError> {
    let (outcome, val_end) = if rest.is_empty() {
        let val_end = skip_value(doc, val_start, state.depth)?;
        let after_val = skip_ws(doc, val_end);
        let comma_after = (doc.get(after_val) == Some(&b',')).then_some(after_val);
        let remove_span = compute_array_remove_span(val_start, val_end, prev_comma, comma_after);
        let loc = PathLocation::Found {
            value_span: Span {
                start: val_start,
                end: val_end,
            },
            kind: TargetKind::ArrayElement { remove_span },
            shadowed_removes: Vec::new(),
        };
        (Ok(loc), val_end)
    } else {
        scan_value_for_path(doc, val_start, rest, state, shadowed_removes)?
    };

    if !state.need_end {
        return Ok((outcome, val_end));
    }
    let arr_end = skip_remaining_array(doc, val_end, state.depth)?;
    Ok((outcome, arr_end))
}

fn skip_remaining_array(doc: &[u8], mut val_end: usize, depth: usize) -> Result<usize, PatchError> {
    loop {
        let after_val = skip_ws(doc, val_end);
        match doc.get(after_val) {
            Some(b',') => {
                let next_start = skip_ws(doc, after_val + 1);
                val_end = skip_value(doc, next_start, depth)?;
            }
            Some(b']') => return Ok(after_val + 1),
            _ => {
                return Err(PatchError::InvalidJson(
                    "expected ',' or ']' in array".to_owned(),
                ));
            }
        }
    }
}

fn array_end_outcome(
    want_index: Option<usize>,
    len: usize,
    close_pos: usize,
    seg: &str,
    is_last: bool,
    needs_leading_comma: bool,
) -> PathOutcome {
    match want_index {
        Some(index) if index != len => Err(PatchError::IndexOutOfBounds { index, len }),
        _ if is_last => Ok(PathLocation::ArrayAppend {
            insert_pos: close_pos,
            needs_leading_comma,
            shadowed_removes: Vec::new(),
        }),
        _ => Err(PatchError::ParentNotFound(format!(
            "cannot traverse through array append segment {seg:?}"
        ))),
    }
}

fn compute_array_remove_span(
    val_start: usize,
    val_end: usize,
    comma_before: Option<usize>,
    comma_after: Option<usize>,
) -> Span {
    let start = comma_before.unwrap_or(val_start);
    let end = if comma_before.is_some() {
        val_end
    } else {
        comma_after.map_or(val_end, |c| c + 1)
    };
    Span { start, end }
}
