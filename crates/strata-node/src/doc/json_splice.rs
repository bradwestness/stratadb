//! Lazy UTF-8 JSON splicing engine for atomic `Patch` operations (`I13`).
//!
//! Supports `set`, `add`, `remove`, `replace`, `increment`, and `move` over RFC 6901 JSON
//! Pointers by splicing only the targeted byte ranges directly into UTF-8 JSON bytes.

use bytes::Bytes;

use super::error::PatchError;
use super::json_scan::{
    MAX_JSON_DEPTH, PathLocation, Span, TargetKind, locate_path, parse_json_pointer,
    validate_json_bytes, validate_json_bytes_with_depth,
};
use super::types::MAX_DOCUMENT_BYTES;

/// Numeric delta applied by [`PatchOp::Increment`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum IncrementDelta {
    Int(i64),
    Float(f64),
}

/// One atomic JSON-path patch operation applied in order on a UTF-8 JSON document (`I13`).
#[derive(Clone, Debug, PartialEq)]
pub enum PatchOp {
    /// Sets `path` to `value`, creating missing intermediate objects if needed.
    Set { path: String, value: Bytes },
    /// RFC 6902 `add`: sets object member, inserts into array at index or `"-"`, or replaces root.
    Add { path: String, value: Bytes },
    /// Removes the object member or array element at `path`.
    Remove { path: String },
    /// Replaces an existing value at `path` (fails if `path` does not exist).
    Replace { path: String, value: Bytes },
    /// Atomically increments a numeric value at `path`.
    Increment { path: String, delta: IncrementDelta },
    /// Moves an existing value from `from_path` to `to_path`.
    Move { from_path: String, to_path: String },
}

/// Applies a sequence of [`PatchOp`] mutations to UTF-8 JSON `doc` via lazy byte splicing,
/// enforcing [`MAX_DOCUMENT_BYTES`] at every step.
pub fn apply_patch_ops(doc: &Bytes, ops: &[PatchOp]) -> Result<Bytes, PatchError> {
    if doc.len() > MAX_DOCUMENT_BYTES {
        return Err(PatchError::DocumentTooLarge {
            size: doc.len(),
            limit: MAX_DOCUMENT_BYTES,
        });
    }
    let _ = validate_json_bytes(doc)?;
    let mut current = doc.clone();
    for op in ops {
        current = apply_one_op(&current, op)?;
    }
    Ok(current)
}

fn apply_one_op(doc: &Bytes, op: &PatchOp) -> Result<Bytes, PatchError> {
    match op {
        PatchOp::Set { path, value } => apply_set(doc, path, value),
        PatchOp::Add { path, value } => apply_add(doc, path, value),
        PatchOp::Remove { path } => apply_remove(doc, path),
        PatchOp::Replace { path, value } => apply_replace(doc, path, value),
        PatchOp::Increment { path, delta } => apply_increment(doc, path, *delta),
        PatchOp::Move { from_path, to_path } => apply_move(doc, from_path, to_path),
    }
}

fn validate_patch_value(value: &Bytes, target_depth: usize) -> Result<Span, PatchError> {
    if value.len() > MAX_DOCUMENT_BYTES {
        return Err(PatchError::DocumentTooLarge {
            size: value.len(),
            limit: MAX_DOCUMENT_BYTES,
        });
    }
    let (span, val_depth) = validate_json_bytes_with_depth(value)?;
    if target_depth == 0 && value.get(span.start) != Some(&b'{') {
        return Err(PatchError::InvalidJson(
            "document root must remain a JSON object".to_owned(),
        ));
    }
    if target_depth.saturating_add(val_depth) > MAX_JSON_DEPTH {
        return Err(PatchError::InvalidJson(format!(
            "JSON nesting exceeds max depth {MAX_JSON_DEPTH}"
        )));
    }
    Ok(span)
}

fn extend_earlier_removes(kind: TargetKind, removals: &mut Vec<Span>) {
    if let TargetKind::ObjectMember {
        earlier_remove_spans,
        ..
    } = kind
    {
        removals.extend(earlier_remove_spans);
    }
}

fn splice_array_append(
    doc: &[u8],
    insert_pos: usize,
    needs_leading_comma: bool,
    val_slice: &[u8],
    shadowed_removes: &[Span],
) -> Result<Bytes, PatchError> {
    let mut insert = Vec::with_capacity(val_slice.len().saturating_add(1));
    if needs_leading_comma {
        insert.push(b',');
    }
    insert.extend_from_slice(val_slice);
    splice_with_removals(
        doc,
        shadowed_removes,
        Some((
            Span {
                start: insert_pos,
                end: insert_pos,
            },
            &insert,
        )),
    )
}

fn apply_set(doc: &[u8], path: &str, value: &Bytes) -> Result<Bytes, PatchError> {
    let segs = parse_json_pointer(path)?;
    let val_span = validate_patch_value(value, segs.len())?;
    let val_slice = &value[val_span.start..val_span.end];

    match locate_path(doc, &segs)? {
        PathLocation::Found {
            value_span,
            kind,
            mut shadowed_removes,
        } => {
            extend_earlier_removes(kind, &mut shadowed_removes);
            splice_with_removals(doc, &shadowed_removes, Some((value_span, val_slice)))
        }
        PathLocation::MissingInObject {
            insert_pos,
            needs_leading_comma,
            missing_segments,
            shadowed_removes,
        } => {
            let nested =
                build_nested_object_entry(needs_leading_comma, &missing_segments, val_slice)?;
            let ins = Span {
                start: insert_pos,
                end: insert_pos,
            };
            splice_with_removals(doc, &shadowed_removes, Some((ins, &nested)))
        }
        PathLocation::ArrayAppend {
            insert_pos,
            needs_leading_comma,
            shadowed_removes,
        } => splice_array_append(
            doc,
            insert_pos,
            needs_leading_comma,
            val_slice,
            &shadowed_removes,
        ),
    }
}

fn apply_add(doc: &[u8], path: &str, value: &Bytes) -> Result<Bytes, PatchError> {
    let segs = parse_json_pointer(path)?;
    apply_add_parsed(doc, path, &segs, value)
}

fn apply_add_parsed(
    doc: &[u8],
    path: &str,
    segs: &[String],
    value: &Bytes,
) -> Result<Bytes, PatchError> {
    let val_span = validate_patch_value(value, segs.len())?;
    let val_slice = &value[val_span.start..val_span.end];

    match locate_path(doc, segs)? {
        PathLocation::Found {
            value_span,
            kind: TargetKind::ArrayElement { .. },
            shadowed_removes,
        } => {
            // RFC 6902: `add` on an existing array index shifts existing elements right.
            let mut insert = Vec::with_capacity(val_slice.len().saturating_add(1));
            insert.extend_from_slice(val_slice);
            insert.push(b',');
            let ins = Span {
                start: value_span.start,
                end: value_span.start,
            };
            splice_with_removals(doc, &shadowed_removes, Some((ins, &insert)))
        }
        PathLocation::Found {
            value_span,
            kind,
            mut shadowed_removes,
        } => {
            extend_earlier_removes(kind, &mut shadowed_removes);
            splice_with_removals(doc, &shadowed_removes, Some((value_span, val_slice)))
        }
        PathLocation::MissingInObject {
            insert_pos,
            needs_leading_comma,
            missing_segments,
            shadowed_removes,
        } => {
            if missing_segments.len() > 1 {
                return Err(PatchError::ParentNotFound(path.to_owned()));
            }
            let entry =
                build_nested_object_entry(needs_leading_comma, &missing_segments, val_slice)?;
            let ins = Span {
                start: insert_pos,
                end: insert_pos,
            };
            splice_with_removals(doc, &shadowed_removes, Some((ins, &entry)))
        }
        PathLocation::ArrayAppend {
            insert_pos,
            needs_leading_comma,
            shadowed_removes,
        } => splice_array_append(
            doc,
            insert_pos,
            needs_leading_comma,
            val_slice,
            &shadowed_removes,
        ),
    }
}

fn apply_remove(doc: &[u8], path: &str) -> Result<Bytes, PatchError> {
    let segs = parse_json_pointer(path)?;
    if segs.is_empty() {
        return Err(PatchError::InvalidPointer(
            "cannot remove document root".to_owned(),
        ));
    }
    match locate_path(doc, &segs)? {
        PathLocation::Found {
            kind: TargetKind::ObjectMember { remove_spans, .. },
            mut shadowed_removes,
            ..
        } => {
            shadowed_removes.extend(remove_spans);
            splice_with_removals(doc, &shadowed_removes, None)
        }
        PathLocation::Found {
            kind: TargetKind::ArrayElement { remove_span },
            mut shadowed_removes,
            ..
        } => {
            shadowed_removes.push(remove_span);
            splice_with_removals(doc, &shadowed_removes, None)
        }
        PathLocation::Found {
            kind: TargetKind::Root,
            ..
        } => Err(PatchError::InvalidPointer(
            "cannot remove document root".to_owned(),
        )),
        PathLocation::MissingInObject { .. } | PathLocation::ArrayAppend { .. } => {
            Err(PatchError::PathNotFound(path.to_owned()))
        }
    }
}

fn apply_replace(doc: &[u8], path: &str, value: &Bytes) -> Result<Bytes, PatchError> {
    let segs = parse_json_pointer(path)?;
    let val_span = validate_patch_value(value, segs.len())?;
    let val_slice = &value[val_span.start..val_span.end];

    match locate_path(doc, &segs)? {
        PathLocation::Found {
            value_span,
            kind,
            mut shadowed_removes,
        } => {
            extend_earlier_removes(kind, &mut shadowed_removes);
            splice_with_removals(doc, &shadowed_removes, Some((value_span, val_slice)))
        }
        PathLocation::MissingInObject { .. } | PathLocation::ArrayAppend { .. } => {
            Err(PatchError::PathNotFound(path.to_owned()))
        }
    }
}

fn apply_increment(doc: &[u8], path: &str, delta: IncrementDelta) -> Result<Bytes, PatchError> {
    let segs = parse_json_pointer(path)?;
    let (value_span, shadowed_removes) = match locate_path(doc, &segs)? {
        PathLocation::Found {
            value_span,
            kind,
            mut shadowed_removes,
        } => {
            extend_earlier_removes(kind, &mut shadowed_removes);
            (value_span, shadowed_removes)
        }
        PathLocation::MissingInObject { .. } | PathLocation::ArrayAppend { .. } => {
            return Err(PatchError::PathNotFound(path.to_owned()));
        }
    };
    let raw = &doc[value_span.start..value_span.end];
    let raw_str = std::str::from_utf8(raw)
        .map_err(|e| PatchError::InvalidJson(format!("invalid UTF-8 number: {e}")))?;

    let is_int_literal = !raw_str.contains(['.', 'e', 'E'])
        && raw_str
            .as_bytes()
            .first()
            .is_some_and(|b| *b == b'-' || b.is_ascii_digit());

    let formatted = match (delta, is_int_literal) {
        (IncrementDelta::Int(d), true) => {
            let cur = raw_str.parse::<i64>().map_err(|_| {
                PatchError::TypeMismatch(format!("integer out of i64 range at {path:?}"))
            })?;
            let sum = cur.checked_add(d).ok_or_else(|| {
                PatchError::TypeMismatch(format!(
                    "integer overflow incrementing {cur} by {d} at {path:?}"
                ))
            })?;
            sum.to_string()
        }
        (IncrementDelta::Int(d), false) => increment_as_float(raw_str, i64_to_f64(d), path)?,
        (IncrementDelta::Float(d), _) => {
            if !d.is_finite() {
                return Err(PatchError::TypeMismatch(
                    "increment float delta must be finite".to_owned(),
                ));
            }
            increment_as_float(raw_str, d, path)?
        }
    };

    splice_with_removals(
        doc,
        &shadowed_removes,
        Some((value_span, formatted.as_bytes())),
    )
}

#[allow(clippy::cast_precision_loss)]
const fn i64_to_f64(val: i64) -> f64 {
    val as f64
}

fn increment_as_float(raw_str: &str, delta: f64, path: &str) -> Result<String, PatchError> {
    if !raw_str
        .as_bytes()
        .first()
        .is_some_and(|b| *b == b'-' || b.is_ascii_digit())
    {
        return Err(PatchError::TypeMismatch(format!(
            "cannot increment non-numeric value at {path:?}"
        )));
    }
    let cur = raw_str
        .parse::<f64>()
        .map_err(|_| PatchError::TypeMismatch(format!("cannot parse numeric value at {path:?}")))?;
    let sum = cur + delta;
    if !sum.is_finite() {
        return Err(PatchError::TypeMismatch(format!(
            "floating-point overflow incrementing value at {path:?}"
        )));
    }
    let normalized = if sum == 0.0 { 0.0 } else { sum };
    serde_json::to_string(&normalized)
        .map_err(|e| PatchError::TypeMismatch(format!("format incremented number: {e}")))
}

fn apply_move(doc: &Bytes, from_path: &str, to_path: &str) -> Result<Bytes, PatchError> {
    let from_segs = parse_json_pointer(from_path)?;
    let to_segs = parse_json_pointer(to_path)?;
    if to_segs.len() > from_segs.len() && to_segs[..from_segs.len()] == from_segs[..] {
        return Err(PatchError::InvalidPointer(format!(
            "cannot move {from_path:?} into its own descendant {to_path:?}"
        )));
    }
    let (value_span, kind, mut shadowed_removes) = match locate_path(doc, &from_segs)? {
        PathLocation::Found {
            value_span,
            kind,
            shadowed_removes,
        } => (value_span, kind, shadowed_removes),
        PathLocation::MissingInObject { .. } | PathLocation::ArrayAppend { .. } => {
            return Err(PatchError::PathNotFound(from_path.to_owned()));
        }
    };
    if from_segs == to_segs {
        extend_earlier_removes(kind, &mut shadowed_removes);
        if shadowed_removes.is_empty() {
            return Ok(doc.clone());
        }
        return splice_with_removals(doc, &shadowed_removes, None);
    }
    let extracted = doc.slice(value_span.start..value_span.end);
    match kind {
        TargetKind::ObjectMember { remove_spans, .. } => {
            shadowed_removes.extend(remove_spans);
        }
        TargetKind::ArrayElement { remove_span } => {
            shadowed_removes.push(remove_span);
        }
        TargetKind::Root => {
            return Err(PatchError::InvalidPointer(
                "cannot remove document root".to_owned(),
            ));
        }
    }
    let removed = splice_with_removals(doc, &shadowed_removes, None)?;
    apply_add_parsed(&removed, to_path, &to_segs, &extracted)
}

fn build_nested_object_entry(
    needs_leading_comma: bool,
    segments: &[String],
    val_slice: &[u8],
) -> Result<Vec<u8>, PatchError> {
    let mut out = Vec::with_capacity(val_slice.len().saturating_add(segments.len() * 16));
    if needs_leading_comma {
        out.push(b',');
    }
    for (idx, seg) in segments.iter().enumerate() {
        let encoded_key = serde_json::to_string(seg)
            .map_err(|e| PatchError::InvalidJson(format!("encode object key: {e}")))?;
        out.extend_from_slice(encoded_key.as_bytes());
        out.push(b':');
        if idx + 1 < segments.len() {
            out.push(b'{');
        }
    }
    out.extend_from_slice(val_slice);
    out.extend(std::iter::repeat_n(b'}', segments.len().saturating_sub(1)));
    Ok(out)
}

fn splice_with_removals(
    doc: &[u8],
    removals: &[Span],
    edit: Option<(Span, &[u8])>,
) -> Result<Bytes, PatchError> {
    let mut removed_bytes = 0_usize;
    for span in removals {
        removed_bytes = removed_bytes.checked_add(span.end - span.start).ok_or(
            PatchError::DocumentTooLarge {
                size: usize::MAX,
                limit: MAX_DOCUMENT_BYTES,
            },
        )?;
    }
    let (edit_removed, edit_added) = match edit {
        Some((span, repl)) => (span.end - span.start, repl.len()),
        None => (0, 0),
    };
    let total_removed =
        removed_bytes
            .checked_add(edit_removed)
            .ok_or(PatchError::DocumentTooLarge {
                size: usize::MAX,
                limit: MAX_DOCUMENT_BYTES,
            })?;
    let new_len = doc
        .len()
        .checked_sub(total_removed)
        .and_then(|base| base.checked_add(edit_added))
        .ok_or(PatchError::DocumentTooLarge {
            size: usize::MAX,
            limit: MAX_DOCUMENT_BYTES,
        })?;
    if new_len > MAX_DOCUMENT_BYTES {
        return Err(PatchError::DocumentTooLarge {
            size: new_len,
            limit: MAX_DOCUMENT_BYTES,
        });
    }
    let mut buf = Vec::with_capacity(new_len);
    let mut cursor = 0_usize;
    for span in removals {
        buf.extend_from_slice(&doc[cursor..span.start]);
        cursor = span.end;
    }
    if let Some((span, replacement)) = edit {
        buf.extend_from_slice(&doc[cursor..span.start]);
        buf.extend_from_slice(replacement);
        cursor = span.end;
    }
    buf.extend_from_slice(&doc[cursor..]);
    Ok(Bytes::from(buf))
}
