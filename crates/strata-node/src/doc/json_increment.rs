//! Numeric `INCREMENT` JSON splice helpers supporting absent-member initialization from `0`
//! (`specs/proto.md` §3).

use bytes::Bytes;

use super::error::PatchError;
use super::json_scan::{PathLocation, Span, locate_path, parse_json_pointer};
use super::json_splice::{
    IncrementDelta, build_nested_object_entry, extend_earlier_removes, splice_with_removals,
};

pub(super) fn apply_increment(
    doc: &[u8],
    path: &str,
    delta: IncrementDelta,
) -> Result<Bytes, PatchError> {
    let segs = parse_json_pointer(path)?;
    match locate_path(doc, &segs)? {
        PathLocation::Found {
            value_span,
            kind,
            mut shadowed_removes,
        } => {
            extend_earlier_removes(kind, &mut shadowed_removes);
            let raw_str = std::str::from_utf8(&doc[value_span.start..value_span.end])
                .map_err(|e| PatchError::InvalidJson(format!("invalid UTF-8 number: {e}")))?;
            let formatted = format_increment_existing(raw_str, delta, path)?;
            splice_with_removals(
                doc,
                &shadowed_removes,
                Some((value_span, formatted.as_bytes())),
            )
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
            let formatted = format_increment_initial(delta)?;
            let entry = build_nested_object_entry(
                needs_leading_comma,
                &missing_segments,
                formatted.as_bytes(),
            )?;
            let ins = Span {
                start: insert_pos,
                end: insert_pos,
            };
            splice_with_removals(doc, &shadowed_removes, Some((ins, &entry)))
        }
        PathLocation::ArrayAppend { .. } => Err(PatchError::PathNotFound(path.to_owned())),
    }
}

fn format_increment_initial(delta: IncrementDelta) -> Result<String, PatchError> {
    match delta {
        IncrementDelta::Int(d) => Ok(d.to_string()),
        IncrementDelta::Float(d) => format_finite_float(d, "increment float delta must be finite"),
    }
}

fn format_increment_existing(
    raw_str: &str,
    delta: IncrementDelta,
    path: &str,
) -> Result<String, PatchError> {
    let is_int_literal = !raw_str.contains(['.', 'e', 'E'])
        && raw_str
            .as_bytes()
            .first()
            .is_some_and(|b| *b == b'-' || b.is_ascii_digit());
    match (delta, is_int_literal) {
        (IncrementDelta::Int(d), true) => {
            let cur = raw_str.parse::<i64>().map_err(|_| {
                PatchError::TypeMismatch(format!("integer out of i64 range at {path:?}"))
            })?;
            let sum = cur.checked_add(d).ok_or_else(|| {
                PatchError::TypeMismatch(format!(
                    "integer overflow incrementing {cur} by {d} at {path:?}"
                ))
            })?;
            Ok(sum.to_string())
        }
        (IncrementDelta::Int(d), false) => increment_as_float(raw_str, i64_to_f64(d), path),
        (IncrementDelta::Float(d), _) => {
            if !d.is_finite() {
                return Err(PatchError::TypeMismatch(
                    "increment float delta must be finite".to_owned(),
                ));
            }
            increment_as_float(raw_str, d, path)
        }
    }
}

fn format_finite_float(val: f64, non_finite_msg: &str) -> Result<String, PatchError> {
    if !val.is_finite() {
        return Err(PatchError::TypeMismatch(non_finite_msg.to_owned()));
    }
    let normalized = if val == 0.0 { 0.0 } else { val };
    serde_json::to_string(&normalized)
        .map_err(|e| PatchError::TypeMismatch(format!("format incremented number: {e}")))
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
    format_finite_float(
        cur + delta,
        &format!("floating-point overflow incrementing value at {path:?}"),
    )
}
