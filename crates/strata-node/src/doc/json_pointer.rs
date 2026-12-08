//! RFC 6901 JSON Pointer and array index parser.

use super::error::PatchError;
use super::json_lexer::MAX_JSON_DEPTH;

/// Maximum JSON Pointer length accepted by the splicer (1 KiB).
pub const MAX_JSON_POINTER_BYTES: usize = 1024;

/// Parses an RFC 6901 JSON Pointer into unescaped path segments.
pub fn parse_json_pointer(ptr: &str) -> Result<Vec<String>, PatchError> {
    if ptr.len() > MAX_JSON_POINTER_BYTES {
        return Err(PatchError::InvalidPointer(format!(
            "pointer length {} exceeds {MAX_JSON_POINTER_BYTES}",
            ptr.len()
        )));
    }
    if ptr.is_empty() {
        return Ok(Vec::new());
    }
    if !ptr.starts_with('/') {
        return Err(PatchError::InvalidPointer(
            "non-empty JSON pointer must start with '/'".to_owned(),
        ));
    }
    let mut segments = Vec::new();
    for raw in ptr[1..].split('/') {
        if segments.len() >= MAX_JSON_DEPTH {
            return Err(PatchError::InvalidPointer(format!(
                "pointer depth exceeds {MAX_JSON_DEPTH}"
            )));
        }
        segments.push(unescape_pointer_segment(raw)?);
    }
    Ok(segments)
}

fn unescape_pointer_segment(raw: &str) -> Result<String, PatchError> {
    if !raw.contains('~') {
        return Ok(raw.to_owned());
    }
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch == '~' {
            match chars.next() {
                Some('0') => out.push('~'),
                Some('1') => out.push('/'),
                _ => {
                    return Err(PatchError::InvalidPointer(format!(
                        "invalid '~' escape in pointer segment {raw:?}"
                    )));
                }
            }
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

pub(crate) fn parse_array_index(seg: &str) -> Result<Option<usize>, PatchError> {
    if seg == "-" {
        return Ok(None);
    }
    if seg == "0" {
        return Ok(Some(0));
    }
    if seg.is_empty() || seg.starts_with('0') || !seg.bytes().all(|b| b.is_ascii_digit()) {
        return Err(PatchError::TypeMismatch(format!(
            "invalid RFC 6901 array index {seg:?}"
        )));
    }
    let idx = seg
        .parse::<usize>()
        .map_err(|_| PatchError::TypeMismatch(format!("array index overflow: {seg:?}")))?;
    Ok(Some(idx))
}
