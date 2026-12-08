//! Strict RFC 8259 JSON document ingress validation (`specs/proto.md` §2.2):
//! enforces root-object-only documents and zero duplicate member names at any nesting depth
//! (comparing fully unescaped JSON strings so `\u0061` collides with `a`).

use std::collections::BTreeSet;

use super::error::PatchError;
use super::json_lexer::{
    MAX_JSON_DEPTH, Span, parse_json_escape, skip_number, skip_string, skip_ws,
};

/// Validates that `bytes` is valid UTF-8 RFC 8259 JSON whose root value is a JSON object
/// (`{...}`) within [`MAX_JSON_DEPTH`] and contains no duplicate object member names at any
/// nesting level.
pub(crate) fn validate_json_document_bytes(bytes: &[u8]) -> Result<Span, PatchError> {
    let (span, _) = validate_json_value_no_dups(bytes, true)?;
    Ok(span)
}

/// Validates that `bytes` is valid UTF-8 RFC 8259 JSON within [`MAX_JSON_DEPTH`] containing
/// no duplicate object member names at any nesting level, returning `(Span, max_depth)`.
pub(crate) fn validate_json_value_no_dups_with_depth(
    bytes: &[u8],
) -> Result<(Span, usize), PatchError> {
    validate_json_value_no_dups(bytes, false)
}

fn validate_json_value_no_dups(
    bytes: &[u8],
    require_root_object: bool,
) -> Result<(Span, usize), PatchError> {
    std::str::from_utf8(bytes)
        .map_err(|e| PatchError::InvalidJson(format!("invalid UTF-8: {e}")))?;
    let start = skip_ws(bytes, 0);
    let Some(&first) = bytes.get(start) else {
        return Err(PatchError::InvalidJson("empty JSON value".to_owned()));
    };
    if require_root_object && first != b'{' {
        return Err(PatchError::InvalidJson(
            "document root must be a JSON object".to_owned(),
        ));
    }
    let (end, max_depth) = scan_value(bytes, start, 0)?;
    let trailing = skip_ws(bytes, end);
    if trailing != bytes.len() {
        return Err(PatchError::InvalidJson(format!(
            "unexpected trailing byte at offset {trailing}"
        )));
    }
    Ok((Span { start, end }, max_depth))
}

fn scan_value(bytes: &[u8], pos: usize, depth: usize) -> Result<(usize, usize), PatchError> {
    if depth > MAX_JSON_DEPTH {
        return Err(PatchError::InvalidJson(format!(
            "JSON nesting exceeds max depth {MAX_JSON_DEPTH}"
        )));
    }
    let Some(&ch) = bytes.get(pos) else {
        return Err(PatchError::InvalidJson("unexpected end of JSON".to_owned()));
    };
    match ch {
        b'"' => Ok((skip_string(bytes, pos)?, depth)),
        b'{' => scan_object_no_dups(bytes, pos, depth + 1),
        b'[' => scan_array_no_dups(bytes, pos, depth + 1),
        b't' => Ok((expect_literal(bytes, pos, b"true")?, depth)),
        b'f' => Ok((expect_literal(bytes, pos, b"false")?, depth)),
        b'n' => Ok((expect_literal(bytes, pos, b"null")?, depth)),
        b'-' | b'0'..=b'9' => Ok((skip_number(bytes, pos)?, depth)),
        other => Err(PatchError::InvalidJson(format!(
            "unexpected byte 0x{other:02x} at offset {pos}"
        ))),
    }
}

fn scan_object_no_dups(
    bytes: &[u8],
    start: usize,
    depth: usize,
) -> Result<(usize, usize), PatchError> {
    if depth > MAX_JSON_DEPTH {
        return Err(PatchError::InvalidJson(format!(
            "JSON nesting exceeds max depth {MAX_JSON_DEPTH}"
        )));
    }
    let mut pos = skip_ws(bytes, start + 1);
    if bytes.get(pos) == Some(&b'}') {
        return Ok((pos + 1, depth));
    }
    let mut seen_keys = BTreeSet::new();
    let mut max_depth = depth;
    loop {
        let key_end = skip_string(bytes, pos)?;
        let decoded_key = decode_json_string(&bytes[pos..key_end])?;
        if !seen_keys.insert(decoded_key.clone()) {
            return Err(PatchError::InvalidJson(format!(
                "duplicate JSON object member {decoded_key:?} at offset {pos}"
            )));
        }
        let colon = skip_ws(bytes, key_end);
        if bytes.get(colon) != Some(&b':') {
            return Err(PatchError::InvalidJson(format!(
                "expected ':' at offset {colon}"
            )));
        }
        let val_start = skip_ws(bytes, colon + 1);
        let (val_end, child_depth) = scan_value(bytes, val_start, depth)?;
        max_depth = max_depth.max(child_depth);
        let next = skip_ws(bytes, val_end);
        match bytes.get(next) {
            Some(b',') => pos = skip_ws(bytes, next + 1),
            Some(b'}') => return Ok((next + 1, max_depth)),
            _ => {
                return Err(PatchError::InvalidJson(format!(
                    "expected ',' or '}}' at offset {next}"
                )));
            }
        }
    }
}

fn scan_array_no_dups(
    bytes: &[u8],
    start: usize,
    depth: usize,
) -> Result<(usize, usize), PatchError> {
    if depth > MAX_JSON_DEPTH {
        return Err(PatchError::InvalidJson(format!(
            "JSON nesting exceeds max depth {MAX_JSON_DEPTH}"
        )));
    }
    let mut pos = skip_ws(bytes, start + 1);
    if bytes.get(pos) == Some(&b']') {
        return Ok((pos + 1, depth));
    }
    let mut max_depth = depth;
    loop {
        let (val_end, child_depth) = scan_value(bytes, pos, depth)?;
        max_depth = max_depth.max(child_depth);
        let next = skip_ws(bytes, val_end);
        match bytes.get(next) {
            Some(b',') => pos = skip_ws(bytes, next + 1),
            Some(b']') => return Ok((next + 1, max_depth)),
            _ => {
                return Err(PatchError::InvalidJson(format!(
                    "expected ',' or ']' at offset {next}"
                )));
            }
        }
    }
}

fn decode_json_string(raw: &[u8]) -> Result<String, PatchError> {
    if raw.len() < 2 || raw[0] != b'"' || raw[raw.len() - 1] != b'"' {
        return Err(PatchError::InvalidJson("malformed JSON string".to_owned()));
    }
    let inner = &raw[1..raw.len() - 1];
    let inner_str = std::str::from_utf8(inner)
        .map_err(|e| PatchError::InvalidJson(format!("invalid UTF-8: {e}")))?;
    if !inner.contains(&b'\\') {
        return Ok(inner_str.to_owned());
    }
    let mut out = String::with_capacity(inner.len());
    let mut i = 0;
    while i < inner.len() {
        if let Some(rel) = inner_str[i..].find('\\') {
            out.push_str(&inner_str[i..i + rel]);
            let (ch, next) = parse_json_escape(inner, i + rel)?;
            out.push(ch);
            i = next;
        } else {
            out.push_str(&inner_str[i..]);
            break;
        }
    }
    Ok(out)
}

fn expect_literal(bytes: &[u8], pos: usize, lit: &[u8]) -> Result<usize, PatchError> {
    if bytes.get(pos..pos + lit.len()) == Some(lit) {
        Ok(pos + lit.len())
    } else {
        Err(PatchError::InvalidJson(format!(
            "invalid JSON literal at offset {pos}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_object_roots_and_duplicate_member_names() {
        assert!(validate_json_document_bytes(br#"{"ok":1,"nested":{"a":true}}"#).is_ok());
        assert!(validate_json_document_bytes(b"[]").is_err());
        assert!(validate_json_document_bytes(b"42").is_err());
        assert!(validate_json_document_bytes(br#""hello""#).is_err());
        assert!(validate_json_document_bytes(b"null").is_err());

        // Direct duplicate key at root
        assert!(validate_json_document_bytes(br#"{"a":1,"a":2}"#).is_err());
        // Escaped duplicate key (\u0061 == "a")
        assert!(validate_json_document_bytes(br#"{"a":1,"\u0061":2}"#).is_err());
        // Nested duplicate key inside array-of-objects
        assert!(validate_json_document_bytes(br#"{"items":[{"x":1,"x":2}]}"#).is_err());
        // Same key in sibling objects is allowed
        assert!(validate_json_document_bytes(br#"{"items":[{"x":1},{"x":2}]}"#).is_ok());
    }

    #[test]
    fn large_escaped_multibyte_utf8_key_validates_linearly() {
        // ~2 MiB object with an escape followed by ~1M 2-byte UTF-8 characters.
        // Previously triggered O(N^2) UTF-8 tail rescanning (~1 TB scanned).
        let repeated = "é".repeat(1_000_000);
        let doc = format!(r#"{{"\n{repeated}":1}}"#);
        assert!(validate_json_document_bytes(doc.as_bytes()).is_ok());

        // Escaped multi-byte duplicate detection remains exact.
        let dup = r#"{"\u00e9é":1,"é\u00e9":2}"#;
        assert!(validate_json_document_bytes(dup.as_bytes()).is_err());
    }
}
