//! RFC 8259 UTF-8 JSON byte-level scanner (zero DOM allocation).
//!
//! Validates JSON syntax and skips untouched subtrees in a single flat pass within
//! [`MAX_JSON_DEPTH`].

use super::error::PatchError;

/// Maximum JSON nesting depth permitted during validation and path scanning.
pub const MAX_JSON_DEPTH: usize = 128;

/// Inclusive-start, exclusive-end byte span inside a UTF-8 JSON document slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub start: usize,
    pub end: usize,
}

/// Validates that `bytes` is valid UTF-8 containing exactly one RFC 8259 JSON value
/// within [`MAX_JSON_DEPTH`], returning its trimmed byte [`Span`].
pub(crate) fn validate_json_bytes(bytes: &[u8]) -> Result<Span, PatchError> {
    Ok(validate_json_bytes_with_depth(bytes)?.0)
}

/// Validates that `bytes` is valid UTF-8 containing exactly one RFC 8259 JSON value
/// within [`MAX_JSON_DEPTH`], returning its trimmed byte [`Span`] and maximum container
/// nesting depth (`0` for scalars, `1` for flat objects/arrays, etc.).
pub(crate) fn validate_json_bytes_with_depth(bytes: &[u8]) -> Result<(Span, usize), PatchError> {
    std::str::from_utf8(bytes)
        .map_err(|e| PatchError::InvalidJson(format!("invalid UTF-8: {e}")))?;
    let start = skip_ws(bytes, 0);
    if start >= bytes.len() {
        return Err(PatchError::InvalidJson("empty JSON value".to_owned()));
    }
    let (end, max_depth) = skip_value_with_depth(bytes, start, 0)?;
    let trailing = skip_ws(bytes, end);
    if trailing != bytes.len() {
        return Err(PatchError::InvalidJson(format!(
            "unexpected trailing byte at offset {trailing}"
        )));
    }
    Ok((Span { start, end }, max_depth))
}

/// Compares a raw JSON string literal (including surrounding quotes) against `target`
/// without heap allocation, decoding RFC 8259 escapes (including UTF-16 surrogate pairs)
/// on the fly.
pub(crate) fn json_string_equals(raw: &[u8], target: &str) -> Result<bool, PatchError> {
    if raw.len() < 2 || raw[0] != b'"' || raw[raw.len() - 1] != b'"' {
        return Err(PatchError::InvalidJson("malformed JSON string".to_owned()));
    }
    let inner = &raw[1..raw.len() - 1];
    let target_bytes = target.as_bytes();
    // Every RFC 8259 escape expands from 1..=6 raw bytes per decoded UTF-8 byte.
    if inner.len() < target_bytes.len() || inner.len() > target_bytes.len().saturating_mul(6) {
        return Ok(false);
    }
    if !inner.contains(&b'\\') {
        return Ok(inner == target_bytes);
    }
    let mut i = 0_usize;
    let mut t = 0_usize;
    let mut utf8_buf = [0_u8; 4];
    while i < inner.len() {
        let b = inner[i];
        if b < 0x20 {
            return Err(PatchError::InvalidJson(format!(
                "unescaped control character 0x{b:02x} in JSON string"
            )));
        }
        if b != b'\\' {
            if target_bytes.get(t) != Some(&b) {
                return Ok(false);
            }
            i += 1;
            t += 1;
            continue;
        }
        let (ch, next) = parse_json_escape(inner, i)?;
        let encoded = ch.encode_utf8(&mut utf8_buf).as_bytes();
        if target_bytes.get(t..t + encoded.len()) != Some(encoded) {
            return Ok(false);
        }
        i = next;
        t += encoded.len();
    }
    Ok(t == target_bytes.len())
}

pub(crate) fn skip_ws(bytes: &[u8], mut pos: usize) -> usize {
    while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t' | b'\r' | b'\n') {
        pos += 1;
    }
    pos
}

pub(crate) fn trim_trailing_ws(bytes: &[u8], start: usize) -> usize {
    let mut end = bytes.len();
    while end > start && matches!(bytes[end - 1], b' ' | b'\t' | b'\r' | b'\n') {
        end -= 1;
    }
    end
}

pub(crate) fn skip_value(bytes: &[u8], pos: usize, depth: usize) -> Result<usize, PatchError> {
    Ok(skip_value_with_depth(bytes, pos, depth)?.0)
}

fn skip_value_with_depth(
    bytes: &[u8],
    pos: usize,
    depth: usize,
) -> Result<(usize, usize), PatchError> {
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
        b'{' => skip_object(bytes, pos, depth + 1),
        b'[' => skip_array(bytes, pos, depth + 1),
        b't' => Ok((expect_literal(bytes, pos, b"true")?, depth)),
        b'f' => Ok((expect_literal(bytes, pos, b"false")?, depth)),
        b'n' => Ok((expect_literal(bytes, pos, b"null")?, depth)),
        b'-' | b'0'..=b'9' => Ok((skip_number(bytes, pos)?, depth)),
        other => Err(PatchError::InvalidJson(format!(
            "unexpected byte 0x{other:02x} at offset {pos}"
        ))),
    }
}

pub(crate) fn skip_string(bytes: &[u8], start: usize) -> Result<usize, PatchError> {
    if bytes.get(start) != Some(&b'"') {
        return Err(PatchError::InvalidJson(format!(
            "expected '\"' at offset {start}"
        )));
    }
    let mut i = start + 1;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' {
            return Ok(i + 1);
        }
        if b < 0x20 {
            return Err(PatchError::InvalidJson(format!(
                "unescaped control character 0x{b:02x} in JSON string at offset {i}"
            )));
        }
        if b == b'\\' {
            let (_, next) = parse_json_escape(bytes, i)?;
            i = next;
        } else {
            i += 1;
        }
    }
    Err(PatchError::InvalidJson(
        "unterminated JSON string".to_owned(),
    ))
}

pub(crate) fn parse_json_escape(bytes: &[u8], esc_pos: usize) -> Result<(char, usize), PatchError> {
    let Some(&esc) = bytes.get(esc_pos + 1) else {
        return Err(PatchError::InvalidJson(
            "unterminated JSON string escape".to_owned(),
        ));
    };
    let simple = match esc {
        b'"' => Some('"'),
        b'\\' => Some('\\'),
        b'/' => Some('/'),
        b'b' => Some('\x08'),
        b'f' => Some('\x0C'),
        b'n' => Some('\n'),
        b'r' => Some('\r'),
        b't' => Some('\t'),
        _ => None,
    };
    if let Some(ch) = simple {
        return Ok((ch, esc_pos + 2));
    }
    if esc != b'u' {
        return Err(PatchError::InvalidJson(format!(
            "invalid JSON string escape '\\x{esc:02x}' at offset {esc_pos}"
        )));
    }
    parse_unicode_escape(bytes, esc_pos)
}

fn parse_unicode_escape(bytes: &[u8], esc_pos: usize) -> Result<(char, usize), PatchError> {
    let cu = parse_hex4(bytes, esc_pos + 2)?;
    let next = esc_pos + 6;
    if (0xD800..=0xDBFF).contains(&cu) {
        if bytes.get(next) != Some(&b'\\') || bytes.get(next + 1) != Some(&b'u') {
            return Err(PatchError::InvalidJson(format!(
                "lone leading UTF-16 surrogate at offset {esc_pos}"
            )));
        }
        let lo = parse_hex4(bytes, next + 2)?;
        if !(0xDC00..=0xDFFF).contains(&lo) {
            return Err(PatchError::InvalidJson(format!(
                "invalid trailing UTF-16 surrogate at offset {next}"
            )));
        }
        let cp = 0x1_0000_u32 + ((u32::from(cu - 0xD800) << 10) | u32::from(lo - 0xDC00));
        let ch = char::from_u32(cp).ok_or_else(|| {
            PatchError::InvalidJson(format!("invalid UTF-16 surrogate pair at offset {esc_pos}"))
        })?;
        return Ok((ch, next + 6));
    }
    if (0xDC00..=0xDFFF).contains(&cu) {
        return Err(PatchError::InvalidJson(format!(
            "lone trailing UTF-16 surrogate at offset {esc_pos}"
        )));
    }
    let ch = char::from_u32(u32::from(cu)).ok_or_else(|| {
        PatchError::InvalidJson(format!("invalid unicode scalar at offset {esc_pos}"))
    })?;
    Ok((ch, next))
}

fn parse_hex4(bytes: &[u8], start: usize) -> Result<u16, PatchError> {
    let Some(slice) = bytes.get(start..start + 4) else {
        return Err(PatchError::InvalidJson(format!(
            "truncated \\uXXXX escape at offset {start}"
        )));
    };
    let mut val = 0_u16;
    for &b in slice {
        let digit = match b {
            b'0'..=b'9' => u16::from(b - b'0'),
            b'a'..=b'f' => u16::from(b - b'a' + 10),
            b'A'..=b'F' => u16::from(b - b'A' + 10),
            _ => {
                return Err(PatchError::InvalidJson(format!(
                    "invalid hex digit in \\uXXXX escape at offset {start}"
                )));
            }
        };
        val = (val << 4) | digit;
    }
    Ok(val)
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

fn skip_object(bytes: &[u8], start: usize, depth: usize) -> Result<(usize, usize), PatchError> {
    if depth > MAX_JSON_DEPTH {
        return Err(PatchError::InvalidJson(format!(
            "JSON nesting exceeds max depth {MAX_JSON_DEPTH}"
        )));
    }
    let mut pos = skip_ws(bytes, start + 1);
    if bytes.get(pos) == Some(&b'}') {
        return Ok((pos + 1, depth));
    }
    let mut max_depth = depth;
    loop {
        let key_end = skip_string(bytes, pos)?;
        let colon = skip_ws(bytes, key_end);
        if bytes.get(colon) != Some(&b':') {
            return Err(PatchError::InvalidJson(format!(
                "expected ':' at offset {colon}"
            )));
        }
        let val_start = skip_ws(bytes, colon + 1);
        let (val_end, child_depth) = skip_value_with_depth(bytes, val_start, depth)?;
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

fn skip_array(bytes: &[u8], start: usize, depth: usize) -> Result<(usize, usize), PatchError> {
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
        let (val_end, child_depth) = skip_value_with_depth(bytes, pos, depth)?;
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

pub(crate) fn skip_number(bytes: &[u8], start: usize) -> Result<usize, PatchError> {
    let mut i = start;
    if bytes.get(i) == Some(&b'-') {
        i += 1;
    }
    match bytes.get(i) {
        Some(b'0') => i += 1,
        Some(b'1'..=b'9') => {
            i += 1;
            while matches!(bytes.get(i), Some(b'0'..=b'9')) {
                i += 1;
            }
        }
        _ => {
            return Err(PatchError::InvalidJson(format!(
                "invalid JSON number at offset {start}"
            )));
        }
    }
    if bytes.get(i) == Some(&b'.') {
        i += 1;
        if !matches!(bytes.get(i), Some(b'0'..=b'9')) {
            return Err(PatchError::InvalidJson(format!(
                "missing fractional digits in JSON number at offset {start}"
            )));
        }
        while matches!(bytes.get(i), Some(b'0'..=b'9')) {
            i += 1;
        }
    }
    if matches!(bytes.get(i), Some(b'e' | b'E')) {
        i += 1;
        if matches!(bytes.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        if !matches!(bytes.get(i), Some(b'0'..=b'9')) {
            return Err(PatchError::InvalidJson(format!(
                "missing exponent digits in JSON number at offset {start}"
            )));
        }
        while matches!(bytes.get(i), Some(b'0'..=b'9')) {
            i += 1;
        }
    }
    Ok(i)
}
