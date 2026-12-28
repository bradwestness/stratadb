//! Deterministic CEL lexer supporting strings, numbers, identifiers, and operators.

use super::CelError;

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Token {
    Ident(String),
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
    Null,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Dot,
    Comma,
    Question,
    Colon,
    Bang,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    EqEq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    AndAnd,
    OrOr,
    In,
}

pub(super) fn tokenize(src: &str) -> Result<Vec<Token>, CelError> {
    let bytes = src.as_bytes();
    let mut i = 0;
    let mut out = Vec::new();

    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'"' || b == b'\'' {
            let (s, next) = read_string(src, i, b)?;
            out.push(Token::Str(s));
            i = next;
            continue;
        }
        if b.is_ascii_digit() {
            let (tok, next) = read_number(src, i)?;
            out.push(tok);
            i = next;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let (tok, next) = read_ident(src, i);
            out.push(tok);
            i = next;
            continue;
        }
        let (tok, next) = read_punct(bytes, i)?;
        out.push(tok);
        i = next;
    }
    Ok(out)
}

fn read_string(src: &str, start: usize, quote: u8) -> Result<(String, usize), CelError> {
    let bytes = src.as_bytes();
    let mut i = start + 1;
    let mut out = String::new();
    while i < bytes.len() {
        let ch = src[i..]
            .chars()
            .next()
            .ok_or_else(|| CelError::Syntax("unterminated string literal".to_owned()))?;
        if ch as u32 == u32::from(quote) {
            return Ok((out, i + ch.len_utf8()));
        }
        if ch == '\\' {
            i += 1;
            let esc = src[i..]
                .chars()
                .next()
                .ok_or_else(|| CelError::Syntax("unterminated escape sequence".to_owned()))?;
            match esc {
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                '\\' => out.push('\\'),
                '"' => out.push('"'),
                '\'' => out.push('\''),
                other => {
                    return Err(CelError::Syntax(format!("unsupported escape \\{other}")));
                }
            }
            i += esc.len_utf8();
        } else {
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    Err(CelError::Syntax("unterminated string literal".to_owned()))
}

fn advance_digits(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    i
}

fn scan_float_suffix(bytes: &[u8], mut i: usize) -> (usize, bool) {
    let mut is_float = false;
    if bytes.get(i) == Some(&b'.') && bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
        is_float = true;
        i = advance_digits(bytes, i + 1);
    }
    if matches!(bytes.get(i), Some(b'e' | b'E')) {
        is_float = true;
        i += 1;
        if matches!(bytes.get(i), Some(b'+' | b'-')) {
            i += 1;
        }
        i = advance_digits(bytes, i);
    }
    (i, is_float)
}

fn read_number(src: &str, start: usize) -> Result<(Token, usize), CelError> {
    let bytes = src.as_bytes();
    let int_end = advance_digits(bytes, start);
    let (end, is_float) = scan_float_suffix(bytes, int_end);
    let slice = &src[start..end];
    if is_float {
        let f: f64 = slice
            .parse()
            .map_err(|_| CelError::Syntax(format!("invalid float literal {slice:?}")))?;
        if !f.is_finite() {
            return Err(CelError::Syntax(format!(
                "non-finite float literal {slice:?}"
            )));
        }
        Ok((Token::Float(f), end))
    } else {
        let n: i64 = slice
            .parse()
            .map_err(|_| CelError::Syntax(format!("invalid integer literal {slice:?}")))?;
        Ok((Token::Int(n), end))
    }
}

fn read_ident(src: &str, start: usize) -> (Token, usize) {
    let bytes = src.as_bytes();
    let mut i = start;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    let word = &src[start..i];
    let tok = match word {
        "true" => Token::Bool(true),
        "false" => Token::Bool(false),
        "null" => Token::Null,
        "in" => Token::In,
        other => Token::Ident(other.to_owned()),
    };
    (tok, i)
}

fn read_punct(bytes: &[u8], i: usize) -> Result<(Token, usize), CelError> {
    const TWO_CHAR: &[(u8, u8, Token)] = &[
        (b'=', b'=', Token::EqEq),
        (b'!', b'=', Token::NotEq),
        (b'<', b'=', Token::LtEq),
        (b'>', b'=', Token::GtEq),
        (b'&', b'&', Token::AndAnd),
        (b'|', b'|', Token::OrOr),
    ];
    const ONE_CHAR: &[(u8, Token)] = &[
        (b'(', Token::LParen),
        (b')', Token::RParen),
        (b'[', Token::LBracket),
        (b']', Token::RBracket),
        (b'.', Token::Dot),
        (b',', Token::Comma),
        (b'?', Token::Question),
        (b':', Token::Colon),
        (b'!', Token::Bang),
        (b'+', Token::Plus),
        (b'-', Token::Minus),
        (b'*', Token::Star),
        (b'/', Token::Slash),
        (b'%', Token::Percent),
        (b'<', Token::Lt),
        (b'>', Token::Gt),
    ];
    if let Some(next) = bytes.get(i + 1).copied()
        && let Some((_, _, tok)) = TWO_CHAR
            .iter()
            .find(|(a, b, _)| *a == bytes[i] && *b == next)
    {
        return Ok((tok.clone(), i + 2));
    }
    if let Some((_, tok)) = ONE_CHAR.iter().find(|(a, _)| *a == bytes[i]) {
        return Ok((tok.clone(), i + 1));
    }
    Err(CelError::Syntax(format!(
        "unexpected character {:?}",
        char::from(bytes[i])
    )))
}
