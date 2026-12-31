//! Pure-Rust base64, base64url (no-pad), SHA-256 hex, and HMAC-SHA256 primitives for KMS wire codecs.

#[cfg(feature = "aws")]
use sha2::{Digest, Sha256};
use strata_node::security::DEK_LEN;

use crate::KmsError;

#[cfg(any(feature = "aws", feature = "gcp", feature = "vault"))]
const B64_STD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
#[cfg(feature = "azure")]
const B64_URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Encodes `input` using standard RFC 4648 base64 with `=` padding.
#[cfg(any(feature = "aws", feature = "gcp", feature = "vault"))]
#[must_use]
pub(crate) fn base64_encode(input: &[u8]) -> String {
    encode_with_alphabet(input, B64_STD, true)
}

/// Encodes `input` using RFC 4648 base64url without padding (required by Azure Key Vault).
#[cfg(feature = "azure")]
#[must_use]
pub(crate) fn base64url_encode(input: &[u8]) -> String {
    encode_with_alphabet(input, B64_URL, false)
}

/// Decodes standard RFC 4648 base64 (accepting optional trailing whitespace).
#[cfg(any(feature = "aws", feature = "gcp", feature = "vault"))]
pub(crate) fn base64_decode(input: &str) -> Result<Vec<u8>, KmsError> {
    decode_with_alphabet(input.trim(), false)
}

/// Decodes RFC 4648 base64url (with or without `=` padding).
#[cfg(feature = "azure")]
pub(crate) fn base64url_decode(input: &str) -> Result<Vec<u8>, KmsError> {
    decode_with_alphabet(input.trim(), true)
}

/// Validates that a decrypted DEK slice is exactly 32 bytes (`DEK_LEN`).
pub(crate) fn decode_exact_dek(raw: &[u8], provider: &str) -> Result<[u8; DEK_LEN], KmsError> {
    if raw.len() != DEK_LEN {
        return Err(KmsError::Response(format!(
            "{provider} returned unwrapped DEK of {} bytes (expected {DEK_LEN})",
            raw.len()
        )));
    }
    let mut dek = [0_u8; DEK_LEN];
    dek.copy_from_slice(raw);
    Ok(dek)
}

/// Computes lowercase hex-encoded SHA-256 digest of `data`.
#[cfg(feature = "aws")]
#[must_use]
pub(crate) fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    hex_lower(&digest)
}

/// Computes RFC 2104 HMAC-SHA256.
#[cfg(feature = "aws")]
#[must_use]
pub(crate) fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut key_block = [0_u8; BLOCK];
    if key.len() > BLOCK {
        let hashed = Sha256::digest(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36_u8; BLOCK];
    let mut opad = [0x5c_u8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let mut out = [0_u8; 32];
    out.copy_from_slice(&outer.finalize());
    out
}

/// Encodes `bytes` as lowercase hex.
#[cfg(feature = "aws")]
#[must_use]
pub(crate) fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn encode_with_alphabet(input: &[u8], alphabet: &[u8; 64], pad: bool) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(alphabet[((triple >> 18) & 0x3f) as usize] as char);
        out.push(alphabet[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(alphabet[((triple >> 6) & 0x3f) as usize] as char);
        } else if pad {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(alphabet[(triple & 0x3f) as usize] as char);
        } else if pad {
            out.push('=');
        }
    }
    out
}

fn decode_with_alphabet(input: &str, url_safe: bool) -> Result<Vec<u8>, KmsError> {
    let bytes = input.as_bytes();
    let stripped = bytes
        .strip_suffix(b"==")
        .map_or_else(|| bytes.strip_suffix(b"=").unwrap_or(bytes), |s| s);
    if stripped.len() % 4 == 1 {
        return Err(KmsError::Response("invalid base64 length".to_owned()));
    }
    let mut out = Vec::with_capacity((stripped.len() * 3) / 4);
    let mut i = 0_usize;
    while i < stripped.len() {
        let rem = stripped.len() - i;
        let v0 = decode_b64_char(stripped[i], url_safe)?;
        let v1 = decode_b64_char(stripped[i + 1], url_safe)?;
        out.push((v0 << 2) | (v1 >> 4));
        if rem >= 3 {
            let v2 = decode_b64_char(stripped[i + 2], url_safe)?;
            out.push((v1 << 4) | (v2 >> 2));
            if rem >= 4 {
                let v3 = decode_b64_char(stripped[i + 3], url_safe)?;
                out.push((v2 << 6) | v3);
            }
        }
        i += 4;
    }
    Ok(out)
}

fn decode_b64_char(b: u8, url_safe: bool) -> Result<u8, KmsError> {
    match b {
        b'A'..=b'Z' => Ok(b - b'A'),
        b'a'..=b'z' => Ok(b - b'a' + 26),
        b'0'..=b'9' => Ok(b - b'0' + 52),
        b'+' if !url_safe => Ok(62),
        b'/' if !url_safe => Ok(63),
        b'-' if url_safe => Ok(62),
        b'_' if url_safe => Ok(63),
        _ => Err(KmsError::Response("invalid base64 character".to_owned())),
    }
}
