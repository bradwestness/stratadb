//! JWKS parsing and cryptographic JWS verification (`HS256`, `RS256`, `ES256`) for
//! [`super::JwtVerifier`]. Pure deterministic verification with zero ambient clocks or RNG.

use std::collections::BTreeMap;
use std::fmt;

use ring::signature::{
    ECDSA_P256_SHA256_FIXED, RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents, UnparsedPublicKey,
};
use serde::Deserialize;

use super::SecurityError;
use super::jwt::{b64url_decode, ct_eq, hmac_sha256};
use super::kms::zeroize_bytes;

/// Maximum accepted JWKS JSON document size (`1 MiB`).
pub const MAX_JWKS_JSON_BYTES: usize = 1024 * 1024;

/// Maximum number of verification keys retained from a single JWKS document.
pub const MAX_JWKS_KEYS: usize = 256;

/// Minimum symmetric secret length for `HS256` (`oct`) JWKs (256 bits per RFC 7518 §3.2).
pub const MIN_HS256_SECRET_BYTES: usize = 32;

/// Cryptographic key material used to verify a JWT signature (`HS256`, `RS256`, or `ES256`).
#[derive(Clone, PartialEq, Eq)]
pub enum VerificationKey {
    /// Symmetric HMAC-SHA256 shared secret (`alg = "HS256"`).
    Hs256(Vec<u8>),
    /// RSA public key modulus (`n`) and exponent (`e`) in big-endian bytes (`alg = "RS256"`).
    Rs256 { n: Vec<u8>, e: Vec<u8> },
    /// P-256 ECDSA public key coordinates (`x`, `y`), each 32 bytes big-endian (`alg = "ES256"`).
    Es256 { x: Vec<u8>, y: Vec<u8> },
}

impl fmt::Debug for VerificationKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hs256(secret) => f
                .debug_tuple("Hs256")
                .field(&format!("<redacted:{}B>", secret.len()))
                .finish(),
            Self::Rs256 { n, e } => f
                .debug_struct("Rs256")
                .field("n_bytes", &n.len())
                .field("e_bytes", &e.len())
                .finish(),
            Self::Es256 { x, y } => f
                .debug_struct("Es256")
                .field("x_bytes", &x.len())
                .field("y_bytes", &y.len())
                .finish(),
        }
    }
}

impl Drop for VerificationKey {
    fn drop(&mut self) {
        if let Self::Hs256(secret) = self {
            zeroize_bytes(secret);
        }
    }
}

#[derive(Deserialize)]
struct JwksDocument {
    keys: Vec<JwkEntry>,
}

#[derive(Deserialize)]
struct JwkEntry {
    kty: String,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default, rename = "use")]
    key_use: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    k: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    crv: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}

/// Parses an RFC 7517 JWKS JSON payload into a `kid -> VerificationKey` map.
///
/// Supports `RSA` (`RS256`), `EC` on `P-256` (`ES256`), and `oct` (`HS256`) signing keys.
/// Keys marked with `use != "sig"` or unsupported key types/curves are skipped safely.
pub fn parse_jwks_json(raw: &str) -> Result<BTreeMap<String, VerificationKey>, SecurityError> {
    if raw.len() > MAX_JWKS_JSON_BYTES {
        return Err(SecurityError::InvalidConfig(format!(
            "JWKS document exceeds {MAX_JWKS_JSON_BYTES} bytes"
        )));
    }
    let doc: JwksDocument = serde_json::from_str(raw)
        .map_err(|e| SecurityError::InvalidConfig(format!("invalid JWKS JSON: {e}")))?;
    let mut keys = BTreeMap::new();
    for entry in doc.keys {
        if keys.len() >= MAX_JWKS_KEYS {
            break;
        }
        if entry.key_use.as_deref().is_some_and(|usage| usage != "sig") {
            continue;
        }
        let Some(kid) = entry.kid.clone().filter(|k| !k.trim().is_empty()) else {
            continue;
        };
        if let Some(key) = parse_jwk_entry(&entry)? {
            keys.insert(kid, key);
        }
    }
    Ok(keys)
}

fn parse_jwk_entry(entry: &JwkEntry) -> Result<Option<VerificationKey>, SecurityError> {
    match entry.kty.as_str() {
        "RSA" => parse_rsa_jwk(entry),
        "EC" => parse_ec_p256_jwk(entry),
        "oct" => parse_oct_jwk(entry),
        _ => Ok(None),
    }
}

fn parse_rsa_jwk(entry: &JwkEntry) -> Result<Option<VerificationKey>, SecurityError> {
    if entry.alg.as_deref().is_some_and(|a| a != "RS256") {
        return Ok(None);
    }
    let (Some(n_b64), Some(e_b64)) = (entry.n.as_deref(), entry.e.as_deref()) else {
        return Err(SecurityError::InvalidConfig(
            "RSA JWK missing n or e parameter".to_owned(),
        ));
    };
    let n = b64url_decode(n_b64)?;
    let e = b64url_decode(e_b64)?;
    if n.len() < 256 || e.is_empty() {
        return Err(SecurityError::InvalidConfig(
            "RSA JWK modulus must be at least 2048 bits".to_owned(),
        ));
    }
    Ok(Some(VerificationKey::Rs256 { n, e }))
}

fn parse_ec_p256_jwk(entry: &JwkEntry) -> Result<Option<VerificationKey>, SecurityError> {
    if entry.crv.as_deref() != Some("P-256") || entry.alg.as_deref().is_some_and(|a| a != "ES256") {
        return Ok(None);
    }
    let (Some(x_b64), Some(y_b64)) = (entry.x.as_deref(), entry.y.as_deref()) else {
        return Err(SecurityError::InvalidConfig(
            "EC P-256 JWK missing x or y coordinate".to_owned(),
        ));
    };
    let x = b64url_decode(x_b64)?;
    let y = b64url_decode(y_b64)?;
    if x.len() != 32 || y.len() != 32 {
        return Err(SecurityError::InvalidConfig(
            "EC P-256 JWK coordinates must each be 32 bytes".to_owned(),
        ));
    }
    Ok(Some(VerificationKey::Es256 { x, y }))
}

fn parse_oct_jwk(entry: &JwkEntry) -> Result<Option<VerificationKey>, SecurityError> {
    if entry.alg.as_deref().is_some_and(|a| a != "HS256") {
        return Ok(None);
    }
    let Some(k_b64) = entry.k.as_deref() else {
        return Err(SecurityError::InvalidConfig(
            "oct JWK missing k parameter".to_owned(),
        ));
    };
    let secret = b64url_decode(k_b64)?;
    if secret.len() < MIN_HS256_SECRET_BYTES {
        return Err(SecurityError::InvalidConfig(format!(
            "oct JWK secret must be at least {MIN_HS256_SECRET_BYTES} bytes"
        )));
    }
    Ok(Some(VerificationKey::Hs256(secret)))
}

/// Verifies a JWS signature against `key`, enforcing strict algorithm-to-key binding
/// (preventing alg-confusion attacks such as signing an RSA public key with `HS256`).
pub(super) fn verify_jws_signature(
    alg: &str,
    key: &VerificationKey,
    signing_input: &[u8],
    signature: &[u8],
) -> Result<(), SecurityError> {
    match (alg, key) {
        ("HS256", VerificationKey::Hs256(secret)) => {
            let expected = hmac_sha256(secret, signing_input);
            if ct_eq(&expected, signature) {
                Ok(())
            } else {
                Err(SecurityError::Unauthenticated(
                    "invalid JWT signature".to_owned(),
                ))
            }
        }
        ("RS256", VerificationKey::Rs256 { n, e }) => {
            let components = RsaPublicKeyComponents {
                n: n.as_slice(),
                e: e.as_slice(),
            };
            components
                .verify(&RSA_PKCS1_2048_8192_SHA256, signing_input, signature)
                .map_err(|_| SecurityError::Unauthenticated("invalid RS256 signature".to_owned()))
        }
        ("ES256", VerificationKey::Es256 { x, y }) => {
            if x.len() != 32 || y.len() != 32 || signature.len() != 64 {
                return Err(SecurityError::Unauthenticated(
                    "invalid ES256 key or signature length".to_owned(),
                ));
            }
            let mut uncompressed = [0_u8; 65];
            uncompressed[0] = 0x04;
            uncompressed[1..33].copy_from_slice(x);
            uncompressed[33..65].copy_from_slice(y);
            let verifier = UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, &uncompressed);
            verifier
                .verify(signing_input, signature)
                .map_err(|_| SecurityError::Unauthenticated("invalid ES256 signature".to_owned()))
        }
        ("HS256" | "RS256" | "ES256", _) => Err(SecurityError::Unauthenticated(format!(
            "JWT algorithm {alg:?} does not match key type"
        ))),
        _ => Err(SecurityError::Unauthenticated(format!(
            "unsupported JWT algorithm {alg:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hs256_debug_redacts_secret_and_oct_jwk_enforces_minimum_length() {
        let key = VerificationKey::Hs256(b"super-secret-32-byte-hmac-key!!!".to_vec());
        let dbg = format!("{key:?}");
        assert!(!dbg.contains("super-secret"));
        assert!(dbg.contains("<redacted:32B>"));

        // Short 4-byte oct JWK must be rejected.
        let short_jwks =
            r#"{"keys":[{"kty":"oct","kid":"k1","use":"sig","alg":"HS256","k":"c2hvcnQ"}]}"#;
        assert!(parse_jwks_json(short_jwks).is_err());
    }
}
