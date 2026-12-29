//! Deterministic, zero-unsafe OIDC/JWT (`HS256`, `RS256`, `ES256`) bearer token verifier with
//! clock-skew tolerance (`300 s`) and bounded SHA-256 validation caching (`docs/security.md`).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::SecurityError;
use super::jwks::{VerificationKey, parse_jwks_json, verify_jws_signature};
use super::rbac::CallerIdentity;

/// Default JWT `exp`/`nbf` clock-skew tolerance (5 minutes, per `docs/security.md`).
pub const DEFAULT_CLOCK_SKEW_SECS: u64 = 300;

/// Maximum validated JWT entries retained in [`JwtVerifier`]'s deterministic cache.
pub const MAX_TOKEN_CACHE_ENTRIES: usize = 4096;

/// OIDC/JWT verifier configuration (zero ambient clocks; `now_secs` is passed explicitly).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OidcVerifierConfig {
    pub issuer: String,
    pub audience: String,
    pub clock_skew_secs: u64,
    pub keys: BTreeMap<String, VerificationKey>,
}

impl OidcVerifierConfig {
    /// Creates a new config with the default 300-second clock-skew tolerance.
    #[must_use]
    pub fn new(issuer: impl Into<String>, audience: impl Into<String>) -> Self {
        Self {
            issuer: issuer.into(),
            audience: audience.into(),
            clock_skew_secs: DEFAULT_CLOCK_SKEW_SECS,
            keys: BTreeMap::new(),
        }
    }

    /// Registers a symmetric HMAC-SHA256 verification key by `kid`.
    pub fn add_hs256_key(&mut self, kid: impl Into<String>, secret: impl Into<Vec<u8>>) {
        self.keys
            .insert(kid.into(), VerificationKey::Hs256(secret.into()));
    }

    /// Registers an RSA (`RS256`) public key by `kid` (`n`, `e` big-endian bytes).
    pub fn add_rs256_key(&mut self, kid: impl Into<String>, n: Vec<u8>, e: Vec<u8>) {
        self.keys
            .insert(kid.into(), VerificationKey::Rs256 { n, e });
    }

    /// Registers an EC P-256 (`ES256`) public key by `kid` (`x`, `y` 32-byte big-endian coordinates).
    pub fn add_es256_key(&mut self, kid: impl Into<String>, x: Vec<u8>, y: Vec<u8>) {
        self.keys
            .insert(kid.into(), VerificationKey::Es256 { x, y });
    }

    /// Loads keys from an RFC 7517 JWKS JSON string into this verifier configuration.
    pub fn add_jwks_json(&mut self, raw: &str) -> Result<usize, SecurityError> {
        let parsed = parse_jwks_json(raw)?;
        let count = parsed.len();
        self.keys.extend(parsed);
        Ok(count)
    }
}

/// Standard OIDC/JWT claims payload supported by [`JwtVerifier`] and [`sign_hs256_token`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JwtClaims {
    pub sub: String,
    pub iss: String,
    pub aud: AudienceClaim,
    pub exp: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nbf: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub azp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scp: Option<String>,
}

/// JWT `aud` claim accepting either a single string or an array of strings (RFC 7519 §4.1.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AudienceClaim {
    Single(String),
    Many(Vec<String>),
}

impl Default for AudienceClaim {
    fn default() -> Self {
        Self::Single(String::new())
    }
}

impl AudienceClaim {
    fn contains(&self, expected: &str) -> bool {
        match self {
            Self::Single(aud) => aud == expected,
            Self::Many(list) => list.iter().any(|aud| aud == expected),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct JwtHeader {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    typ: Option<String>,
}

#[derive(Clone, Debug)]
struct CachedToken {
    identity: CallerIdentity,
    exp: u64,
}

/// Deterministic JWT bearer verifier with bounded SHA-256 token cache.
#[derive(Clone, Debug)]
pub struct JwtVerifier {
    config: OidcVerifierConfig,
    cache: BTreeMap<[u8; 32], CachedToken>,
}

impl JwtVerifier {
    /// Creates a new [`JwtVerifier`] from `config`.
    pub fn new(config: OidcVerifierConfig) -> Result<Self, SecurityError> {
        if config.issuer.trim().is_empty() || config.audience.trim().is_empty() {
            return Err(SecurityError::InvalidConfig(
                "OIDC issuer and audience must be non-empty".to_owned(),
            ));
        }
        Ok(Self {
            config,
            cache: BTreeMap::new(),
        })
    }

    /// Number of currently cached verified tokens.
    #[must_use]
    pub fn cache_len(&self) -> usize {
        self.cache.len()
    }

    /// Returns the configured JWT `exp`/`nbf` clock-skew tolerance in seconds.
    #[must_use]
    pub const fn clock_skew_secs(&self) -> u64 {
        self.config.clock_skew_secs
    }

    /// Atomically replaces the active JWKS key set and clears cached tokens if any key changed.
    pub fn replace_keys(&mut self, keys: BTreeMap<String, VerificationKey>) {
        if self.config.keys != keys {
            self.config.keys = keys;
            self.cache.clear();
        }
    }

    /// Verifies an `Authorization: Bearer <token>` header at explicit Unix time `now_secs`.
    pub fn verify_bearer(
        &mut self,
        authorization_header: &str,
        now_secs: u64,
    ) -> Result<CallerIdentity, SecurityError> {
        self.verify_bearer_with_expiry(authorization_header, now_secs)
            .map(|(identity, _)| identity)
    }

    /// Verifies an `Authorization: Bearer <token>` header at explicit Unix time `now_secs`,
    /// returning both the verified [`CallerIdentity`] and the token's `exp` Unix timestamp.
    pub fn verify_bearer_with_expiry(
        &mut self,
        authorization_header: &str,
        now_secs: u64,
    ) -> Result<(CallerIdentity, u64), SecurityError> {
        let token = authorization_header
            .strip_prefix("Bearer ")
            .or_else(|| authorization_header.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                SecurityError::Unauthenticated(
                    "missing Bearer token in authorization header".to_owned(),
                )
            })?;

        let token_hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if let Some(cached) = self.cache.get(&token_hash) {
            if cached.exp.saturating_add(self.config.clock_skew_secs) >= now_secs {
                return Ok((cached.identity.clone(), cached.exp));
            }
            self.cache.remove(&token_hash);
        }

        let (identity, exp) = self.verify_token_uncached(token, now_secs)?;
        self.insert_cache(
            token_hash,
            CachedToken {
                identity: identity.clone(),
                exp,
            },
        );
        Ok((identity, exp))
    }

    fn verify_token_uncached(
        &self,
        token: &str,
        now_secs: u64,
    ) -> Result<(CallerIdentity, u64), SecurityError> {
        let mut parts = token.split('.');
        let (Some(h_b64), Some(p_b64), Some(s_b64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(SecurityError::Unauthenticated(
                "malformed JWT segment count".to_owned(),
            ));
        };

        let header_bytes = b64url_decode(h_b64)?;
        let header: JwtHeader = serde_json::from_slice(&header_bytes)
            .map_err(|_| SecurityError::Unauthenticated("invalid JWT header JSON".to_owned()))?;
        let kid = header
            .kid
            .as_deref()
            .ok_or_else(|| SecurityError::Unauthenticated("JWT header missing kid".to_owned()))?;
        let key = self
            .config
            .keys
            .get(kid)
            .ok_or_else(|| SecurityError::UnknownKid(kid.to_owned()))?;

        let signing_input = format!("{h_b64}.{p_b64}");
        let actual_sig = b64url_decode(s_b64)?;
        verify_jws_signature(&header.alg, key, signing_input.as_bytes(), &actual_sig)?;

        let claims_bytes = b64url_decode(p_b64)?;
        let claims: JwtClaims = serde_json::from_slice(&claims_bytes)
            .map_err(|_| SecurityError::Unauthenticated("invalid JWT claims JSON".to_owned()))?;
        self.validate_claims(&claims, now_secs)?;
        Ok((claims_to_identity(claims.clone()), claims.exp))
    }

    fn validate_claims(&self, claims: &JwtClaims, now_secs: u64) -> Result<(), SecurityError> {
        if claims.sub.trim().is_empty() {
            return Err(SecurityError::Unauthenticated(
                "JWT missing subject claim".to_owned(),
            ));
        }
        if claims.iss != self.config.issuer {
            return Err(SecurityError::Unauthenticated(
                "JWT issuer mismatch".to_owned(),
            ));
        }
        if !claims.aud.contains(&self.config.audience) {
            return Err(SecurityError::Unauthenticated(
                "JWT audience mismatch".to_owned(),
            ));
        }
        if claims.exp.saturating_add(self.config.clock_skew_secs) < now_secs {
            return Err(SecurityError::Unauthenticated("JWT expired".to_owned()));
        }
        if let Some(nbf) = claims.nbf
            && nbf > now_secs.saturating_add(self.config.clock_skew_secs)
        {
            return Err(SecurityError::Unauthenticated(
                "JWT not yet valid".to_owned(),
            ));
        }
        Ok(())
    }

    fn insert_cache(&mut self, key: [u8; 32], entry: CachedToken) {
        if self.cache.len() >= MAX_TOKEN_CACHE_ENTRIES
            && let Some(oldest_key) = self
                .cache
                .iter()
                .min_by_key(|(_, v)| v.exp)
                .map(|(k, _)| *k)
        {
            self.cache.remove(&oldest_key);
        }
        self.cache.insert(key, entry);
    }
}

fn claims_to_identity(claims: JwtClaims) -> CallerIdentity {
    let roles: BTreeSet<String> = claims.roles.into_iter().collect();
    let mut scopes = BTreeSet::new();
    for raw in [claims.scope, claims.scp].into_iter().flatten() {
        for s in raw.split_whitespace() {
            scopes.insert(s.to_owned());
        }
    }
    CallerIdentity {
        sub: claims.sub,
        client_id: claims.azp.or(claims.client_id),
        roles,
        scopes,
    }
}

/// Signs an `HS256` JWT using `kid` and `secret` (useful for deterministic tests and CLI tooling).
pub fn sign_hs256_token(
    kid: &str,
    secret: &[u8],
    claims: &JwtClaims,
) -> Result<String, SecurityError> {
    let header = JwtHeader {
        alg: "HS256".to_owned(),
        kid: Some(kid.to_owned()),
        typ: Some("JWT".to_owned()),
    };
    let h_json = serde_json::to_vec(&header)
        .map_err(|e| SecurityError::Crypto(format!("encode JWT header: {e}")))?;
    let p_json = serde_json::to_vec(claims)
        .map_err(|e| SecurityError::Crypto(format!("encode JWT claims: {e}")))?;
    let signing_input = format!("{}.{}", b64url_encode(&h_json), b64url_encode(&p_json));
    let sig = hmac_sha256(secret, signing_input.as_bytes());
    Ok(format!("{signing_input}.{}", b64url_encode(&sig)))
}

/// Computes RFC 2104 HMAC-SHA256 in pure, safe Rust.
#[must_use]
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0_u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36_u8; BLOCK_SIZE];
    let mut opad = [0x5c_u8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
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
    outer.finalize().into()
}

pub(super) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Encodes bytes as unpadded base64url (RFC 4648 §5).
#[must_use]
pub fn b64url_encode(input: &[u8]) -> String {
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
        out.push(B64_ALPHABET[((triple >> 18) & 0x3F) as usize] as char);
        out.push(B64_ALPHABET[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(B64_ALPHABET[((triple >> 6) & 0x3F) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(B64_ALPHABET[(triple & 0x3F) as usize] as char);
        }
    }
    out
}

pub(super) fn b64url_decode(input: &str) -> Result<Vec<u8>, SecurityError> {
    let bytes = input.as_bytes();
    if bytes.len() % 4 == 1 {
        return Err(SecurityError::Unauthenticated(
            "invalid base64url length".to_owned(),
        ));
    }
    let mut out = Vec::with_capacity((bytes.len() * 3) / 4);
    let mut i = 0;
    while i < bytes.len() {
        let rem = bytes.len() - i;
        let v0 = b64_val(bytes[i])?;
        let v1 = b64_val(bytes[i + 1])?;
        out.push((v0 << 2) | (v1 >> 4));
        if rem > 2 {
            let v2 = b64_val(bytes[i + 2])?;
            out.push((v1 << 4) | (v2 >> 2));
            if rem > 3 {
                let v3 = b64_val(bytes[i + 3])?;
                out.push((v2 << 6) | v3);
            }
        }
        i += 4;
    }
    Ok(out)
}

fn b64_val(b: u8) -> Result<u8, SecurityError> {
    match b {
        b'A'..=b'Z' => Ok(b - b'A'),
        b'a'..=b'z' => Ok(b - b'a' + 26),
        b'0'..=b'9' => Ok(b - b'0' + 52),
        b'-' => Ok(62),
        b'_' => Ok(63),
        _ => Err(SecurityError::Unauthenticated(
            "invalid base64url byte".to_owned(),
        )),
    }
}
