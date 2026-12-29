//! Cloud-neutral security primitives: OIDC/JWT bearer verification, namespace-scoped RBAC,
//! anti-self-lockout validation, and KMS-agnostic envelope encryption (`docs/security.md`).

pub mod envelope;
pub mod jwks;
pub mod jwt;
pub mod rbac;
#[cfg(test)]
mod tests;

use thiserror::Error;

pub use envelope::{
    DEK_LEN, ENVELOPE_MAGIC, ENVELOPE_VERSION, EnvelopeCipher, KeyManagementService,
    LocalStaticKms, NONCE_LEN, WrappedDek,
};
pub use jwks::{MAX_JWKS_JSON_BYTES, MAX_JWKS_KEYS, VerificationKey, parse_jwks_json};
pub use jwt::{
    DEFAULT_CLOCK_SKEW_SECS, JwtClaims, JwtVerifier, MAX_TOKEN_CACHE_ENTRIES, OidcVerifierConfig,
    b64url_encode, hmac_sha256, sign_hs256_token,
};
pub use rbac::{
    AccessLevel, AuthMode, CallerIdentity, DEFAULT_CLUSTER_ADMIN_ROLE, NamespaceAccess, RbacPolicy,
};

/// Errors raised by authentication, authorization, and KMS envelope encryption.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SecurityError {
    #[error("unauthenticated: {0}")]
    Unauthenticated(String),
    #[error("unauthenticated: unknown JWT kid {0:?}")]
    UnknownKid(String),
    #[error("permission denied on namespace {namespace:?} (requires {required} access)")]
    PermissionDenied {
        namespace: String,
        required: AccessLevel,
    },
    #[error("self-lockout prevented: caller would lose admin access on namespace {namespace:?}")]
    SelfLockout { namespace: String },
    #[error("invalid security configuration: {0}")]
    InvalidConfig(String),
    #[error("unknown KMS key_id {0:?}")]
    UnknownKeyId(String),
    #[error("envelope encryption/decryption failed: {0}")]
    Crypto(String),
}
