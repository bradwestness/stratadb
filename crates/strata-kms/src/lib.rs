//! Pure-Rust Cloud KMS provider adapters implementing [`strata_node::security::KeyManagementService`]
//! for AWS KMS, Google Cloud KMS, Azure Key Vault, and `HashiCorp` Vault Transit.
//!
//! All adapters enforce HTTPS by default (opt-in `allow_http` for local emulators/tests),
//! disable HTTP redirects, bound response bodies to 64 KiB, redact secrets from `Debug` and
//! error strings, zeroize secret buffers on drop, retry transient `429`/`5xx`/transport failures
//! with bounded backoff, and run concurrent HTTP I/O on a dedicated transport runtime so callers
//! never deadlock inside synchronous or async runtimes.

#[cfg(feature = "aws")]
pub mod aws;
#[cfg(feature = "aws")]
mod aws_credentials;
#[cfg(feature = "azure")]
pub mod azure;
pub mod cache;
pub(crate) mod codec;
pub mod credentials;
#[cfg(feature = "gcp")]
pub mod gcp;
pub(crate) mod http;
#[cfg(feature = "vault")]
pub mod vault;

use std::fmt;
use std::sync::Arc;

use strata_node::security::{SecurityError, zeroize_bytes};
use thiserror::Error;

#[cfg(feature = "aws")]
pub use aws::{AwsKms, AwsKmsConfig};
#[cfg(feature = "azure")]
pub use azure::{AzureKeyVaultConfig, AzureKeyVaultKms, AzureWrapAlgorithm};
pub use cache::CachingKms;
#[cfg(feature = "azure")]
pub use credentials::azure_imds_token_provider;
#[cfg(feature = "gcp")]
pub use credentials::gcp_metadata_token_provider;
#[cfg(feature = "vault")]
pub use credentials::vault_file_token_provider;
#[cfg(feature = "aws")]
pub use credentials::{AwsCredentialProvider, AwsCredentials, default_aws_credential_provider};
#[cfg(feature = "gcp")]
pub use gcp::{GcpKms, GcpKmsConfig};
#[cfg(feature = "vault")]
pub use vault::{HashiCorpVaultConfig, HashiCorpVaultKms};

/// Callback returning a fresh `OAuth2` / bearer access token for cloud KMS APIs.
pub type TokenProvider = Arc<dyn Fn() -> Result<String, KmsError> + Send + Sync>;

/// Redacted secret wrapper preventing accidental credential printing in logs or `Debug` output
/// and zeroizing its heap buffer on drop.
#[derive(Clone, PartialEq, Eq)]
pub struct KmsSecret(String);

impl KmsSecret {
    /// Wraps a secret string.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Borrows the raw secret string strictly at the outbound request-signing boundary.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Returns `true` when the secret is empty or whitespace-only.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl Drop for KmsSecret {
    fn drop(&mut self) {
        let mut raw = std::mem::take(&mut self.0).into_bytes();
        zeroize_bytes(&mut raw);
    }
}

impl fmt::Debug for KmsSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KmsSecret(<redacted>)")
    }
}

impl From<String> for KmsSecret {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for KmsSecret {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

/// Errors raised while configuring or invoking a cloud KMS provider adapter.
#[derive(Debug, Error)]
pub enum KmsError {
    #[error("invalid KMS configuration: {0}")]
    Config(String),
    #[error("missing KMS credentials: {0}")]
    Credentials(String),
    #[error("KMS transport error: {0}")]
    Transport(String),
    #[error("KMS provider rejected request (HTTP {status}): {message}")]
    Provider { status: u16, message: String },
    #[error("invalid KMS provider response: {0}")]
    Response(String),
}

impl KmsError {
    /// Returns `true` when this error represents a retryable transient outage (`429`, `5xx`, or
    /// network/timeout failure).
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::Transport(_) => true,
            Self::Provider { status, .. } => *status == 429 || (*status >= 500 && *status <= 599),
            Self::Config(_) | Self::Credentials(_) | Self::Response(_) => false,
        }
    }
}

impl From<KmsError> for SecurityError {
    fn from(err: KmsError) -> Self {
        if err.is_transient() {
            Self::Transient(err.to_string())
        } else if matches!(err, KmsError::Config(_)) {
            Self::InvalidConfig(err.to_string())
        } else {
            Self::Crypto(err.to_string())
        }
    }
}
