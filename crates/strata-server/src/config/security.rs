//! Transport TLS / mTLS, OIDC/JWKS/RBAC, and KMS envelope-encryption configuration
//! (`[network.security]`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use strata_node::security::{
    AuthMode, DEFAULT_CLOCK_SKEW_SECS, DEFAULT_CLUSTER_ADMIN_ROLE, DEK_LEN, LocalStaticKms,
    NamespaceAccess,
};

/// Default periodic JWKS refresh interval (24 hours).
pub const DEFAULT_JWKS_REFRESH_INTERVAL_SECS: u64 = 24 * 60 * 60;

/// Server or peer mutual-TLS certificate configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_ca_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub require_client_cert: bool,
    /// Optional SNI server name override used by peer TLS clients (e.g. `"localhost"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_name: Option<String>,
}

impl TlsConfig {
    /// Returns `true` when TLS is enabled (`cert_path` or `key_path` configured).
    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        self.cert_path.is_some() || self.key_path.is_some()
    }

    /// Validates TLS certificate/key pairing and mutual-TLS CA requirements.
    pub fn validate(&self, section: &str) -> Result<()> {
        if self.cert_path.is_some() != self.key_path.is_some() {
            bail!("{section}: cert_path and key_path must both be set when TLS is enabled");
        }
        if self.require_client_cert && !self.is_enabled() {
            bail!("{section}: require_client_cert requires cert_path and key_path");
        }
        if self.require_client_cert && self.client_ca_path.is_none() {
            bail!("{section}: require_client_cert requires client_ca_path");
        }
        Ok(())
    }
}

/// Client authentication and RBAC configuration (`AuthMode::Disabled | Mtls | Oidc`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    #[serde(default)]
    pub mode: AuthMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
    /// Explicit JWKS endpoint URL (defaults to OIDC discovery / `{issuer}/.well-known/jwks.json`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwks_uri: Option<String>,
    /// Periodic background JWKS refresh interval in seconds (default 24h).
    #[serde(default = "default_jwks_refresh_interval_secs")]
    pub jwks_refresh_interval_secs: u64,
    /// Optional static JWKS JSON file path (loaded at startup for offline/test deployments).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub static_jwks_path: Option<PathBuf>,
    #[serde(default = "default_cluster_admin_role")]
    pub cluster_admin_role: String,
    #[serde(default = "default_clock_skew_secs")]
    pub clock_skew_secs: u64,
    /// Declarative namespace RBAC grants (`namespace -> NamespaceAccess`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub namespace_grants: BTreeMap<String, NamespaceAccess>,
    /// Explicit role grants for verified mTLS client certificate subjects (`mtls:<sha256-hex>`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mtls_subject_roles: BTreeMap<String, BTreeSet<String>>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: AuthMode::Disabled,
            issuer: None,
            audience: None,
            jwks_uri: None,
            jwks_refresh_interval_secs: default_jwks_refresh_interval_secs(),
            static_jwks_path: None,
            cluster_admin_role: default_cluster_admin_role(),
            clock_skew_secs: default_clock_skew_secs(),
            namespace_grants: BTreeMap::new(),
            mtls_subject_roles: BTreeMap::new(),
        }
    }
}

impl AuthConfig {
    /// Validates authentication settings for the selected [`AuthMode`].
    pub fn validate(&self, client_tls: &TlsConfig) -> Result<()> {
        if self.cluster_admin_role.trim().is_empty() {
            bail!("security.auth.cluster_admin_role must be non-empty");
        }
        match self.mode {
            AuthMode::Disabled => Ok(()),
            AuthMode::Mtls => {
                if !client_tls.require_client_cert {
                    bail!(
                        "security.auth.mode = \"mtls\" requires security.tls.require_client_cert = true"
                    );
                }
                Ok(())
            }
            AuthMode::Oidc => {
                if self.issuer.as_deref().is_none_or(|s| s.trim().is_empty()) {
                    bail!("security.auth.mode = \"oidc\" requires a non-empty issuer");
                }
                if self.audience.as_deref().is_none_or(|s| s.trim().is_empty()) {
                    bail!("security.auth.mode = \"oidc\" requires a non-empty audience");
                }
                if self.jwks_refresh_interval_secs == 0 {
                    bail!("security.auth.jwks_refresh_interval_secs must be >= 1");
                }
                Ok(())
            }
        }
    }
}

/// Optional KMS envelope encryption configuration (`[network.security.kms]`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct KmsConfig {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub enabled: bool,
    /// Active Key Encryption Key identifier stamped into object envelopes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
    /// Optional 64-character hex-encoded 256-bit local KEK (for self-hosted / dev KMS).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_key_hex: Option<String>,
    /// Optional path to a file containing either 32 raw bytes or a 64-char hex 256-bit KEK.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_key_path: Option<PathBuf>,
}

impl KmsConfig {
    /// Validates KMS configuration and ensures key material is specified when enabled.
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.key_id.as_deref().is_none_or(|s| s.trim().is_empty()) {
            bail!("security.kms.key_id must be non-empty when security.kms.enabled = true");
        }
        if self.local_key_hex.is_none() && self.local_key_path.is_none() {
            bail!(
                "security.kms requires local_key_hex or local_key_path when security.kms.enabled = true"
            );
        }
        if let Some(hex) = &self.local_key_hex {
            let _ = decode_kek_hex(hex)?;
        }
        Ok(())
    }

    /// Loads the configured [`LocalStaticKms`] and active `key_id` when KMS is enabled.
    pub fn load_local_kms(&self) -> Result<Option<(String, LocalStaticKms)>> {
        if !self.enabled {
            return Ok(None);
        }
        self.validate()?;
        let key_id = self.key_id.clone().unwrap_or_default();
        let kek = if let Some(path) = &self.local_key_path {
            let raw = std::fs::read(path)
                .with_context(|| format!("read KMS key file {}", path.display()))?;
            if raw.len() == DEK_LEN {
                let mut buf = [0_u8; DEK_LEN];
                buf.copy_from_slice(&raw);
                buf
            } else {
                let text = String::from_utf8(raw)
                    .context("KMS key file must be 32 raw bytes or 64-char UTF-8 hex")?;
                decode_kek_hex(&text)?
            }
        } else if let Some(hex) = &self.local_key_hex {
            decode_kek_hex(hex)?
        } else {
            bail!("missing KMS key material");
        };
        let mut kms = LocalStaticKms::new();
        kms.insert_key(key_id.clone(), kek);
        Ok(Some((key_id, kms)))
    }
}

fn decode_kek_hex(raw: &str) -> Result<[u8; DEK_LEN]> {
    let trimmed = raw.trim();
    if trimmed.len() != DEK_LEN * 2 {
        bail!(
            "security.kms key must be exactly {} hex characters (got {})",
            DEK_LEN * 2,
            trimmed.len()
        );
    }
    let mut out = [0_u8; DEK_LEN];
    for (i, slot) in out.iter_mut().enumerate() {
        let pair = &trimmed[i * 2..i * 2 + 2];
        *slot = u8::from_str_radix(pair, 16)
            .with_context(|| format!("invalid hex byte in KMS key at offset {}", i * 2))?;
    }
    Ok(out)
}

/// Combined TLS, peer mTLS, OIDC/RBAC, and KMS security configuration section.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SecurityConfig {
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub peer_tls: TlsConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub kms: KmsConfig,
}

impl SecurityConfig {
    /// Validates client TLS, peer mTLS, auth, and KMS settings together.
    pub fn validate(&self) -> Result<()> {
        self.tls.validate("security.tls")?;
        self.peer_tls.validate("security.peer_tls")?;
        let peer_tls_configured = self.peer_tls.is_enabled()
            || self.peer_tls.client_ca_path.is_some()
            || self.peer_tls.require_client_cert;
        if peer_tls_configured && !self.tls.is_enabled() {
            bail!(
                "security.peer_tls requires security.tls to be enabled on the shared gRPC listener"
            );
        }
        if self.peer_tls.require_client_cert && !self.tls.require_client_cert {
            bail!(
                "security.peer_tls.require_client_cert = true requires security.tls.require_client_cert = true on the shared gRPC listener"
            );
        }
        self.auth.validate(&self.tls)?;
        self.kms.validate()
    }
}

fn default_cluster_admin_role() -> String {
    DEFAULT_CLUSTER_ADMIN_ROLE.to_owned()
}

const fn default_clock_skew_secs() -> u64 {
    DEFAULT_CLOCK_SKEW_SECS
}

const fn default_jwks_refresh_interval_secs() -> u64 {
    DEFAULT_JWKS_REFRESH_INTERVAL_SECS
}
