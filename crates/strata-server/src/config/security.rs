//! Transport TLS / mTLS, OIDC/JWKS/RBAC, and KMS envelope-encryption configuration
//! (`[network.security]`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use strata_node::security::{
    AuthMode, DEFAULT_CLOCK_SKEW_SECS, DEFAULT_CLUSTER_ADMIN_ROLE, NamespaceAccess,
};

pub use super::kms::{DEFAULT_KMS_CACHE_TTL_SECS, KmsConfig, KmsProviderKind};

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
        if self.tls.require_client_cert
            && self.peer_tls.require_client_cert
            && self.peer_tls.client_ca_path == self.tls.client_ca_path
        {
            bail!(
                "security.peer_tls.client_ca_path must be distinct from security.tls.client_ca_path when both client and peer mTLS are enabled"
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
