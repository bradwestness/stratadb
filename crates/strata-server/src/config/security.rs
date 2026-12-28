//! Transport TLS / mTLS and OIDC/RBAC configuration sections (`[network.security]`).

use std::path::PathBuf;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use strata_node::security::{AuthMode, DEFAULT_CLOCK_SKEW_SECS, DEFAULT_CLUSTER_ADMIN_ROLE};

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
    #[serde(default = "default_cluster_admin_role")]
    pub cluster_admin_role: String,
    #[serde(default = "default_clock_skew_secs")]
    pub clock_skew_secs: u64,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: AuthMode::Disabled,
            issuer: None,
            audience: None,
            cluster_admin_role: default_cluster_admin_role(),
            clock_skew_secs: default_clock_skew_secs(),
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
                Ok(())
            }
        }
    }
}

/// Combined TLS, peer mTLS, and OIDC/RBAC security configuration section.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SecurityConfig {
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub peer_tls: TlsConfig,
    #[serde(default)]
    pub auth: AuthConfig,
}

impl SecurityConfig {
    /// Validates client TLS, peer mTLS, and auth settings together.
    pub fn validate(&self) -> Result<()> {
        self.tls.validate("security.tls")?;
        self.peer_tls.validate("security.peer_tls")?;
        self.auth.validate(&self.tls)
    }
}

fn default_cluster_admin_role() -> String {
    DEFAULT_CLUSTER_ADMIN_ROLE.to_owned()
}

const fn default_clock_skew_secs() -> u64 {
    DEFAULT_CLOCK_SKEW_SECS
}
