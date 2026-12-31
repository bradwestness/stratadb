//! KMS envelope-encryption configuration (`[network.security.kms]`) supporting local static KEKs
//! as well as AWS KMS, GCP Cloud KMS, Azure Key Vault, and `HashiCorp` Vault Transit via `strata-kms`.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use strata_kms::cache::DEFAULT_CACHE_CAPACITY;
use strata_kms::{
    AwsKms, AwsKmsConfig, AzureKeyVaultConfig, AzureKeyVaultKms, AzureWrapAlgorithm, CachingKms,
    GcpKms, GcpKmsConfig, HashiCorpVaultConfig, HashiCorpVaultKms, KmsSecret,
};
use strata_node::security::{DEK_LEN, KeyManagementService, LocalStaticKms};

/// Default TTL in seconds for caching unwrapped DEKs in remote cloud KMS providers.
pub const DEFAULT_KMS_CACHE_TTL_SECS: u64 = 60;

/// KMS backend provider selected via `[network.security.kms].provider`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum KmsProviderKind {
    /// Local static 256-bit KEK (`local_key_hex` or `local_key_path`).
    #[default]
    Local,
    /// AWS KMS (`TrentService.Encrypt`/`Decrypt` with `SigV4` signing).
    Aws,
    /// Google Cloud KMS REST v1 (`:encrypt`/`:decrypt`).
    Gcp,
    /// Azure Key Vault REST API (`wrapkey`/`unwrapkey`).
    Azure,
    /// `HashiCorp` Vault Transit secrets engine.
    Vault,
}

/// Optional KMS envelope encryption configuration (`[network.security.kms]`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct KmsConfig {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub enabled: bool,
    /// KMS backend provider (`local`, `aws`, `gcp`, `azure`, or `vault`).
    #[serde(default)]
    pub provider: KmsProviderKind,
    /// Active Key Encryption Key identifier stamped into object envelopes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
    /// Optional 64-character hex-encoded 256-bit local KEK (for `provider = "local"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_key_hex: Option<String>,
    /// Optional path to a file containing either 32 raw bytes or a 64-char hex 256-bit KEK.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_key_path: Option<PathBuf>,
    /// Optional KMS endpoint URL (required for `azure` and `vault`; optional override for `aws`/`gcp`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Cloud region (required for `provider = "aws"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Static AWS access key ID (falls back to `AWS_ACCESS_KEY_ID` when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,
    /// Static AWS secret access key (falls back to `AWS_SECRET_ACCESS_KEY` when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<String>,
    /// Optional AWS STS session token (falls back to `AWS_SESSION_TOKEN` when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<String>,
    /// Optional static `OAuth2` Bearer or Vault token (falls back to provider env vars when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_token: Option<String>,
    /// Optional Vault Transit mount path (defaults to `"transit"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault_mount: Option<String>,
    /// Optional Vault Enterprise namespace (`X-Vault-Namespace`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault_namespace: Option<String>,
    /// Azure Key Vault wrap algorithm (`RSA-OAEP-256` or `A256KW`).
    #[serde(default)]
    pub azure_algorithm: AzureWrapAlgorithm,
    /// Optional AWS KMS encryption context key-value pairs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub encryption_context: BTreeMap<String, String>,
    /// DEK unwrap cache TTL in seconds for cloud providers (`0` disables caching; default `60`).
    #[serde(default = "default_kms_cache_ttl_secs")]
    pub cache_ttl_secs: u64,
    /// Allow plain `http://` KMS endpoints (strictly for local dev/emulators).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_http: bool,
}

impl Default for KmsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            provider: KmsProviderKind::Local,
            key_id: None,
            local_key_hex: None,
            local_key_path: None,
            endpoint: None,
            region: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            access_token: None,
            vault_mount: None,
            vault_namespace: None,
            azure_algorithm: AzureWrapAlgorithm::default(),
            encryption_context: BTreeMap::new(),
            cache_ttl_secs: DEFAULT_KMS_CACHE_TTL_SECS,
            allow_http: false,
        }
    }
}

impl KmsConfig {
    /// Validates KMS configuration and provider-specific requirements when enabled.
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.key_id.as_deref().is_none_or(|s| s.trim().is_empty()) {
            bail!("security.kms.key_id must be non-empty when security.kms.enabled = true");
        }
        match self.provider {
            KmsProviderKind::Local => {
                if self.local_key_hex.is_none() && self.local_key_path.is_none() {
                    bail!(
                        "security.kms requires local_key_hex or local_key_path when provider = \"local\""
                    );
                }
                if let Some(hex) = &self.local_key_hex {
                    let _ = decode_kek_hex(hex)?;
                }
            }
            KmsProviderKind::Aws => {
                if self.region.as_deref().is_none_or(|s| s.trim().is_empty()) {
                    bail!("security.kms.region is required when provider = \"aws\"");
                }
            }
            KmsProviderKind::Gcp => {}
            KmsProviderKind::Azure => {
                if self.endpoint.as_deref().is_none_or(|s| s.trim().is_empty()) {
                    bail!(
                        "security.kms.endpoint (vault URL) is required when provider = \"azure\""
                    );
                }
            }
            KmsProviderKind::Vault => {
                if self.endpoint.as_deref().is_none_or(|s| s.trim().is_empty()) {
                    bail!(
                        "security.kms.endpoint (Vault address) is required when provider = \"vault\""
                    );
                }
            }
        }
        Ok(())
    }

    /// Loads the configured [`LocalStaticKms`] and active `key_id` when local KMS is enabled.
    pub fn load_local_kms(&self) -> Result<Option<(String, LocalStaticKms)>> {
        if !self.enabled {
            return Ok(None);
        }
        self.validate()?;
        if self.provider != KmsProviderKind::Local {
            bail!(
                "load_local_kms called for non-local KMS provider {:?}; use build_kms()",
                self.provider
            );
        }
        let key_id = self.key_id.clone().unwrap_or_default();
        let kek = read_local_kek(self)?;
        let mut kms = LocalStaticKms::new();
        kms.insert_key(key_id.clone(), kek);
        Ok(Some((key_id, kms)))
    }

    /// Builds the configured local or cloud [`KeyManagementService`] provider and active `key_id`.
    pub fn build_kms(&self) -> Result<Option<(String, Arc<dyn KeyManagementService>)>> {
        if !self.enabled {
            return Ok(None);
        }
        self.validate()?;
        let key_id = self.key_id.clone().unwrap_or_default();
        let kms: Arc<dyn KeyManagementService> = match self.provider {
            KmsProviderKind::Local => {
                let mut local = LocalStaticKms::new();
                local.insert_key(key_id.clone(), read_local_kek(self)?);
                Arc::new(local)
            }
            KmsProviderKind::Aws => self.wrap_cached(self.build_aws_kms()?),
            KmsProviderKind::Gcp => self.wrap_cached(self.build_gcp_kms()?),
            KmsProviderKind::Azure => self.wrap_cached(self.build_azure_kms()?),
            KmsProviderKind::Vault => self.wrap_cached(self.build_vault_kms()?),
        };
        Ok(Some((key_id, kms)))
    }

    fn wrap_cached<K: KeyManagementService + 'static>(
        &self,
        inner: K,
    ) -> Arc<dyn KeyManagementService> {
        if self.cache_ttl_secs == 0 {
            Arc::new(inner)
        } else {
            Arc::new(CachingKms::new(
                inner,
                Duration::from_secs(self.cache_ttl_secs),
                DEFAULT_CACHE_CAPACITY,
            ))
        }
    }

    fn build_aws_kms(&self) -> Result<AwsKms> {
        let mut cfg = AwsKmsConfig::new(self.region.clone().unwrap_or_default());
        cfg.endpoint.clone_from(&self.endpoint);
        cfg.access_key_id.clone_from(&self.access_key_id);
        cfg.secret_access_key = self.secret_access_key.clone().map(KmsSecret::new);
        cfg.session_token = self.session_token.clone().map(KmsSecret::new);
        cfg.encryption_context.clone_from(&self.encryption_context);
        cfg.allow_http = self.allow_http;
        AwsKms::new(cfg).context("initialize AWS KMS adapter")
    }

    fn build_gcp_kms(&self) -> Result<GcpKms> {
        let cfg = GcpKmsConfig {
            endpoint: self.endpoint.clone(),
            access_token: self.access_token.clone().map(KmsSecret::new),
            allow_http: self.allow_http,
            ..GcpKmsConfig::default()
        };
        GcpKms::new(cfg).context("initialize GCP Cloud KMS adapter")
    }

    fn build_azure_kms(&self) -> Result<AzureKeyVaultKms> {
        let mut cfg = AzureKeyVaultConfig::new(self.endpoint.clone().unwrap_or_default());
        cfg.algorithm = self.azure_algorithm;
        cfg.access_token = self.access_token.clone().map(KmsSecret::new);
        cfg.allow_http = self.allow_http;
        AzureKeyVaultKms::new(cfg).context("initialize Azure Key Vault KMS adapter")
    }

    fn build_vault_kms(&self) -> Result<HashiCorpVaultKms> {
        let mut cfg = HashiCorpVaultConfig::new(self.endpoint.clone().unwrap_or_default());
        if let Some(mount) = &self.vault_mount {
            cfg.mount.clone_from(mount);
        }
        cfg.namespace.clone_from(&self.vault_namespace);
        cfg.token = self.access_token.clone().map(KmsSecret::new);
        cfg.allow_http = self.allow_http;
        HashiCorpVaultKms::new(cfg).context("initialize HashiCorp Vault Transit KMS adapter")
    }
}

fn read_local_kek(cfg: &KmsConfig) -> Result<[u8; DEK_LEN]> {
    if let Some(path) = &cfg.local_key_path {
        let raw =
            std::fs::read(path).with_context(|| format!("read KMS key file {}", path.display()))?;
        if raw.len() == DEK_LEN {
            let mut buf = [0_u8; DEK_LEN];
            buf.copy_from_slice(&raw);
            Ok(buf)
        } else {
            let text = String::from_utf8(raw)
                .context("KMS key file must be 32 raw bytes or 64-char UTF-8 hex")?;
            decode_kek_hex(&text)
        }
    } else if let Some(hex) = &cfg.local_key_hex {
        decode_kek_hex(hex)
    } else {
        bail!("missing KMS key material")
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

const fn default_kms_cache_ttl_secs() -> u64 {
    DEFAULT_KMS_CACHE_TTL_SECS
}
