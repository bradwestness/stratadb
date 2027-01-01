//! KMS envelope-encryption configuration (`[network.security.kms]`) supporting local static KEKs
//! (including decrypt-only rotated KEKs) as well as AWS KMS, GCP Cloud KMS, Azure Key Vault,
//! and `HashiCorp` Vault Transit via `strata-kms` with automatic cloud credential refresh.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use strata_kms::cache::DEFAULT_CACHE_CAPACITY;
use strata_kms::{
    AwsKms, AwsKmsConfig, AzureKeyVaultConfig, AzureKeyVaultKms, AzureWrapAlgorithm, CachingKms,
    GcpKms, GcpKmsConfig, HashiCorpVaultConfig, HashiCorpVaultKms, KmsSecret,
    azure_imds_token_provider, default_aws_credential_provider, gcp_metadata_token_provider,
    vault_file_token_provider,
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
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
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
    /// Optional retired local KEKs (`key_id -> 64-char hex`) permitted for decryption only.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub decrypt_local_keys: BTreeMap<String, String>,
    /// Optional retired local KEK file paths (`key_id -> path`) permitted for decryption only.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub decrypt_local_key_paths: BTreeMap<String, PathBuf>,
    /// Optional additional trusted `key_id`s permitted for envelope decryption (e.g. retired
    /// cloud KMS keys during rotation). The active `key_id` is always allowed automatically.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub allowed_decrypt_key_ids: BTreeSet<String>,
    /// Optional KMS endpoint URL (required for `azure` and `vault`; optional override for `aws`/`gcp`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Cloud region (required for `provider = "aws"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Static AWS access key ID (falls back to env/IRSA/ECS/IMDSv2 when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id: Option<String>,
    /// Static AWS secret access key (falls back to env/IRSA/ECS/IMDSv2 when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key: Option<String>,
    /// Optional AWS STS session token (falls back to env/IRSA/ECS/IMDSv2 when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token: Option<String>,
    /// Optional static `OAuth2` Bearer or Vault token (falls back to metadata/file/env when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_token: Option<String>,
    /// Optional Vault token file path (reloaded dynamically; falls back to `VAULT_TOKEN_FILE`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault_token_path: Option<PathBuf>,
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

impl fmt::Debug for KmsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KmsConfig")
            .field("enabled", &self.enabled)
            .field("provider", &self.provider)
            .field("key_id", &self.key_id)
            .field(
                "local_key_hex",
                &self.local_key_hex.as_ref().map(|_| "<redacted>"),
            )
            .field("local_key_path", &self.local_key_path)
            .field(
                "decrypt_local_keys",
                &self.decrypt_local_keys.keys().collect::<Vec<_>>(),
            )
            .field("decrypt_local_key_paths", &self.decrypt_local_key_paths)
            .field("allowed_decrypt_key_ids", &self.allowed_decrypt_key_ids)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "access_token",
                &self.access_token.as_ref().map(|_| "<redacted>"),
            )
            .field("vault_token_path", &self.vault_token_path)
            .field("vault_mount", &self.vault_mount)
            .field("vault_namespace", &self.vault_namespace)
            .field("azure_algorithm", &self.azure_algorithm)
            .field("encryption_context", &self.encryption_context)
            .field("cache_ttl_secs", &self.cache_ttl_secs)
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

impl Default for KmsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            provider: KmsProviderKind::Local,
            key_id: None,
            local_key_hex: None,
            local_key_path: None,
            decrypt_local_keys: BTreeMap::new(),
            decrypt_local_key_paths: BTreeMap::new(),
            allowed_decrypt_key_ids: BTreeSet::new(),
            endpoint: None,
            region: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            access_token: None,
            vault_token_path: None,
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
    /// Returns the complete trusted set of `key_id`s permitted when unwrapping stored `STEN`
    /// envelopes (active `key_id` plus any configured retired/rotation decrypt keys).
    #[must_use]
    pub fn effective_allowed_decrypt_key_ids(&self) -> BTreeSet<String> {
        let mut allowed = self.allowed_decrypt_key_ids.clone();
        if let Some(active) = &self.key_id
            && !active.trim().is_empty()
        {
            allowed.insert(active.clone());
        }
        allowed.extend(self.decrypt_local_keys.keys().cloned());
        allowed.extend(self.decrypt_local_key_paths.keys().cloned());
        allowed
    }

    /// Validates KMS configuration and provider-specific requirements when enabled.
    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.key_id.as_deref().is_none_or(|s| s.trim().is_empty()) {
            bail!("security.kms.key_id must be non-empty when security.kms.enabled = true");
        }
        match self.provider {
            KmsProviderKind::Local => self.validate_local_kms()?,
            KmsProviderKind::Aws => {
                require_non_empty(self.region.as_deref(), "security.kms.region (aws)")?;
            }
            KmsProviderKind::Gcp => {}
            KmsProviderKind::Azure => {
                require_non_empty(
                    self.endpoint.as_deref(),
                    "security.kms.endpoint (azure vault URL)",
                )?;
            }
            KmsProviderKind::Vault => {
                require_non_empty(
                    self.endpoint.as_deref(),
                    "security.kms.endpoint (Vault address)",
                )?;
            }
        }
        Ok(())
    }

    fn validate_local_kms(&self) -> Result<()> {
        if self.local_key_hex.is_none() && self.local_key_path.is_none() {
            bail!(
                "security.kms requires local_key_hex or local_key_path when provider = \"local\""
            );
        }
        if let Some(hex) = &self.local_key_hex {
            let _ = decode_kek_hex(hex)?;
        }
        for (id, hex) in &self.decrypt_local_keys {
            if id.trim().is_empty() {
                bail!("security.kms.decrypt_local_keys key_id must be non-empty");
            }
            let _ = decode_kek_hex(hex)?;
        }
        for id in self.decrypt_local_key_paths.keys() {
            if id.trim().is_empty() {
                bail!("security.kms.decrypt_local_key_paths key_id must be non-empty");
            }
        }
        Ok(())
    }

    /// Loads the configured [`LocalStaticKms`] (active + decrypt-only rotated KEKs) and active `key_id`.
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
        let mut kms = LocalStaticKms::new();
        for (id, hex) in &self.decrypt_local_keys {
            kms.insert_decrypt_only_key(id.clone(), decode_kek_hex(hex)?);
        }
        for (id, path) in &self.decrypt_local_key_paths {
            kms.insert_decrypt_only_key(id.clone(), read_kek_file(path)?);
        }
        kms.insert_key(key_id.clone(), read_local_kek(self)?);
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
                let Some((_, local)) = self.load_local_kms()? else {
                    return Ok(None);
                };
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
        let region = self.region.clone().unwrap_or_default();
        let mut cfg = AwsKmsConfig::new(region.clone());
        cfg.endpoint.clone_from(&self.endpoint);
        cfg.access_key_id.clone_from(&self.access_key_id);
        cfg.secret_access_key = self.secret_access_key.clone().map(KmsSecret::new);
        cfg.session_token = self.session_token.clone().map(KmsSecret::new);
        if cfg.access_key_id.is_none() || cfg.secret_access_key.is_none() {
            cfg.credential_provider = Some(default_aws_credential_provider(region));
        }
        cfg.encryption_context.clone_from(&self.encryption_context);
        cfg.allowed_decrypt_key_ids = self.effective_allowed_decrypt_key_ids();
        cfg.allow_http = self.allow_http;
        AwsKms::new(cfg).context("initialize AWS KMS adapter")
    }

    fn build_gcp_kms(&self) -> Result<GcpKms> {
        let token_provider = if self.access_token.is_none() {
            Some(gcp_metadata_token_provider())
        } else {
            None
        };
        let cfg = GcpKmsConfig {
            endpoint: self.endpoint.clone(),
            access_token: self.access_token.clone().map(KmsSecret::new),
            token_provider,
            allowed_decrypt_key_ids: self.effective_allowed_decrypt_key_ids(),
            allow_http: self.allow_http,
            ..GcpKmsConfig::default()
        };
        GcpKms::new(cfg).context("initialize GCP Cloud KMS adapter")
    }

    fn build_azure_kms(&self) -> Result<AzureKeyVaultKms> {
        let mut cfg = AzureKeyVaultConfig::new(self.endpoint.clone().unwrap_or_default());
        cfg.algorithm = self.azure_algorithm;
        cfg.access_token = self.access_token.clone().map(KmsSecret::new);
        if cfg.access_token.is_none() {
            cfg.token_provider = Some(azure_imds_token_provider());
        }
        cfg.allowed_decrypt_key_ids = self.effective_allowed_decrypt_key_ids();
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
        if cfg.token.is_none() {
            cfg.token_provider = Some(vault_file_token_provider(self.vault_token_path.clone()));
        }
        cfg.allowed_decrypt_key_ids = self.effective_allowed_decrypt_key_ids();
        cfg.allow_http = self.allow_http;
        HashiCorpVaultKms::new(cfg).context("initialize HashiCorp Vault Transit KMS adapter")
    }
}

fn read_local_kek(cfg: &KmsConfig) -> Result<[u8; DEK_LEN]> {
    if let Some(path) = &cfg.local_key_path {
        read_kek_file(path)
    } else if let Some(hex) = &cfg.local_key_hex {
        decode_kek_hex(hex)
    } else {
        bail!("missing KMS key material")
    }
}

fn read_kek_file(path: &Path) -> Result<[u8; DEK_LEN]> {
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

fn require_non_empty(val: Option<&str>, label: &str) -> Result<()> {
    if val.is_none_or(|s| s.trim().is_empty()) {
        bail!("{label} is required");
    }
    Ok(())
}
