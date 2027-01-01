//! Azure Key Vault REST API (`wrapkey` / `unwrapkey`, `api-version=7.4`) adapter.

use std::collections::BTreeSet;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;
use strata_node::security::{DEK_LEN, KeyManagementService, SecurityError, WrappedDek};

use crate::codec::{base64url_decode, base64url_encode, decode_exact_dek};
use crate::http::{
    DEFAULT_KMS_TIMEOUT, KmsHttpClient, check_allowed_decrypt_key_id, provider_http_error,
    validate_azure_key_id, validate_kms_endpoint,
};
use crate::{KmsError, KmsSecret, TokenProvider};

const AZURE_API_VERSION: &str = "7.4";

/// Key wrapping algorithm supported by Azure Key Vault (`wrapkey` / `unwrapkey`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum AzureWrapAlgorithm {
    /// RSA-OAEP with SHA-256 (default for Azure Key Vault RSA/HSM keys).
    #[default]
    #[serde(rename = "RSA-OAEP-256")]
    RsaOaep256,
    /// AES-256 Key Wrap (for Azure Managed HSM / oct-HSM symmetric keys).
    #[serde(rename = "A256KW")]
    A256Kw,
}

impl AzureWrapAlgorithm {
    /// Wire algorithm string sent in Azure Key Vault `alg` JSON field.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RsaOaep256 => "RSA-OAEP-256",
            Self::A256Kw => "A256KW",
        }
    }
}

/// Configuration for [`AzureKeyVaultKms`].
#[derive(Clone)]
pub struct AzureKeyVaultConfig {
    /// Vault base URL (e.g. `https://my-vault.vault.azure.net`).
    pub vault_url: String,
    /// Wrapping algorithm (`RSA-OAEP-256` or `A256KW`).
    pub algorithm: AzureWrapAlgorithm,
    /// Optional static Entra ID / Managed Identity Bearer access token.
    pub access_token: Option<KmsSecret>,
    /// Optional dynamic token provider for Managed Identity token rotation.
    pub token_provider: Option<TokenProvider>,
    /// Optional trusted `key_id` allowlist enforced on `unwrap_dek` (empty allows any `key_id`).
    pub allowed_decrypt_key_ids: BTreeSet<String>,
    /// Outbound HTTP timeout (defaults to 10 seconds).
    pub timeout: Duration,
    /// Allow plain `http://` endpoints (strictly for local emulators/tests).
    pub allow_http: bool,
}

impl AzureKeyVaultConfig {
    /// Creates a config targeting `vault_url` using `RSA-OAEP-256` and environment credentials.
    #[must_use]
    pub fn new(vault_url: impl Into<String>) -> Self {
        Self {
            vault_url: vault_url.into(),
            algorithm: AzureWrapAlgorithm::default(),
            access_token: None,
            token_provider: None,
            allowed_decrypt_key_ids: BTreeSet::new(),
            timeout: DEFAULT_KMS_TIMEOUT,
            allow_http: false,
        }
    }
}

/// Azure Key Vault implementation of [`KeyManagementService`].
///
/// Expects `key_id` as either `{key_name}` or `{key_name}/{key_version}`.
pub struct AzureKeyVaultKms {
    vault_url: String,
    algorithm: AzureWrapAlgorithm,
    access_token: Option<KmsSecret>,
    token_provider: Option<TokenProvider>,
    allowed_decrypt_key_ids: BTreeSet<String>,
    http: KmsHttpClient,
}

impl AzureKeyVaultKms {
    /// Validates `cfg` and constructs a new [`AzureKeyVaultKms`] client.
    pub fn new(cfg: AzureKeyVaultConfig) -> Result<Self, KmsError> {
        let url = validate_kms_endpoint(&cfg.vault_url, cfg.allow_http)?;
        let vault_url = url.as_str().trim_end_matches('/').to_owned();
        let http = KmsHttpClient::new(cfg.timeout)?;
        Ok(Self {
            vault_url,
            algorithm: cfg.algorithm,
            access_token: cfg.access_token,
            token_provider: cfg.token_provider,
            allowed_decrypt_key_ids: cfg.allowed_decrypt_key_ids,
            http,
        })
    }

    fn bearer_token(&self) -> Result<String, KmsError> {
        if let Some(provider) = &self.token_provider {
            let token = provider()?;
            if !token.trim().is_empty() {
                return Ok(token);
            }
        }
        if let Some(static_tok) = &self.access_token
            && !static_tok.is_empty()
        {
            return Ok(static_tok.expose().to_owned());
        }
        if let Ok(tok) = std::env::var("AZURE_KEY_VAULT_ACCESS_TOKEN")
            && !tok.trim().is_empty()
        {
            return Ok(tok);
        }
        Err(KmsError::Credentials(
            "missing Azure Key Vault token (set access_token, token_provider, or AZURE_KEY_VAULT_ACCESS_TOKEN)".to_owned(),
        ))
    }

    fn post_key_op(&self, key_id: &str, op: &str, value_b64url: &str) -> Result<Vec<u8>, KmsError> {
        validate_azure_key_id(key_id)?;
        let token = self.bearer_token()?;
        let url = format!(
            "{}/keys/{key_id}/{op}?api-version={AZURE_API_VERSION}",
            self.vault_url
        );
        let body = serde_json::to_vec(&json!({
            "alg": self.algorithm.as_str(),
            "value": value_b64url,
        }))
        .map_err(|e| KmsError::Config(format!("encode Azure {op} request: {e}")))?;
        let headers = vec![
            ("content-type".to_owned(), "application/json".to_owned()),
            ("authorization".to_owned(), format!("Bearer {token}")),
        ];
        let resp = self.http.post_bytes(url, headers, body)?;
        if !(200..300).contains(&resp.status) {
            return Err(provider_http_error(resp.status, &resp.body));
        }
        let decoded: AzureKeyOpResponse = serde_json::from_slice(&resp.body)
            .map_err(|e| KmsError::Response(format!("decode Azure {op} response: {e}")))?;
        base64url_decode(&decoded.value)
    }
}

impl KeyManagementService for AzureKeyVaultKms {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        let wrapped_key = self.post_key_op(key_id, "wrapkey", &base64url_encode(plaintext_dek))?;
        if wrapped_key.is_empty() {
            return Err(KmsError::Response(
                "Azure Key Vault returned empty wrapped key".to_owned(),
            )
            .into());
        }
        Ok(WrappedDek {
            key_id: key_id.to_owned(),
            wrapped_key,
        })
    }

    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError> {
        if wrapped.wrapped_key.is_empty() {
            return Err(KmsError::Config("wrapped DEK must be non-empty".to_owned()).into());
        }
        check_allowed_decrypt_key_id(
            &self.allowed_decrypt_key_ids,
            &wrapped.key_id,
            "Azure Key Vault",
        )?;
        let plain = self.post_key_op(
            &wrapped.key_id,
            "unwrapkey",
            &base64url_encode(&wrapped.wrapped_key),
        )?;
        Ok(decode_exact_dek(&plain, "Azure Key Vault")?)
    }
}

#[derive(Deserialize)]
struct AzureKeyOpResponse {
    value: String,
}
