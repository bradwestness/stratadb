//! `HashiCorp` Vault Transit Secrets Engine adapter (`/v1/{mount}/encrypt/{key}` & `decrypt`).

use std::collections::BTreeSet;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use strata_node::security::{DEK_LEN, KeyManagementService, SecurityError, WrappedDek};

use crate::codec::{base64_decode, base64_encode, decode_exact_dek};
use crate::http::{
    DEFAULT_KMS_TIMEOUT, KmsHttpClient, check_allowed_decrypt_key_id, provider_http_error,
    validate_kms_endpoint, validate_vault_key_id, validate_vault_mount,
};
use crate::{KmsError, KmsSecret, TokenProvider};

const DEFAULT_TRANSIT_MOUNT: &str = "transit";

/// Configuration for [`HashiCorpVaultKms`].
#[derive(Clone)]
pub struct HashiCorpVaultConfig {
    /// Vault server base address (e.g. `https://vault.internal:8200`).
    pub address: String,
    /// Transit secrets engine mount path (defaults to `"transit"`).
    pub mount: String,
    /// Optional Vault Enterprise namespace (`X-Vault-Namespace`; falls back to `VAULT_NAMESPACE`).
    pub namespace: Option<String>,
    /// Optional static Vault token (falls back to `token_provider` or `VAULT_TOKEN`).
    pub token: Option<KmsSecret>,
    /// Optional dynamic token provider (e.g., Vault `AppRole` / Kubernetes auth refresher).
    pub token_provider: Option<TokenProvider>,
    /// Optional trusted `key_id` allowlist enforced on `unwrap_dek` (empty allows any `key_id`).
    pub allowed_decrypt_key_ids: BTreeSet<String>,
    /// Outbound HTTP timeout (defaults to 10 seconds).
    pub timeout: Duration,
    /// Allow plain `http://` endpoints (strictly for local dev/emulators).
    pub allow_http: bool,
}

impl HashiCorpVaultConfig {
    /// Creates a config targeting `address` with mount `"transit"` and `VAULT_TOKEN` fallback.
    #[must_use]
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            mount: DEFAULT_TRANSIT_MOUNT.to_owned(),
            namespace: None,
            token: None,
            token_provider: None,
            allowed_decrypt_key_ids: BTreeSet::new(),
            timeout: DEFAULT_KMS_TIMEOUT,
            allow_http: false,
        }
    }
}

/// `HashiCorp` Vault Transit implementation of [`KeyManagementService`].
pub struct HashiCorpVaultKms {
    base_url: String,
    mount: String,
    namespace: Option<String>,
    token: Option<KmsSecret>,
    token_provider: Option<TokenProvider>,
    allowed_decrypt_key_ids: BTreeSet<String>,
    http: KmsHttpClient,
}

impl HashiCorpVaultKms {
    /// Validates `cfg` and constructs a new [`HashiCorpVaultKms`] client.
    pub fn new(cfg: HashiCorpVaultConfig) -> Result<Self, KmsError> {
        let url = validate_kms_endpoint(&cfg.address, cfg.allow_http)?;
        let base_url = url.as_str().trim_end_matches('/').to_owned();
        let mount = cfg.mount.trim_matches('/').to_owned();
        validate_vault_mount(&mount)?;
        let http = KmsHttpClient::new(cfg.timeout)?;
        Ok(Self {
            base_url,
            mount,
            namespace: cfg.namespace,
            token: cfg.token,
            token_provider: cfg.token_provider,
            allowed_decrypt_key_ids: cfg.allowed_decrypt_key_ids,
            http,
        })
    }

    fn vault_token(&self) -> Result<String, KmsError> {
        if let Some(provider) = &self.token_provider {
            let tok = provider()?;
            if !tok.trim().is_empty() {
                return Ok(tok);
            }
        }
        if let Some(static_tok) = &self.token
            && !static_tok.is_empty()
        {
            return Ok(static_tok.expose().to_owned());
        }
        if let Ok(tok) = std::env::var("VAULT_TOKEN")
            && !tok.trim().is_empty()
        {
            return Ok(tok);
        }
        Err(KmsError::Credentials(
            "missing HashiCorp Vault token (set token, token_provider, or VAULT_TOKEN)".to_owned(),
        ))
    }

    fn post_transit(&self, op: &str, key_id: &str, body: Vec<u8>) -> Result<Vec<u8>, KmsError> {
        validate_vault_key_id(key_id)?;
        let token = self.vault_token()?;
        let url = format!("{}/v1/{}/{op}/{key_id}", self.base_url, self.mount);
        let mut headers = vec![
            ("content-type".to_owned(), "application/json".to_owned()),
            ("x-vault-token".to_owned(), token),
        ];
        let ns = self
            .namespace
            .clone()
            .or_else(|| std::env::var("VAULT_NAMESPACE").ok())
            .filter(|s| !s.trim().is_empty());
        if let Some(namespace) = ns {
            headers.push(("x-vault-namespace".to_owned(), namespace));
        }
        let resp = self.http.post_bytes(url, headers, body)?;
        if !(200..300).contains(&resp.status) {
            return Err(provider_http_error(resp.status, &resp.body));
        }
        Ok(resp.body)
    }
}

impl KeyManagementService for HashiCorpVaultKms {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        let body = serde_json::to_vec(&json!({
            "plaintext": base64_encode(plaintext_dek),
        }))
        .map_err(|e| KmsError::Config(format!("encode Vault encrypt request: {e}")))?;
        let raw = self.post_transit("encrypt", key_id, body)?;
        let resp: VaultResponse<VaultEncryptData> = serde_json::from_slice(&raw)
            .map_err(|e| KmsError::Response(format!("decode Vault encrypt response: {e}")))?;
        if resp.data.ciphertext.trim().is_empty() {
            return Err(KmsError::Response("Vault returned empty ciphertext".to_owned()).into());
        }
        Ok(WrappedDek {
            key_id: key_id.to_owned(),
            wrapped_key: resp.data.ciphertext.into_bytes(),
        })
    }

    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError> {
        check_allowed_decrypt_key_id(
            &self.allowed_decrypt_key_ids,
            &wrapped.key_id,
            "HashiCorp Vault",
        )?;
        let ciphertext = std::str::from_utf8(&wrapped.wrapped_key)
            .map_err(|_| KmsError::Config("Vault wrapped DEK must be valid UTF-8".to_owned()))?;
        if ciphertext.trim().is_empty() {
            return Err(KmsError::Config("Vault wrapped DEK must be non-empty".to_owned()).into());
        }
        let body = serde_json::to_vec(&json!({ "ciphertext": ciphertext }))
            .map_err(|e| KmsError::Config(format!("encode Vault decrypt request: {e}")))?;
        let raw = self.post_transit("decrypt", &wrapped.key_id, body)?;
        let resp: VaultResponse<VaultDecryptData> = serde_json::from_slice(&raw)
            .map_err(|e| KmsError::Response(format!("decode Vault decrypt response: {e}")))?;
        let plain = base64_decode(&resp.data.plaintext)?;
        Ok(decode_exact_dek(&plain, "HashiCorp Vault")?)
    }
}

#[derive(Deserialize)]
struct VaultResponse<T> {
    data: T,
}

#[derive(Deserialize)]
struct VaultEncryptData {
    ciphertext: String,
}

#[derive(Deserialize)]
struct VaultDecryptData {
    plaintext: String,
}
