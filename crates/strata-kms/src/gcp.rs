//! Google Cloud KMS REST v1 adapter (`:encrypt` / `:decrypt`).

use std::collections::BTreeSet;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use strata_node::security::{DEK_LEN, KeyManagementService, SecurityError, WrappedDek};

use crate::codec::{base64_decode, base64_encode, decode_exact_dek};
use crate::http::{
    DEFAULT_KMS_TIMEOUT, KmsHttpClient, check_allowed_decrypt_key_id, provider_http_error,
    validate_gcp_key_resource, validate_kms_endpoint,
};
use crate::{KmsError, KmsSecret, TokenProvider};

const DEFAULT_GCP_KMS_ENDPOINT: &str = "https://cloudkms.googleapis.com";

/// Configuration for [`GcpKms`].
#[derive(Clone)]
pub struct GcpKmsConfig {
    /// Optional custom endpoint URL (defaults to `https://cloudkms.googleapis.com`).
    pub endpoint: Option<String>,
    /// Optional static `OAuth2` Bearer access token.
    pub access_token: Option<KmsSecret>,
    /// Optional dynamic token provider (e.g., GCE metadata / workload identity refresher).
    pub token_provider: Option<TokenProvider>,
    /// Optional trusted `key_id` allowlist enforced on `unwrap_dek` (empty allows any `key_id`).
    pub allowed_decrypt_key_ids: BTreeSet<String>,
    /// Outbound HTTP timeout (defaults to 10 seconds).
    pub timeout: Duration,
    /// Allow plain `http://` endpoints (strictly for local emulators/tests).
    pub allow_http: bool,
}

impl Default for GcpKmsConfig {
    fn default() -> Self {
        Self {
            endpoint: None,
            access_token: None,
            token_provider: None,
            allowed_decrypt_key_ids: BTreeSet::new(),
            timeout: DEFAULT_KMS_TIMEOUT,
            allow_http: false,
        }
    }
}

/// Google Cloud KMS REST v1 implementation of [`KeyManagementService`].
///
/// Expects `key_id` in canonical Cloud KMS resource form:
/// `projects/{project}/locations/{location}/keyRings/{ring}/cryptoKeys/{key}`.
pub struct GcpKms {
    base_url: String,
    access_token: Option<KmsSecret>,
    token_provider: Option<TokenProvider>,
    allowed_decrypt_key_ids: BTreeSet<String>,
    http: KmsHttpClient,
}

impl GcpKms {
    /// Validates `cfg` and constructs a new [`GcpKms`] client.
    pub fn new(cfg: GcpKmsConfig) -> Result<Self, KmsError> {
        let raw_endpoint = cfg
            .endpoint
            .unwrap_or_else(|| DEFAULT_GCP_KMS_ENDPOINT.to_owned());
        let url = validate_kms_endpoint(&raw_endpoint, cfg.allow_http)?;
        let base_url = url.as_str().trim_end_matches('/').to_owned();
        let http = KmsHttpClient::new(cfg.timeout)?;
        Ok(Self {
            base_url,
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
        for env_key in ["GCP_KMS_ACCESS_TOKEN", "GOOGLE_OAUTH_ACCESS_TOKEN"] {
            if let Ok(tok) = std::env::var(env_key)
                && !tok.trim().is_empty()
            {
                return Ok(tok);
            }
        }
        Err(KmsError::Credentials(
            "missing GCP KMS access token (set access_token, token_provider, or GCP_KMS_ACCESS_TOKEN)".to_owned(),
        ))
    }

    fn post_action(&self, key_id: &str, action: &str, body: Vec<u8>) -> Result<Vec<u8>, KmsError> {
        validate_gcp_key_resource(key_id)?;
        let token = self.bearer_token()?;
        let url = format!("{}/v1/{key_id}:{action}", self.base_url);
        let headers = vec![
            ("content-type".to_owned(), "application/json".to_owned()),
            ("authorization".to_owned(), format!("Bearer {token}")),
        ];
        let resp = self.http.post_bytes(url, headers, body)?;
        if !(200..300).contains(&resp.status) {
            return Err(provider_http_error(resp.status, &resp.body));
        }
        Ok(resp.body)
    }
}

impl KeyManagementService for GcpKms {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        let body = serde_json::to_vec(&json!({
            "plaintext": base64_encode(plaintext_dek),
        }))
        .map_err(|e| KmsError::Config(format!("encode GCP encrypt request: {e}")))?;
        let raw = self.post_action(key_id, "encrypt", body)?;
        let resp: GcpEncryptResponse = serde_json::from_slice(&raw)
            .map_err(|e| KmsError::Response(format!("decode GCP encrypt response: {e}")))?;
        let wrapped_key = base64_decode(&resp.ciphertext)?;
        if wrapped_key.is_empty() {
            return Err(KmsError::Response("GCP KMS returned empty ciphertext".to_owned()).into());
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
        check_allowed_decrypt_key_id(&self.allowed_decrypt_key_ids, &wrapped.key_id, "GCP KMS")?;
        let body = serde_json::to_vec(&json!({
            "ciphertext": base64_encode(&wrapped.wrapped_key),
        }))
        .map_err(|e| KmsError::Config(format!("encode GCP decrypt request: {e}")))?;
        let raw = self.post_action(&wrapped.key_id, "decrypt", body)?;
        let resp: GcpDecryptResponse = serde_json::from_slice(&raw)
            .map_err(|e| KmsError::Response(format!("decode GCP decrypt response: {e}")))?;
        let plain = base64_decode(&resp.plaintext)?;
        Ok(decode_exact_dek(&plain, "GCP KMS")?)
    }
}

#[derive(Deserialize)]
struct GcpEncryptResponse {
    ciphertext: String,
}

#[derive(Deserialize)]
struct GcpDecryptResponse {
    plaintext: String,
}
