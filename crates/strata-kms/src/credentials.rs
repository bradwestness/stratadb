//! Dynamic cloud credential and token refresh providers for AWS (see `aws_credentials`),
//! GCP (GCE metadata), Azure (IMDS Managed Identity), and `HashiCorp` Vault (reloadable token file).

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;

#[cfg(feature = "aws")]
pub use crate::aws_credentials::{
    AwsCredentialProvider, AwsCredentials, default_aws_credential_provider,
};
use crate::http::{HttpMethod, KmsHttpClient, provider_http_error, validate_metadata_url};
use crate::{KmsError, KmsSecret, TokenProvider};

pub(crate) const DEFAULT_TOKEN_TTL: Duration = Duration::from_secs(300);
pub(crate) const REFRESH_SKEW: Duration = Duration::from_secs(60);
pub(crate) const METADATA_TIMEOUT: Duration = Duration::from_secs(3);

#[cfg(any(feature = "gcp", feature = "azure"))]
struct CachedToken {
    value: KmsSecret,
    expires_at: Instant,
}

#[cfg(any(feature = "gcp", feature = "azure"))]
fn ttl_with_skew(ttl_secs: u64) -> Duration {
    let raw = Duration::from_secs(ttl_secs.max(1));
    raw.saturating_sub(REFRESH_SKEW).max(Duration::from_secs(5))
}

/// Builds a cached GCP GCE metadata / GKE Workload Identity `OAuth2` token provider.
///
/// Honors `GCP_KMS_ACCESS_TOKEN` / `GOOGLE_OAUTH_ACCESS_TOKEN` first, then fetches from
/// `http://{GCE_METADATA_HOST}/computeMetadata/v1/instance/service-accounts/default/token`.
#[cfg(feature = "gcp")]
#[must_use]
pub fn gcp_metadata_token_provider() -> TokenProvider {
    let cache: Mutex<Option<CachedToken>> = Mutex::new(None);
    let client: Mutex<Option<Arc<KmsHttpClient>>> = Mutex::new(None);
    Arc::new(move || {
        for env_key in ["GCP_KMS_ACCESS_TOKEN", "GOOGLE_OAUTH_ACCESS_TOKEN"] {
            if let Ok(tok) = std::env::var(env_key)
                && !tok.trim().is_empty()
            {
                return Ok(tok);
            }
        }
        if let Some(cached) = read_cached_token(&cache) {
            return Ok(cached);
        }
        let http = get_or_init_http(&client, METADATA_TIMEOUT)?;
        let host = std::env::var("GCE_METADATA_HOST")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "metadata.google.internal".to_owned());
        let base = if host.starts_with("http://") || host.starts_with("https://") {
            host.trim_end_matches('/').to_owned()
        } else {
            format!("http://{}", host.trim_end_matches('/'))
        };
        let url = format!("{base}/computeMetadata/v1/instance/service-accounts/default/token");
        let _ = validate_metadata_url(
            &url,
            &["metadata.google.internal", "169.254.169.254"],
            "GCE_METADATA_HOST",
        )?;
        let resp = http.request_bytes(
            HttpMethod::Get,
            url,
            vec![("metadata-flavor".to_owned(), "Google".to_owned())],
            Vec::new(),
        )?;
        if !(200..300).contains(&resp.status) {
            return Err(provider_http_error(resp.status, &resp.body));
        }
        let parsed: GcpMetadataToken = serde_json::from_slice(&resp.body)
            .map_err(|e| KmsError::Response(format!("decode GCP metadata token: {e}")))?;
        let ttl = ttl_with_skew(parsed.expires_in.unwrap_or(300));
        write_cached_token(&cache, &parsed.access_token, ttl);
        Ok(parsed.access_token)
    })
}

#[cfg(feature = "gcp")]
#[derive(Deserialize)]
struct GcpMetadataToken {
    access_token: String,
    expires_in: Option<u64>,
}

/// Builds a cached Azure IMDS Managed Identity token provider for Azure Key Vault.
///
/// Honors `AZURE_KEY_VAULT_ACCESS_TOKEN` first, then fetches from
/// `{AZURE_IMDS_ENDPOINT}/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https%3A%2F%2Fvault.azure.net`.
#[cfg(feature = "azure")]
#[must_use]
pub fn azure_imds_token_provider() -> TokenProvider {
    let cache: Mutex<Option<CachedToken>> = Mutex::new(None);
    let client: Mutex<Option<Arc<KmsHttpClient>>> = Mutex::new(None);
    Arc::new(move || {
        if let Ok(tok) = std::env::var("AZURE_KEY_VAULT_ACCESS_TOKEN")
            && !tok.trim().is_empty()
        {
            return Ok(tok);
        }
        if let Some(cached) = read_cached_token(&cache) {
            return Ok(cached);
        }
        let http = get_or_init_http(&client, METADATA_TIMEOUT)?;
        let base = std::env::var("AZURE_IMDS_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "http://169.254.169.254".to_owned());
        let url = format!(
            "{}/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https%3A%2F%2Fvault.azure.net",
            base.trim_end_matches('/')
        );
        let _ = validate_metadata_url(&url, &["169.254.169.254"], "AZURE_IMDS_ENDPOINT")?;
        let resp = http.request_bytes(
            HttpMethod::Get,
            url,
            vec![("metadata".to_owned(), "true".to_owned())],
            Vec::new(),
        )?;
        if !(200..300).contains(&resp.status) {
            return Err(provider_http_error(resp.status, &resp.body));
        }
        let parsed: AzureImdsToken = serde_json::from_slice(&resp.body)
            .map_err(|e| KmsError::Response(format!("decode Azure IMDS token: {e}")))?;
        let ttl_secs = parsed
            .expires_in
            .as_deref()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(300);
        write_cached_token(&cache, &parsed.access_token, ttl_with_skew(ttl_secs));
        Ok(parsed.access_token)
    })
}

#[cfg(feature = "azure")]
#[derive(Deserialize)]
struct AzureImdsToken {
    access_token: String,
    expires_in: Option<String>,
}

/// Builds a reloadable `HashiCorp` Vault token provider reading from `token_path` (or
/// `VAULT_TOKEN_FILE` env var, falling back to `VAULT_TOKEN`).
#[cfg(feature = "vault")]
#[must_use]
pub fn vault_file_token_provider(token_path: Option<PathBuf>) -> TokenProvider {
    Arc::new(move || {
        let path = token_path.clone().or_else(|| {
            std::env::var("VAULT_TOKEN_FILE")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        });
        if let Some(path) = path {
            let raw = std::fs::read_to_string(&path).map_err(|e| {
                KmsError::Credentials(format!("read Vault token file {}: {e}", path.display()))
            })?;
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_owned());
            }
        }
        if let Ok(tok) = std::env::var("VAULT_TOKEN")
            && !tok.trim().is_empty()
        {
            return Ok(tok);
        }
        Err(KmsError::Credentials(
            "missing HashiCorp Vault token (set token, VAULT_TOKEN_FILE, or VAULT_TOKEN)"
                .to_owned(),
        ))
    })
}

#[cfg(any(feature = "aws", feature = "gcp", feature = "azure"))]
pub(crate) fn get_or_init_http(
    slot: &Mutex<Option<Arc<KmsHttpClient>>>,
    timeout: Duration,
) -> Result<Arc<KmsHttpClient>, KmsError> {
    let mut guard = slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(existing) = guard.as_ref() {
        return Ok(Arc::clone(existing));
    }
    let client = Arc::new(KmsHttpClient::new_no_proxy(timeout)?);
    *guard = Some(Arc::clone(&client));
    Ok(client)
}

#[cfg(any(feature = "gcp", feature = "azure"))]
fn read_cached_token(cache: &Mutex<Option<CachedToken>>) -> Option<String> {
    let guard = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard
        .as_ref()
        .filter(|entry| Instant::now() < entry.expires_at)
        .map(|entry| entry.value.expose().to_owned())
}

#[cfg(any(feature = "gcp", feature = "azure"))]
fn write_cached_token(cache: &Mutex<Option<CachedToken>>, token: &str, ttl: Duration) {
    let mut guard = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some(CachedToken {
        value: KmsSecret::new(token),
        expires_at: Instant::now() + ttl,
    });
}
