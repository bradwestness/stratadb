//! AWS KMS adapter (`TrentService.Encrypt` / `TrentService.Decrypt`) signed with AWS Signature
//! Version 4 (`AWS4-HMAC-SHA256`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Write as _};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use serde_json::json;
use strata_node::security::{DEK_LEN, KeyManagementService, SecurityError, WrappedDek};
use url::Url;

use crate::codec::{
    base64_decode, base64_encode, decode_exact_dek, hex_lower, hmac_sha256, sha256_hex,
};
use crate::credentials::AwsCredentialProvider;
use crate::http::{
    DEFAULT_KMS_TIMEOUT, KmsHttpClient, check_allowed_decrypt_key_id, provider_http_error,
    validate_kms_endpoint,
};
use crate::{KmsError, KmsSecret};

const AWS_KMS_CONTENT_TYPE: &str = "application/x-amz-json-1.1";
const AWS_KMS_SERVICE: &str = "kms";

/// Configuration for [`AwsKms`].
#[derive(Clone)]
pub struct AwsKmsConfig {
    /// AWS region (e.g. `"us-east-1"`).
    pub region: String,
    /// Optional custom endpoint URL (defaults to `https://kms.{region}.amazonaws.com`).
    pub endpoint: Option<String>,
    /// Static AWS access key ID (falls back to `credential_provider` / `AWS_ACCESS_KEY_ID`).
    pub access_key_id: Option<String>,
    /// Static AWS secret access key (falls back to `credential_provider` / `AWS_SECRET_ACCESS_KEY`).
    pub secret_access_key: Option<KmsSecret>,
    /// Optional AWS STS session token (falls back to `credential_provider` / `AWS_SESSION_TOKEN`).
    pub session_token: Option<KmsSecret>,
    /// Optional dynamic AWS credential provider (e.g., IRSA / ECS / `IMDSv2` refresher).
    pub credential_provider: Option<AwsCredentialProvider>,
    /// Optional AWS KMS encryption context authenticated on both Encrypt and Decrypt.
    pub encryption_context: BTreeMap<String, String>,
    /// Optional trusted `key_id` allowlist enforced on `unwrap_dek` (empty allows any `key_id`).
    pub allowed_decrypt_key_ids: BTreeSet<String>,
    /// Outbound HTTP timeout (defaults to 10 seconds).
    pub timeout: Duration,
    /// Allow plain `http://` endpoints (strictly for local emulators/tests).
    pub allow_http: bool,
}

impl fmt::Debug for AwsKmsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKmsConfig")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &self.secret_access_key)
            .field("session_token", &self.session_token)
            .field(
                "has_credential_provider",
                &self.credential_provider.is_some(),
            )
            .field("encryption_context", &self.encryption_context)
            .field("allowed_decrypt_key_ids", &self.allowed_decrypt_key_ids)
            .field("timeout", &self.timeout)
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

impl AwsKmsConfig {
    /// Creates a minimal config targeting AWS KMS in `region` with environment credentials.
    #[must_use]
    pub fn new(region: impl Into<String>) -> Self {
        Self {
            region: region.into(),
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            credential_provider: None,
            encryption_context: BTreeMap::new(),
            allowed_decrypt_key_ids: BTreeSet::new(),
            timeout: DEFAULT_KMS_TIMEOUT,
            allow_http: false,
        }
    }
}

/// AWS KMS implementation of [`KeyManagementService`].
pub struct AwsKms {
    region: String,
    endpoint_url: Url,
    host_header: String,
    canonical_uri: String,
    access_key_id: Option<String>,
    secret_access_key: Option<KmsSecret>,
    session_token: Option<KmsSecret>,
    credential_provider: Option<AwsCredentialProvider>,
    encryption_context: BTreeMap<String, String>,
    allowed_decrypt_key_ids: BTreeSet<String>,
    http: KmsHttpClient,
}

impl AwsKms {
    /// Validates `cfg` and constructs a new [`AwsKms`] client.
    pub fn new(cfg: AwsKmsConfig) -> Result<Self, KmsError> {
        let region = cfg.region.trim().to_owned();
        if region.is_empty() {
            return Err(KmsError::Config(
                "AWS KMS region must be non-empty".to_owned(),
            ));
        }
        let raw_endpoint = cfg
            .endpoint
            .unwrap_or_else(|| format!("https://kms.{region}.amazonaws.com"));
        let endpoint_url = validate_kms_endpoint(&raw_endpoint, cfg.allow_http)?;
        let host_header = format_host_header(&endpoint_url)?;
        let canonical_uri = if endpoint_url.path().is_empty() {
            "/".to_owned()
        } else {
            endpoint_url.path().to_owned()
        };
        let http = KmsHttpClient::new(cfg.timeout)?;
        Ok(Self {
            region,
            endpoint_url,
            host_header,
            canonical_uri,
            access_key_id: cfg.access_key_id,
            secret_access_key: cfg.secret_access_key,
            session_token: cfg.session_token,
            credential_provider: cfg.credential_provider,
            encryption_context: cfg.encryption_context,
            allowed_decrypt_key_ids: cfg.allowed_decrypt_key_ids,
            http,
        })
    }

    fn resolve_credentials(&self) -> Result<(String, KmsSecret, Option<KmsSecret>), KmsError> {
        if let (Some(ak), Some(sk)) = (&self.access_key_id, &self.secret_access_key)
            && !ak.trim().is_empty()
            && !sk.is_empty()
        {
            return Ok((ak.clone(), sk.clone(), self.session_token.clone()));
        }
        if let Some(provider) = &self.credential_provider {
            let creds = provider()?;
            return Ok((
                creds.access_key_id,
                creds.secret_access_key,
                creds.session_token,
            ));
        }
        let ak = self
            .access_key_id
            .clone()
            .or_else(|| std::env::var("AWS_ACCESS_KEY_ID").ok())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                KmsError::Credentials("missing AWS access_key_id / AWS_ACCESS_KEY_ID".to_owned())
            })?;
        let sk = self
            .secret_access_key
            .clone()
            .or_else(|| {
                std::env::var("AWS_SECRET_ACCESS_KEY")
                    .ok()
                    .map(KmsSecret::new)
            })
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                KmsError::Credentials(
                    "missing AWS secret_access_key / AWS_SECRET_ACCESS_KEY".to_owned(),
                )
            })?;
        let st = self
            .session_token
            .clone()
            .or_else(|| std::env::var("AWS_SESSION_TOKEN").ok().map(KmsSecret::new))
            .filter(|s| !s.is_empty());
        Ok((ak, sk, st))
    }

    fn invoke(&self, target: &str, body: Vec<u8>) -> Result<Vec<u8>, KmsError> {
        let (access_key, secret_key, session_token) = self.resolve_credentials()?;
        let (amz_date, date_stamp) = utc_sigv4_timestamps()?;
        let headers = sign_sigv4(
            &SigV4Input {
                region: &self.region,
                host: &self.host_header,
                canonical_uri: &self.canonical_uri,
                target,
                amz_date: &amz_date,
                date_stamp: &date_stamp,
                access_key: &access_key,
                secret_key: secret_key.expose(),
                session_token: session_token.as_ref().map(KmsSecret::expose),
            },
            &body,
        );
        let resp = self
            .http
            .post_bytes(self.endpoint_url.to_string(), headers, body)?;
        if !(200..300).contains(&resp.status) {
            return Err(provider_http_error(resp.status, &resp.body));
        }
        Ok(resp.body)
    }
}

impl KeyManagementService for AwsKms {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        if key_id.trim().is_empty() {
            return Err(KmsError::Config("AWS KMS key_id must be non-empty".to_owned()).into());
        }
        let mut payload = json!({
            "KeyId": key_id,
            "Plaintext": base64_encode(plaintext_dek),
        });
        if !self.encryption_context.is_empty() {
            payload["EncryptionContext"] = json!(self.encryption_context);
        }
        let body = serde_json::to_vec(&payload)
            .map_err(|e| KmsError::Config(format!("encode AWS Encrypt request: {e}")))?;
        let raw = self.invoke("TrentService.Encrypt", body)?;
        let resp: AwsEncryptResponse = serde_json::from_slice(&raw)
            .map_err(|e| KmsError::Response(format!("decode AWS Encrypt response: {e}")))?;
        let wrapped_key = base64_decode(&resp.ciphertext_blob)?;
        if wrapped_key.is_empty() {
            return Err(
                KmsError::Response("AWS KMS returned empty CiphertextBlob".to_owned()).into(),
            );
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
        check_allowed_decrypt_key_id(&self.allowed_decrypt_key_ids, &wrapped.key_id, "AWS KMS")?;
        let mut payload = json!({
            "KeyId": wrapped.key_id,
            "CiphertextBlob": base64_encode(&wrapped.wrapped_key),
        });
        if !self.encryption_context.is_empty() {
            payload["EncryptionContext"] = json!(self.encryption_context);
        }
        let body = serde_json::to_vec(&payload)
            .map_err(|e| KmsError::Config(format!("encode AWS Decrypt request: {e}")))?;
        let raw = self.invoke("TrentService.Decrypt", body)?;
        let resp: AwsDecryptResponse = serde_json::from_slice(&raw)
            .map_err(|e| KmsError::Response(format!("decode AWS Decrypt response: {e}")))?;
        if !self.allowed_decrypt_key_ids.is_empty()
            && !wrapped.key_id.starts_with("alias/")
            && let Some(ref returned_key_id) = resp.key_id
            && !returned_key_id.is_empty()
            && !self.allowed_decrypt_key_ids.contains(returned_key_id)
        {
            return Err(KmsError::Response(format!(
                "AWS KMS Decrypt returned unexpected KeyId {returned_key_id:?}"
            ))
            .into());
        }
        let plain = base64_decode(&resp.plaintext)?;
        Ok(decode_exact_dek(&plain, "AWS KMS")?)
    }
}

#[derive(Deserialize)]
struct AwsEncryptResponse {
    #[serde(rename = "CiphertextBlob")]
    ciphertext_blob: String,
}

#[derive(Deserialize)]
struct AwsDecryptResponse {
    #[serde(default, rename = "KeyId")]
    key_id: Option<String>,
    #[serde(rename = "Plaintext")]
    plaintext: String,
}

struct SigV4Input<'a> {
    region: &'a str,
    host: &'a str,
    canonical_uri: &'a str,
    target: &'a str,
    amz_date: &'a str,
    date_stamp: &'a str,
    access_key: &'a str,
    secret_key: &'a str,
    session_token: Option<&'a str>,
}

fn sign_sigv4(input: &SigV4Input<'_>, body: &[u8]) -> Vec<(String, String)> {
    let payload_hash = sha256_hex(body);
    let mut signed = vec![
        ("content-type", AWS_KMS_CONTENT_TYPE.to_owned()),
        ("host", input.host.to_owned()),
        ("x-amz-date", input.amz_date.to_owned()),
        ("x-amz-target", input.target.to_owned()),
    ];
    if let Some(tok) = input.session_token {
        signed.push(("x-amz-security-token", tok.to_owned()));
    }
    signed.sort_by(|a, b| a.0.cmp(b.0));

    let mut canonical_headers = String::new();
    for (k, v) in &signed {
        let _ = writeln!(canonical_headers, "{k}:{}", v.trim());
    }
    let signed_headers: String = signed.iter().map(|(k, _)| *k).collect::<Vec<_>>().join(";");
    let canonical_request = format!(
        "POST\n{}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
        input.canonical_uri
    );
    let scope = format!(
        "{}/{}/{AWS_KMS_SERVICE}/aws4_request",
        input.date_stamp, input.region
    );
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{scope}\n{}",
        input.amz_date,
        sha256_hex(canonical_request.as_bytes())
    );

    let k_date = hmac_sha256(
        format!("AWS4{}", input.secret_key).as_bytes(),
        input.date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, input.region.as_bytes());
    let k_service = hmac_sha256(&k_region, AWS_KMS_SERVICE.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        input.access_key
    );
    let mut out = vec![
        ("content-type".to_owned(), AWS_KMS_CONTENT_TYPE.to_owned()),
        ("x-amz-date".to_owned(), input.amz_date.to_owned()),
        ("x-amz-target".to_owned(), input.target.to_owned()),
        ("authorization".to_owned(), auth),
    ];
    if let Some(tok) = input.session_token {
        out.push(("x-amz-security-token".to_owned(), tok.to_owned()));
    }
    out
}

fn format_host_header(url: &Url) -> Result<String, KmsError> {
    let host = url
        .host_str()
        .ok_or_else(|| KmsError::Config("AWS KMS endpoint missing host".to_owned()))?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

fn utc_sigv4_timestamps() -> Result<(String, String), KmsError> {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| KmsError::Transport("system clock precedes UNIX_EPOCH".to_owned()))?
        .as_secs();
    let days = (secs / 86_400).cast_signed();
    let sod = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = sod / 3_600;
    let min = (sod % 3_600) / 60;
    let sec = sod % 60;
    let date_stamp = format!("{year:04}{month:02}{day:02}");
    let amz_date = format!("{date_stamp}T{hour:02}{min:02}{sec:02}Z");
    Ok((amz_date, date_stamp))
}

fn civil_from_days(days_since_epoch: i64) -> (i64, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097).cast_unsigned();
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe.cast_signed() + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (
        year,
        u32::try_from(m).unwrap_or(1),
        u32::try_from(d).unwrap_or(1),
    )
}
