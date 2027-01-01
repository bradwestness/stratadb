//! Dynamic AWS credential refresh providers (Env, EKS IRSA STS, ECS container credentials,
//! and EC2 `IMDSv2`) with RFC 3339 `Expiration`-aware TTL caching.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Deserialize;

use crate::credentials::{DEFAULT_TOKEN_TTL, METADATA_TIMEOUT, REFRESH_SKEW, get_or_init_http};
use crate::http::{
    DEFAULT_KMS_TIMEOUT, HttpMethod, KmsHttpClient, provider_http_error, validate_metadata_url,
};
use crate::{KmsError, KmsSecret};

/// Resolved AWS `SigV4` credential tuple (`access_key_id`, `secret_access_key`, optional session token).
#[derive(Clone, Debug)]
pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: KmsSecret,
    pub session_token: Option<KmsSecret>,
}

/// Callback returning fresh AWS credentials (static, STS IRSA, ECS, or `IMDSv2`).
pub type AwsCredentialProvider = Arc<dyn Fn() -> Result<AwsCredentials, KmsError> + Send + Sync>;

struct CachedAwsCreds {
    value: AwsCredentials,
    expires_at: Instant,
}

/// Builds the default AWS credential refresh provider following the standard AWS chain:
/// 1. Environment variables (`AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY`)
/// 2. EKS IRSA (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` -> STS `AssumeRoleWithWebIdentity`)
/// 3. ECS container credentials (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` / `FULL_URI`)
/// 4. EC2 `IMDSv2` (`PUT /latest/api/token` + `GET /latest/meta-data/iam/security-credentials/{role}`)
#[must_use]
pub fn default_aws_credential_provider(region: impl Into<String>) -> AwsCredentialProvider {
    let region = region.into();
    let cache: Mutex<Option<CachedAwsCreds>> = Mutex::new(None);
    let client: Mutex<Option<Arc<KmsHttpClient>>> = Mutex::new(None);
    Arc::new(move || {
        if let Some(env_creds) = aws_env_credentials() {
            return Ok(env_creds);
        }
        {
            let guard = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = guard.as_ref()
                && Instant::now() < entry.expires_at
            {
                return Ok(entry.value.clone());
            }
        }
        let http = get_or_init_http(&client, METADATA_TIMEOUT.max(DEFAULT_KMS_TIMEOUT))?;
        let (creds, ttl) = fetch_aws_dynamic_credentials(&http, &region)?;
        let mut guard = cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(CachedAwsCreds {
            value: creds.clone(),
            expires_at: Instant::now() + ttl,
        });
        Ok(creds)
    })
}

fn aws_env_credentials() -> Option<AwsCredentials> {
    let ak = std::env::var("AWS_ACCESS_KEY_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())?;
    let sk = std::env::var("AWS_SECRET_ACCESS_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty())?;
    let st = std::env::var("AWS_SESSION_TOKEN")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(KmsSecret::new);
    Some(AwsCredentials {
        access_key_id: ak,
        secret_access_key: KmsSecret::new(sk),
        session_token: st,
    })
}

fn fetch_aws_dynamic_credentials(
    http: &KmsHttpClient,
    region: &str,
) -> Result<(AwsCredentials, Duration), KmsError> {
    if let (Ok(token_file), Ok(role_arn)) = (
        std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE"),
        std::env::var("AWS_ROLE_ARN"),
    ) && !token_file.trim().is_empty()
        && !role_arn.trim().is_empty()
    {
        return fetch_aws_irsa(http, region, &token_file, &role_arn);
    }
    if let Some(url) = resolve_ecs_credentials_url() {
        return fetch_aws_ecs(http, &url);
    }
    fetch_aws_imdsv2(http)
}

fn fetch_aws_irsa(
    http: &KmsHttpClient,
    region: &str,
    token_file: &str,
    role_arn: &str,
) -> Result<(AwsCredentials, Duration), KmsError> {
    let token = std::fs::read_to_string(token_file)
        .map_err(|e| KmsError::Credentials(format!("read AWS_WEB_IDENTITY_TOKEN_FILE: {e}")))?;
    let token = token.trim();
    if token.is_empty() {
        return Err(KmsError::Credentials(
            "AWS_WEB_IDENTITY_TOKEN_FILE is empty".to_owned(),
        ));
    }
    let sts_endpoint = std::env::var("AWS_STS_ENDPOINT")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("https://sts.{region}.amazonaws.com/"));
    let _ = validate_metadata_url(&sts_endpoint, &[], "AWS_STS_ENDPOINT")?;
    let session_name = std::env::var("AWS_ROLE_SESSION_NAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "stratadb-kms".to_owned());
    let form = format!(
        "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn={}&RoleSessionName={}&WebIdentityToken={}",
        percent_encode(role_arn),
        percent_encode(&session_name),
        percent_encode(token),
    );
    let resp = http.request_bytes(
        HttpMethod::Post,
        sts_endpoint,
        vec![(
            "content-type".to_owned(),
            "application/x-www-form-urlencoded".to_owned(),
        )],
        form.into_bytes(),
    )?;
    if !(200..300).contains(&resp.status) {
        return Err(provider_http_error(resp.status, &resp.body));
    }
    let xml = String::from_utf8_lossy(&resp.body);
    let ak = extract_xml_tag(&xml, "AccessKeyId")
        .ok_or_else(|| KmsError::Response("STS response missing AccessKeyId".to_owned()))?;
    let sk = extract_xml_tag(&xml, "SecretAccessKey")
        .ok_or_else(|| KmsError::Response("STS response missing SecretAccessKey".to_owned()))?;
    let st = extract_xml_tag(&xml, "SessionToken").map(KmsSecret::new);
    let ttl = extract_xml_tag(&xml, "Expiration")
        .as_deref()
        .and_then(ttl_from_rfc3339_expiration)
        .unwrap_or(Duration::from_secs(60));
    Ok((
        AwsCredentials {
            access_key_id: ak,
            secret_access_key: KmsSecret::new(sk),
            session_token: st,
        },
        ttl,
    ))
}

fn resolve_ecs_credentials_url() -> Option<String> {
    if let Ok(full) = std::env::var("AWS_CONTAINER_CREDENTIALS_FULL_URI")
        && !full.trim().is_empty()
    {
        return Some(full);
    }
    if let Ok(rel) = std::env::var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        && !rel.trim().is_empty()
    {
        let base = std::env::var("AWS_CONTAINER_CREDENTIALS_HOST")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "http://169.254.170.2".to_owned());
        return Some(format!("{}{rel}", base.trim_end_matches('/')));
    }
    None
}

fn fetch_aws_ecs(http: &KmsHttpClient, url: &str) -> Result<(AwsCredentials, Duration), KmsError> {
    let _ = validate_metadata_url(
        url,
        &["169.254.170.2", "169.254.170.23"],
        "AWS_CONTAINER_CREDENTIALS",
    )?;
    let mut headers = Vec::new();
    if let Ok(auth) = std::env::var("AWS_CONTAINER_AUTHORIZATION_TOKEN")
        && !auth.trim().is_empty()
    {
        headers.push(("authorization".to_owned(), auth));
    }
    let resp = http.request_bytes(HttpMethod::Get, url.to_owned(), headers, Vec::new())?;
    if !(200..300).contains(&resp.status) {
        return Err(provider_http_error(resp.status, &resp.body));
    }
    parse_aws_json_creds(&resp.body)
}

fn fetch_aws_imdsv2(http: &KmsHttpClient) -> Result<(AwsCredentials, Duration), KmsError> {
    let base = std::env::var("AWS_EC2_METADATA_SERVICE_ENDPOINT")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "http://169.254.169.254".to_owned());
    let base = base.trim_end_matches('/');
    let _ = validate_metadata_url(
        base,
        &["169.254.169.254", "fd00:ec2::254"],
        "AWS_EC2_METADATA_SERVICE_ENDPOINT",
    )?;
    let tok_resp = http.request_bytes(
        HttpMethod::Put,
        format!("{base}/latest/api/token"),
        vec![(
            "x-aws-ec2-metadata-token-ttl-seconds".to_owned(),
            "21600".to_owned(),
        )],
        Vec::new(),
    )?;
    if !(200..300).contains(&tok_resp.status) {
        return Err(provider_http_error(tok_resp.status, &tok_resp.body));
    }
    let imds_tok = String::from_utf8_lossy(&tok_resp.body).trim().to_owned();
    let hdr = vec![("x-aws-ec2-metadata-token".to_owned(), imds_tok)];
    let role_resp = http.request_bytes(
        HttpMethod::Get,
        format!("{base}/latest/meta-data/iam/security-credentials/"),
        hdr.clone(),
        Vec::new(),
    )?;
    if !(200..300).contains(&role_resp.status) {
        return Err(provider_http_error(role_resp.status, &role_resp.body));
    }
    let role = String::from_utf8_lossy(&role_resp.body)
        .lines()
        .next()
        .map_or_default(str::trim)
        .to_owned();
    if role.is_empty()
        || role.contains('/')
        || role.contains('\\')
        || role.contains('?')
        || role.contains('#')
        || role == "."
        || role == ".."
    {
        return Err(KmsError::Credentials(
            "AWS IMDSv2 returned invalid or empty IAM role".to_owned(),
        ));
    }
    let cred_resp = http.request_bytes(
        HttpMethod::Get,
        format!("{base}/latest/meta-data/iam/security-credentials/{role}"),
        hdr,
        Vec::new(),
    )?;
    if !(200..300).contains(&cred_resp.status) {
        return Err(provider_http_error(cred_resp.status, &cred_resp.body));
    }
    parse_aws_json_creds(&cred_resp.body)
}

#[derive(Deserialize)]
struct AwsMetadataCredsJson {
    #[serde(rename = "AccessKeyId")]
    access_key_id: String,
    #[serde(rename = "SecretAccessKey")]
    secret_access_key: String,
    #[serde(rename = "Token")]
    token: Option<String>,
    #[serde(rename = "Expiration")]
    expiration: Option<String>,
}

fn parse_aws_json_creds(body: &[u8]) -> Result<(AwsCredentials, Duration), KmsError> {
    let parsed: AwsMetadataCredsJson = serde_json::from_slice(body)
        .map_err(|e| KmsError::Response(format!("decode AWS metadata credentials: {e}")))?;
    let ttl = parsed
        .expiration
        .as_deref()
        .and_then(ttl_from_rfc3339_expiration)
        .unwrap_or(Duration::from_secs(60));
    Ok((
        AwsCredentials {
            access_key_id: parsed.access_key_id,
            secret_access_key: KmsSecret::new(parsed.secret_access_key),
            session_token: parsed
                .token
                .filter(|t| !t.trim().is_empty())
                .map(KmsSecret::new),
        },
        ttl,
    ))
}

fn parse_rfc3339_date(date: &str) -> Option<(i64, u32, u32)> {
    let mut parts = date.split('-');
    let year: i64 = parts.next()?.parse().ok()?;
    let month: u32 = parts.next()?.parse().ok()?;
    let day: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    Some((year, month, day))
}

fn parse_rfc3339_time(time: &str) -> Option<u64> {
    let no_frac = time.split('.').next()?;
    let mut parts = no_frac.split(':');
    let hour: u64 = parts.next()?.parse().ok()?;
    let min: u64 = parts.next()?.parse().ok()?;
    let sec: u64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    Some(hour * 3_600 + min * 60 + sec)
}

fn ttl_from_rfc3339_expiration(raw: &str) -> Option<Duration> {
    let (date, time) = raw.trim().strip_suffix('Z')?.split_once('T')?;
    let (year, month, day) = parse_rfc3339_date(date)?;
    let sod = parse_rfc3339_time(time)?;
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    let exp_secs = days.cast_unsigned().checked_mul(86_400)?.checked_add(sod)?;
    let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    let remaining = exp_secs.saturating_sub(now_secs);
    if remaining == 0 {
        return Some(Duration::ZERO);
    }
    Some(
        Duration::from_secs(remaining)
            .saturating_sub(REFRESH_SKEW)
            .min(DEFAULT_TOKEN_TTL),
    )
}

const fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400).cast_unsigned();
    let m = if month > 2 { month - 3 } else { month + 9 } as u64;
    let doy = (153 * m + 2) / 5 + (day as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe.cast_signed() - 719_468
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)?;
    let val = xml[start..start + end].trim();
    if val.is_empty() {
        None
    } else {
        Some(val.to_owned())
    }
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}
