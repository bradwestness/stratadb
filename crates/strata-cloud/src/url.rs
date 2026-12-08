//! Provider URL parsing (`s3://`, `gs://`, `az://`) into [`CloudStoreConfig`].

use std::collections::BTreeMap;

use strata_substrate::{Redundancy, StoreError};
use url::Url;

use crate::CloudStoreConfig;

const S3_KEYS: &[&str] = &["redundancy", "region", "endpoint", "allow_http"];
const GCS_KEYS: &[&str] = &["redundancy"];
const AZURE_KEYS: &[&str] = &["redundancy", "endpoint", "allow_http"];

impl CloudStoreConfig {
    /// Parses a cloud object-store URL into a [`CloudStoreConfig`].
    ///
    /// Supported schemes:
    /// - `s3://<bucket>?region=<region>[&endpoint=<url>&allow_http=true|false&redundancy=multi-zone|single-zone]`
    /// - `gs://<bucket>[?redundancy=multi-zone|single-zone]`
    /// - `az://<account>/<container>[?endpoint=<url>&allow_http=true|false&redundancy=multi-zone|single-zone]`
    pub fn from_url(raw: &str) -> Result<Self, StoreError> {
        if raw.chars().any(char::is_control) || raw != raw.trim() {
            return Err(StoreError::Invalid(
                "store URL must not contain control characters or surrounding whitespace"
                    .to_owned(),
            ));
        }
        let parsed =
            Url::parse(raw).map_err(|e| StoreError::Invalid(format!("invalid store URL: {e}")))?;
        validate_url_envelope(&parsed)?;
        let params = parse_query_params(&parsed)?;
        let redundancy = parse_redundancy(params.get("redundancy").map(String::as_str))?;

        let cfg = match parsed.scheme() {
            "s3" => parse_s3(&parsed, &params, redundancy)?,
            "gs" | "gcs" => parse_gcs(&parsed, &params, redundancy)?,
            "az" | "azure" => parse_azure(&parsed, &params, redundancy)?,
            scheme => {
                return Err(StoreError::Invalid(format!(
                    "unsupported cloud store scheme {scheme:?}; expected s3, gs, or az"
                )));
            }
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates every identifier, endpoint URL, and TLS policy on this configuration.
    ///
    /// Enforces identical invariants for TOML configs, CLI flags, and parsed store URLs.
    pub fn validate(&self) -> Result<(), StoreError> {
        match self {
            Self::S3 { bucket, region, .. } => {
                validate_identifier(bucket, "bucket")?;
                validate_identifier(region, "region")?;
            }
            Self::S3Compatible {
                bucket,
                endpoint,
                region,
                allow_http,
                ..
            } => {
                validate_identifier(bucket, "bucket")?;
                validate_identifier(region, "region")?;
                validate_endpoint(endpoint, *allow_http)?;
            }
            Self::AzureBlob {
                account,
                container,
                endpoint,
                allow_http,
                ..
            } => {
                validate_identifier(account, "account")?;
                validate_identifier(container, "container")?;
                match endpoint.as_deref() {
                    Some(ep) => {
                        validate_endpoint(ep, *allow_http)?;
                    }
                    None if *allow_http => {
                        return Err(StoreError::Invalid(
                            "allow_http is only valid when endpoint is specified".to_owned(),
                        ));
                    }
                    None => {}
                }
            }
            Self::Gcs { bucket, .. } => {
                validate_identifier(bucket, "bucket")?;
            }
        }
        Ok(())
    }
}

fn validate_url_envelope(parsed: &Url) -> Result<(), StoreError> {
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(StoreError::Invalid(
            "store URL must not contain embedded credentials".to_owned(),
        ));
    }
    if parsed.port().is_some() {
        return Err(StoreError::Invalid(
            "store URL must not specify a port; use ?endpoint= for custom endpoints".to_owned(),
        ));
    }
    if parsed.fragment().is_some() {
        return Err(StoreError::Invalid(
            "store URL must not contain a fragment".to_owned(),
        ));
    }
    Ok(())
}

fn parse_query_params(parsed: &Url) -> Result<BTreeMap<String, String>, StoreError> {
    let mut params = BTreeMap::new();
    for (k, v) in parsed.query_pairs() {
        let key = k.into_owned();
        if params.insert(key.clone(), v.into_owned()).is_some() {
            return Err(StoreError::Invalid(format!(
                "duplicate query parameter {key:?}"
            )));
        }
    }
    Ok(params)
}

fn validate_allowed_keys(
    params: &BTreeMap<String, String>,
    allowed: &[&str],
    scheme: &str,
) -> Result<(), StoreError> {
    for key in params.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(StoreError::Invalid(format!(
                "unknown query parameter {key:?} for {scheme} URL"
            )));
        }
    }
    Ok(())
}

fn parse_redundancy(raw: Option<&str>) -> Result<Redundancy, StoreError> {
    match raw {
        None | Some("multi-zone") => Ok(Redundancy::MultiZone),
        Some("single-zone") => Ok(Redundancy::SingleZone),
        Some(other) => Err(StoreError::Invalid(format!(
            "invalid redundancy {other:?}; expected 'multi-zone' or 'single-zone'"
        ))),
    }
}

fn parse_bool(raw: Option<&str>, key: &str) -> Result<bool, StoreError> {
    match raw {
        None | Some("false" | "0") => Ok(false),
        Some("true" | "1") => Ok(true),
        Some(other) => Err(StoreError::Invalid(format!(
            "invalid boolean for {key}: {other:?}"
        ))),
    }
}

fn validate_identifier(value: &str, field: &str) -> Result<(), StoreError> {
    if value.is_empty() {
        return Err(StoreError::Invalid(format!("{field} must not be empty")));
    }
    if value == "." || value == ".." {
        return Err(StoreError::Invalid(format!(
            "{field} must not be a dot segment"
        )));
    }
    if value.chars().any(|c| {
        c.is_whitespace() || c.is_control() || matches!(c, '/' | '\\' | '?' | '#' | '@' | ':')
    }) {
        return Err(StoreError::Invalid(format!(
            "{field} contains disallowed whitespace, control, or URI delimiter characters"
        )));
    }
    Ok(())
}

fn require_non_empty(value: &str, key: &str) -> Result<String, StoreError> {
    if value.is_empty() || value.trim().is_empty() {
        return Err(StoreError::Invalid(format!(
            "query parameter {key:?} must not be empty"
        )));
    }
    if value != value.trim() || value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(StoreError::Invalid(format!(
            "query parameter {key:?} must not contain whitespace or control characters"
        )));
    }
    Ok(value.to_owned())
}

fn validate_endpoint(raw: &str, allow_http: bool) -> Result<String, StoreError> {
    let ep = require_non_empty(raw, "endpoint")?;
    let parsed =
        Url::parse(&ep).map_err(|e| StoreError::Invalid(format!("invalid endpoint URL: {e}")))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(StoreError::Invalid(
            "endpoint URL must not contain embedded credentials".to_owned(),
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(StoreError::Invalid(
            "endpoint URL must specify a host".to_owned(),
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(StoreError::Invalid(
            "endpoint URL must not contain a query string or fragment".to_owned(),
        ));
    }
    match parsed.scheme() {
        "https" => Ok(ep),
        "http" if allow_http => Ok(ep),
        "http" => Err(StoreError::Invalid(
            "http:// endpoint requires allow_http=true".to_owned(),
        )),
        scheme => Err(StoreError::Invalid(format!(
            "unsupported endpoint scheme {scheme:?}; expected https or http"
        ))),
    }
}

fn reject_path_prefix(parsed: &Url, scheme: &str) -> Result<(), StoreError> {
    if !matches!(parsed.path(), "" | "/") {
        return Err(StoreError::Invalid(format!(
            "{scheme} URL must not include a path prefix; configure bucket root only"
        )));
    }
    Ok(())
}

fn parse_s3(
    parsed: &Url,
    params: &BTreeMap<String, String>,
    redundancy: Redundancy,
) -> Result<CloudStoreConfig, StoreError> {
    validate_allowed_keys(params, S3_KEYS, "s3")?;
    reject_path_prefix(parsed, "s3")?;
    let bucket = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| StoreError::Invalid("s3 URL must specify a bucket host".to_owned()))?
        .to_owned();
    let allow_http = parse_bool(params.get("allow_http").map(String::as_str), "allow_http")?;

    if let Some(raw_ep) = params.get("endpoint") {
        let endpoint = validate_endpoint(raw_ep, allow_http)?;
        let region = match params.get("region") {
            Some(r) => require_non_empty(r, "region")?,
            None => "us-east-1".to_owned(),
        };
        Ok(CloudStoreConfig::S3Compatible {
            bucket,
            endpoint,
            region,
            allow_http,
            redundancy,
        })
    } else {
        if params.contains_key("allow_http") {
            return Err(StoreError::Invalid(
                "allow_http is only valid when ?endpoint= is specified".to_owned(),
            ));
        }
        let raw_region = params
            .get("region")
            .ok_or_else(|| StoreError::Invalid("s3 URL requires ?region=<region>".to_owned()))?;
        let region = require_non_empty(raw_region, "region")?;
        Ok(CloudStoreConfig::S3 {
            bucket,
            region,
            redundancy,
        })
    }
}

fn parse_gcs(
    parsed: &Url,
    params: &BTreeMap<String, String>,
    redundancy: Redundancy,
) -> Result<CloudStoreConfig, StoreError> {
    validate_allowed_keys(params, GCS_KEYS, "gs")?;
    reject_path_prefix(parsed, "gs")?;
    let bucket = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| StoreError::Invalid("gs URL must specify a bucket host".to_owned()))?
        .to_owned();
    Ok(CloudStoreConfig::Gcs { bucket, redundancy })
}

fn parse_azure(
    parsed: &Url,
    params: &BTreeMap<String, String>,
    redundancy: Redundancy,
) -> Result<CloudStoreConfig, StoreError> {
    validate_allowed_keys(params, AZURE_KEYS, "az")?;
    let account = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| {
            StoreError::Invalid("az URL must use format az://<account>/<container>".to_owned())
        })?
        .to_owned();

    let rel_path = parsed.path().strip_prefix('/').unwrap_or(parsed.path());
    let container_raw = rel_path.strip_suffix('/').unwrap_or(rel_path);
    if container_raw.is_empty() {
        return Err(StoreError::Invalid(
            "az URL must include a container path: az://<account>/<container>".to_owned(),
        ));
    }
    if container_raw.contains('/') {
        return Err(StoreError::Invalid(
            "az URL must specify only a container path (az://<account>/<container>); path prefixes are not supported".to_owned(),
        ));
    }

    let allow_http = parse_bool(params.get("allow_http").map(String::as_str), "allow_http")?;
    let endpoint = if let Some(raw_ep) = params.get("endpoint") {
        Some(validate_endpoint(raw_ep, allow_http)?)
    } else {
        if params.contains_key("allow_http") {
            return Err(StoreError::Invalid(
                "allow_http is only valid when ?endpoint= is specified".to_owned(),
            ));
        }
        None
    };

    Ok(CloudStoreConfig::AzureBlob {
        account,
        container: container_raw.to_owned(),
        endpoint,
        allow_http,
        redundancy,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_aws_s3_url() {
        let cfg = CloudStoreConfig::from_url("s3://strata-prod?region=us-west-2").expect("s3");
        assert_eq!(
            cfg,
            CloudStoreConfig::S3 {
                bucket: "strata-prod".to_owned(),
                region: "us-west-2".to_owned(),
                redundancy: Redundancy::MultiZone,
            }
        );
    }

    #[test]
    fn parses_r2_and_minio_s3_compatible_urls() {
        let r2 = CloudStoreConfig::from_url(
            "s3://strata-r2?endpoint=https://acct.r2.cloudflarestorage.com&region=auto",
        )
        .expect("r2");
        assert_eq!(
            r2,
            CloudStoreConfig::S3Compatible {
                bucket: "strata-r2".to_owned(),
                endpoint: "https://acct.r2.cloudflarestorage.com".to_owned(),
                region: "auto".to_owned(),
                allow_http: false,
                redundancy: Redundancy::MultiZone,
            }
        );

        let minio = CloudStoreConfig::from_url(
            "s3://dev?endpoint=http://127.0.0.1:9000&allow_http=true&redundancy=single-zone",
        )
        .expect("minio");
        assert_eq!(
            minio,
            CloudStoreConfig::S3Compatible {
                bucket: "dev".to_owned(),
                endpoint: "http://127.0.0.1:9000".to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: true,
                redundancy: Redundancy::SingleZone,
            }
        );
    }

    #[test]
    fn parses_gcs_and_azure_urls() {
        let gcs = CloudStoreConfig::from_url("gs://my-gcs-bucket").expect("gcs");
        assert_eq!(
            gcs,
            CloudStoreConfig::Gcs {
                bucket: "my-gcs-bucket".to_owned(),
                redundancy: Redundancy::MultiZone,
            }
        );

        let az = CloudStoreConfig::from_url(
            "az://devstoreaccount1/strata?endpoint=http://127.0.0.1:10000/devstoreaccount1&allow_http=true&redundancy=single-zone",
        )
        .expect("az");
        assert_eq!(
            az,
            CloudStoreConfig::AzureBlob {
                account: "devstoreaccount1".to_owned(),
                container: "strata".to_owned(),
                endpoint: Some("http://127.0.0.1:10000/devstoreaccount1".to_owned()),
                allow_http: true,
                redundancy: Redundancy::SingleZone,
            }
        );
    }

    #[test]
    fn rejects_invalid_urls_prefixes_and_unknown_or_empty_params() {
        let cases = [
            "s3://missing-region",
            "az://missing-container",
            "ftp://unsupported/bucket",
            // Path prefixes must not be silently dropped.
            "s3://shared-bucket/cluster-a?region=us-west-2",
            "gs://shared-bucket/cluster-a",
            "az://acct/container/cluster-a",
            "az://acct//container",
            // Unknown or misspelled query keys (OS12 bypass guard).
            "s3://onezone?region=us-east-1&redudancy=single-zone",
            "gs://my-bucket?region=us-central1",
            "az://acct/container?bogus=1",
            // Duplicate query keys.
            "s3://bucket?region=us-east-1&region=us-west-2",
            // Empty values.
            "s3://bucket?region=",
            "s3://bucket?endpoint=&region=us-east-1",
            "s3://bucket?endpoint=https://example.com&region=",
            // allow_http without endpoint, or http:// endpoint without allow_http=true.
            "s3://bucket?region=us-east-1&allow_http=true",
            "az://acct/container?allow_http=true",
            "s3://bucket?endpoint=http://127.0.0.1:9000",
            "az://acct/container?endpoint=http://127.0.0.1:10000/acct",
            "s3://bucket?endpoint=ftp://127.0.0.1:9000",
            // Unexpected URL envelope parts, control chars, whitespace, and endpoint query/fragment.
            "s3://user:secret@bucket?region=us-east-1",
            "s3://bucket:9000?region=us-east-1",
            "s3://bucket?region=us-east-1#frag",
            "s3://bucket?region=us-east-1%0d%0a",
            "s3://bucket?region=%20us-east-1",
            "s3://bucket?endpoint=https://minio.local?foo=bar",
            "s3://bucket?endpoint=https://minio.local%23frag",
            "s3://bucket?endpoint=https://user:pass@minio.local",
            " s3://bucket?region=us-east-1",
            "s3://bucket?region=us-east-1\n",
        ];
        for raw in cases {
            assert!(
                CloudStoreConfig::from_url(raw).is_err(),
                "expected invalid URL to be rejected: {raw}"
            );
        }
    }

    #[test]
    fn malformed_url_error_does_not_echo_raw_credentials() {
        let err = CloudStoreConfig::from_url("s3://user:super-secret-token@bad host")
            .expect_err("malformed URL must fail");
        let msg = err.to_string();
        assert!(
            !msg.contains("super-secret-token"),
            "error message must not leak raw URL credentials: {msg}"
        );
    }
}
