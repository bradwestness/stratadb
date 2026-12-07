//! Provider URL parsing (`s3://`, `gs://`, `az://`) into [`CloudStoreConfig`].

use std::collections::BTreeMap;

use strata_substrate::{Redundancy, StoreError};
use url::Url;

use crate::CloudStoreConfig;

impl CloudStoreConfig {
    /// Parses a cloud object-store URL into a [`CloudStoreConfig`].
    ///
    /// Supported schemes:
    /// - `s3://<bucket>?region=<region>[&endpoint=<url>&allow_http=true|false&redundancy=multi-zone|single-zone]`
    /// - `gs://<bucket>[?redundancy=multi-zone|single-zone]`
    /// - `az://<account>/<container>[?endpoint=<url>&redundancy=multi-zone|single-zone]`
    pub fn from_url(raw: &str) -> Result<Self, StoreError> {
        let parsed = Url::parse(raw)
            .map_err(|e| StoreError::Invalid(format!("invalid store URL {raw:?}: {e}")))?;
        let params: BTreeMap<String, String> = parsed
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let redundancy = parse_redundancy(params.get("redundancy").map(String::as_str))?;

        match parsed.scheme() {
            "s3" => parse_s3(&parsed, &params, redundancy),
            "gs" | "gcs" => parse_gcs(&parsed, redundancy),
            "az" | "azure" => parse_azure(&parsed, &params, redundancy),
            scheme => Err(StoreError::Invalid(format!(
                "unsupported cloud store scheme {scheme:?}; expected s3, gs, or az"
            ))),
        }
    }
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

fn parse_s3(
    parsed: &Url,
    params: &BTreeMap<String, String>,
    redundancy: Redundancy,
) -> Result<CloudStoreConfig, StoreError> {
    let bucket = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| StoreError::Invalid("s3 URL must specify a bucket host".to_owned()))?
        .to_owned();
    let endpoint = params.get("endpoint").cloned();
    let allow_http = parse_bool(params.get("allow_http").map(String::as_str), "allow_http")?;

    if let Some(ep) = endpoint {
        let region = params
            .get("region")
            .cloned()
            .unwrap_or_else(|| "us-east-1".to_owned());
        Ok(CloudStoreConfig::S3Compatible {
            bucket,
            endpoint: ep,
            region,
            allow_http,
            redundancy,
        })
    } else {
        let region = params
            .get("region")
            .cloned()
            .ok_or_else(|| StoreError::Invalid("s3 URL requires ?region=<region>".to_owned()))?;
        Ok(CloudStoreConfig::S3 {
            bucket,
            region,
            redundancy,
        })
    }
}

fn parse_gcs(parsed: &Url, redundancy: Redundancy) -> Result<CloudStoreConfig, StoreError> {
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
    let account = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| {
            StoreError::Invalid("az URL must use format az://<account>/<container>".to_owned())
        })?
        .to_owned();
    let container = parsed
        .path()
        .trim_matches('/')
        .split('/')
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            StoreError::Invalid(
                "az URL must include a container path: az://<account>/<container>".to_owned(),
            )
        })?
        .to_owned();
    let endpoint = params.get("endpoint").cloned();
    Ok(CloudStoreConfig::AzureBlob {
        account,
        container,
        endpoint,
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
            "az://devstoreaccount1/strata?endpoint=http://127.0.0.1:10000/devstoreaccount1&redundancy=single-zone",
        )
        .expect("az");
        assert_eq!(
            az,
            CloudStoreConfig::AzureBlob {
                account: "devstoreaccount1".to_owned(),
                container: "strata".to_owned(),
                endpoint: Some("http://127.0.0.1:10000/devstoreaccount1".to_owned()),
                redundancy: Redundancy::SingleZone,
            }
        );
    }

    #[test]
    fn rejects_invalid_urls() {
        assert!(CloudStoreConfig::from_url("s3://missing-region").is_err());
        assert!(CloudStoreConfig::from_url("az://missing-container").is_err());
        assert!(CloudStoreConfig::from_url("ftp://unsupported/bucket").is_err());
    }
}
