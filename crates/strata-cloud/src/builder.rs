//! Hardened cloud object-store builder construction.
//!
//! Reads an explicit allowlist of provider credentials and safe non-security
//! client tuning options from the process environment while ensuring
//! `CloudStoreConfig` remains the sole authority for bucket/container/account
//! identity, endpoint URLs and routing style, TLS trust and proxy policy, HTTP
//! downgrade policy (`allow_http`), request signing, Azure emulator/Fabric
//! mode, and S3 conditional-put semantics.

#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
use std::ffi::OsString;

use strata_substrate::{Redundancy, StoreError};

use crate::CloudObjectStore;
#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
use crate::object_listing::ListPageConnector;
#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
use crate::token::TokenRequirement;

#[cfg(feature = "gcs")]
pub(crate) const DEFAULT_GCS_BASE_URL: &str = "https://storage.googleapis.com";

#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
const fn is_allowed_client_key(key: object_store::ClientConfigKey) -> bool {
    use object_store::ClientConfigKey;
    matches!(
        key,
        ClientConfigKey::ConnectTimeout
            | ClientConfigKey::ReadTimeout
            | ClientConfigKey::Timeout
            | ClientConfigKey::PoolIdleTimeout
            | ClientConfigKey::PoolMaxIdlePerHost
            | ClientConfigKey::Http1Only
            | ClientConfigKey::Http2Only
            | ClientConfigKey::Http2KeepAliveInterval
            | ClientConfigKey::Http2KeepAliveTimeout
            | ClientConfigKey::Http2KeepAliveWhileIdle
            | ClientConfigKey::Http2MaxFrameSize
            | ClientConfigKey::DefaultContentType
            | ClientConfigKey::RandomizeAddresses
            | ClientConfigKey::UserAgent
    )
}

#[cfg(feature = "s3")]
const fn is_allowed_s3_key(
    key: object_store::aws::AmazonS3ConfigKey,
    has_custom_endpoint: bool,
) -> bool {
    use object_store::aws::AmazonS3ConfigKey;
    match key {
        AmazonS3ConfigKey::AccessKeyId
        | AmazonS3ConfigKey::SecretAccessKey
        | AmazonS3ConfigKey::Token
        | AmazonS3ConfigKey::ImdsV1Fallback
        | AmazonS3ConfigKey::MetadataEndpoint
        | AmazonS3ConfigKey::ContainerCredentialsRelativeUri
        | AmazonS3ConfigKey::ContainerCredentialsFullUri
        | AmazonS3ConfigKey::ContainerAuthorizationTokenFile
        | AmazonS3ConfigKey::WebIdentityTokenFile
        | AmazonS3ConfigKey::RoleArn
        | AmazonS3ConfigKey::RoleSessionName
        | AmazonS3ConfigKey::StsEndpoint
        | AmazonS3ConfigKey::Checksum
        | AmazonS3ConfigKey::DisableTagging
        | AmazonS3ConfigKey::DisableBulkDelete
        | AmazonS3ConfigKey::RequestPayer
        | AmazonS3ConfigKey::Encryption(_) => true,
        AmazonS3ConfigKey::S3Express => !has_custom_endpoint,
        AmazonS3ConfigKey::Client(client_key) => is_allowed_client_key(client_key),
        _ => false,
    }
}

#[cfg(feature = "azure")]
const fn is_allowed_azure_key(key: object_store::azure::AzureConfigKey) -> bool {
    use object_store::azure::AzureConfigKey;
    match key {
        AzureConfigKey::AccessKey
        | AzureConfigKey::ClientId
        | AzureConfigKey::ClientSecret
        | AzureConfigKey::AuthorityId
        | AzureConfigKey::AuthorityHost
        | AzureConfigKey::SasKey
        | AzureConfigKey::Token
        | AzureConfigKey::MsiEndpoint
        | AzureConfigKey::ObjectId
        | AzureConfigKey::MsiResourceId
        | AzureConfigKey::FederatedTokenFile
        | AzureConfigKey::UseAzureCli
        | AzureConfigKey::CredentialType
        | AzureConfigKey::DisableTagging
        | AzureConfigKey::EncryptionKey => true,
        AzureConfigKey::Client(client_key) => is_allowed_client_key(client_key),
        _ => false,
    }
}

#[cfg(feature = "gcs")]
const fn is_allowed_gcs_key(key: object_store::gcp::GoogleConfigKey) -> bool {
    use object_store::gcp::GoogleConfigKey;
    match key {
        GoogleConfigKey::ServiceAccount
        | GoogleConfigKey::ServiceAccountKey
        | GoogleConfigKey::ApplicationCredentials
        | GoogleConfigKey::BearerToken => true,
        GoogleConfigKey::Client(client_key) => is_allowed_client_key(client_key),
        _ => false,
    }
}

#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
fn no_retry_config() -> object_store::RetryConfig {
    object_store::RetryConfig {
        max_retries: 0,
        ..Default::default()
    }
}

#[cfg(feature = "s3")]
pub(crate) fn build_s3_from_builder(
    builder: object_store::aws::AmazonS3Builder,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    let put_store = builder
        .clone()
        .with_retry(no_retry_config())
        .build()
        .map_err(|e| StoreError::Invalid(format!("build s3 put store: {e}")))?;
    let store = builder
        .build()
        .map_err(|e| StoreError::Invalid(format!("build s3 store: {e}")))?;
    Ok(CloudObjectStore {
        put_error: crate::error::map_s3_put_error,
        ..CloudObjectStore::with_paginated_inner(
            store,
            put_store,
            redundancy,
            TokenRequirement::ETag,
        )
    })
}

#[cfg(feature = "s3")]
pub(crate) fn s3_builder_from_env<I>(
    env_vars: I,
    bucket: &str,
    region: &str,
    endpoint: Option<&str>,
    allow_http: bool,
) -> object_store::aws::AmazonS3Builder
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    use object_store::ClientConfigKey;
    use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};

    let mut builder = AmazonS3Builder::new().with_http_connector(ListPageConnector::S3);
    for (os_key, os_value) in env_vars {
        let (Some(key), Some(value)) = (os_key.to_str(), os_value.to_str()) else {
            continue;
        };
        if !key.starts_with("AWS_") {
            continue;
        }
        let Ok(config_key) = key.to_ascii_lowercase().parse::<AmazonS3ConfigKey>() else {
            continue;
        };
        if !is_allowed_s3_key(config_key, endpoint.is_some()) {
            continue;
        }
        builder = builder.with_config(config_key, value);
    }

    builder = builder
        .with_bucket_name(bucket)
        .with_region(region)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_skip_signature(false)
        .with_virtual_hosted_style_request(false)
        .with_allow_http(allow_http)
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
            "false",
        )
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::NoSystemCertificates),
            "false",
        );
    if let Some(ep) = endpoint {
        builder = builder.with_s3_express(false).with_endpoint(ep);
    }
    builder
}

#[cfg(feature = "s3")]
pub(crate) fn build_s3(
    bucket: &str,
    region: &str,
    endpoint: Option<&str>,
    allow_http: bool,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    let builder = s3_builder_from_env(std::env::vars_os(), bucket, region, endpoint, allow_http);
    build_s3_from_builder(builder, redundancy).map(|store| CloudObjectStore {
        guarded_put: true,
        ..store
    })
}

#[cfg(not(feature = "s3"))]
pub(crate) fn build_s3(
    _bucket: &str,
    _region: &str,
    _endpoint: Option<&str>,
    _allow_http: bool,
    _redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    Err(StoreError::Invalid(
        "s3 adapter not compiled in; rebuild strata-cloud with `--features s3`".to_owned(),
    ))
}

#[cfg(feature = "azure")]
pub(crate) fn build_azure_from_builder(
    builder: object_store::azure::MicrosoftAzureBuilder,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    let put_store = builder
        .clone()
        .with_retry(no_retry_config())
        .build()
        .map_err(|e| StoreError::Invalid(format!("build azure-blob put store: {e}")))?;
    let store = builder
        .build()
        .map_err(|e| StoreError::Invalid(format!("build azure-blob store: {e}")))?;
    Ok(CloudObjectStore::with_paginated_inner(
        store,
        put_store,
        redundancy,
        TokenRequirement::ETag,
    ))
}

#[cfg(feature = "azure")]
pub(crate) fn azure_builder_from_env<I>(
    env_vars: I,
    account: &str,
    container: &str,
    endpoint: Option<&str>,
    allow_http: bool,
) -> object_store::azure::MicrosoftAzureBuilder
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    use object_store::ClientConfigKey;
    use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};

    let mut builder = MicrosoftAzureBuilder::new().with_http_connector(ListPageConnector::AZURE);
    let mut msi_endpoint: Option<String> = None;

    for (os_key, os_value) in env_vars {
        let (Some(key), Some(value)) = (os_key.to_str(), os_value.to_str()) else {
            continue;
        };
        if key == "IDENTITY_ENDPOINT" {
            msi_endpoint = Some(value.to_owned());
            continue;
        }
        if !key.starts_with("AZURE_") {
            continue;
        }
        let Ok(config_key) = key.to_ascii_lowercase().parse::<AzureConfigKey>() else {
            continue;
        };
        if !is_allowed_azure_key(config_key) {
            continue;
        }
        builder = builder.with_config(config_key, value);
    }

    if let Some(msi) = msi_endpoint {
        builder = builder.with_msi_endpoint(msi);
    }

    builder = builder
        .with_account(account)
        .with_container_name(container)
        .with_use_emulator(false)
        .with_use_fabric_endpoint(false)
        .with_skip_signature(false)
        .with_allow_http(allow_http)
        .with_config(
            AzureConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
            "false",
        )
        .with_config(
            AzureConfigKey::Client(ClientConfigKey::NoSystemCertificates),
            "false",
        );
    if let Some(ep) = endpoint {
        builder = builder.with_endpoint(ep.to_owned());
    }
    builder
}

#[cfg(feature = "azure")]
pub(crate) fn build_azure(
    account: &str,
    container: &str,
    endpoint: Option<&str>,
    allow_http: bool,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    let builder = azure_builder_from_env(
        std::env::vars_os(),
        account,
        container,
        endpoint,
        allow_http,
    );
    build_azure_from_builder(builder, redundancy).map(|store| CloudObjectStore {
        guarded_put: true,
        ..store
    })
}

#[cfg(not(feature = "azure"))]
pub(crate) fn build_azure(
    _account: &str,
    _container: &str,
    _endpoint: Option<&str>,
    _allow_http: bool,
    _redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    Err(StoreError::Invalid(
        "azure-blob adapter not compiled in; rebuild strata-cloud with `--features azure`"
            .to_owned(),
    ))
}

#[cfg(feature = "gcs")]
pub(crate) fn build_gcs_from_builder(
    builder: object_store::gcp::GoogleCloudStorageBuilder,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    // StrataDB deletes one object at a time through the GCS XML API.
    let builder = builder.with_disable_bulk_delete(true);
    let put_store = builder
        .clone()
        .with_retry(no_retry_config())
        .build()
        .map_err(|e| StoreError::Invalid(format!("build gcs put store: {e}")))?;
    let store = builder
        .build()
        .map_err(|e| StoreError::Invalid(format!("build gcs store: {e}")))?;
    Ok(CloudObjectStore::with_paginated_inner(
        store,
        put_store,
        redundancy,
        TokenRequirement::Version,
    ))
}

#[cfg(feature = "gcs")]
pub(crate) fn gcs_builder_from_env<I>(
    env_vars: I,
    bucket: &str,
    endpoint: Option<&str>,
    allow_http: bool,
) -> object_store::gcp::GoogleCloudStorageBuilder
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    use object_store::ClientConfigKey;
    use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};

    let mut builder = GoogleCloudStorageBuilder::new().with_http_connector(ListPageConnector::GCS);
    let mut fallback_service_account: Option<String> = None;
    let mut explicit_google_service_account = false;

    for (os_key, os_value) in env_vars {
        let (Some(key), Some(value)) = (os_key.to_str(), os_value.to_str()) else {
            continue;
        };
        if key == "SERVICE_ACCOUNT" {
            fallback_service_account = Some(value.to_owned());
            continue;
        }
        if !key.starts_with("GOOGLE_") {
            continue;
        }
        let Ok(config_key) = key.to_ascii_lowercase().parse::<GoogleConfigKey>() else {
            continue;
        };
        if !is_allowed_gcs_key(config_key) {
            continue;
        }
        if matches!(config_key, GoogleConfigKey::ServiceAccount) {
            explicit_google_service_account = true;
        }
        builder = builder.with_config(config_key, value);
    }

    if !explicit_google_service_account && let Some(sa_path) = fallback_service_account {
        builder = builder.with_service_account_path(sa_path);
    }

    builder = builder
        .with_bucket_name(bucket)
        .with_base_url(endpoint.unwrap_or(DEFAULT_GCS_BASE_URL))
        .with_skip_signature(false)
        .with_config(
            GoogleConfigKey::Client(ClientConfigKey::AllowHttp),
            allow_http.to_string(),
        )
        .with_config(
            GoogleConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
            "false",
        )
        .with_config(
            GoogleConfigKey::Client(ClientConfigKey::NoSystemCertificates),
            "false",
        );
    builder
}

#[cfg(feature = "gcs")]
pub(crate) fn build_gcs(
    bucket: &str,
    endpoint: Option<&str>,
    allow_http: bool,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    let builder = gcs_builder_from_env(std::env::vars_os(), bucket, endpoint, allow_http);
    build_gcs_from_builder(builder, redundancy).map(|store| CloudObjectStore {
        guarded_put: true,
        ..store
    })
}

#[cfg(not(feature = "gcs"))]
pub(crate) fn build_gcs(
    _bucket: &str,
    _endpoint: Option<&str>,
    _allow_http: bool,
    _redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    Err(StoreError::Invalid(
        "gcs adapter not compiled in; rebuild strata-cloud with `--features gcs`".to_owned(),
    ))
}

#[cfg(all(test, any(feature = "s3", feature = "azure", feature = "gcs")))]
#[path = "builder_tests.rs"]
mod tests;
