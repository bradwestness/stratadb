//! Reqwest transport for the object PUT, with provider signing handled by Arrow.

use std::error::Error;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use object_store::ClientConfigKey::{
    self, AllowHttp, AllowInvalidCertificates, ConnectTimeout, Http1Only, Http2KeepAliveInterval,
    Http2KeepAliveTimeout, Http2KeepAliveWhileIdle, Http2MaxFrameSize, Http2Only,
    NoSystemCertificates, PoolIdleTimeout, PoolMaxIdlePerHost, ProxyCaCertificate, ProxyExcludes,
    ProxyUrl, RandomizeAddresses, ReadTimeout, Timeout, UserAgent,
};
use object_store::ClientOptions;
use object_store::client::HttpClient;
use rand::seq::SliceRandom;
use reqwest::ClientBuilder;
use thiserror::Error;

type BoxError = Box<dyn Error + Send + Sync>;

#[derive(Debug, Error)]
#[error("invalid conditional PUT client option {key:?}: {source}")]
struct InvalidOption {
    key: ClientConfigKey,
    source: BoxError,
}

pub(crate) fn conditional_client(options: &ClientOptions) -> object_store::Result<HttpClient> {
    let build = || -> Result<_, BoxError> {
        // Arrow's ReqwestConnector does not expose its client builder.
        // Apply the same transport options available to our provider builders.
        let builder =
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .no_gzip()
                .no_brotli()
                .no_zstd()
                .no_deflate()
                .user_agent(options.get_config_value(&UserAgent).unwrap_or_else(|| {
                    concat!("strata-cloud/", env!("CARGO_PKG_VERSION")).to_owned()
                }));
        let builder = configure_http(builder, options)?;
        let builder = configure_timeouts(builder, options)?;
        Ok(configure_proxy(builder, options)?.build()?)
    };
    build()
        .map(HttpClient::new)
        .map_err(|source| object_store::Error::Generic {
            store: "conditional PUT transport",
            source,
        })
}

fn configure_http(
    mut builder: ClientBuilder,
    options: &ClientOptions,
) -> Result<ClientBuilder, InvalidOption> {
    builder = builder
        .https_only(!enabled(options, AllowHttp)?)
        .danger_accept_invalid_certs(enabled(options, AllowInvalidCertificates)?);
    if enabled(options, NoSystemCertificates)? {
        builder = builder.tls_certs_only([]);
    }
    if enabled(options, Http1Only)? {
        builder = builder.http1_only();
    }
    if enabled(options, Http2Only)? {
        builder = builder.http2_prior_knowledge();
    }
    if enabled(options, Http2KeepAliveWhileIdle)? {
        builder = builder.http2_keep_alive_while_idle(true);
    }
    if let Some(size) = option(options, Http2MaxFrameSize, u32::from_str)? {
        builder = builder.http2_max_frame_size(size);
    }
    if enabled(options, RandomizeAddresses)? {
        builder = builder.dns_resolver(Arc::new(ShuffleDns));
    }
    Ok(builder)
}

fn configure_timeouts(
    mut builder: ClientBuilder,
    options: &ClientOptions,
) -> Result<ClientBuilder, InvalidOption> {
    type SetDuration = fn(ClientBuilder, Duration) -> ClientBuilder;
    let setters: [(ClientConfigKey, SetDuration); 6] = [
        (Timeout, ClientBuilder::timeout),
        (ConnectTimeout, ClientBuilder::connect_timeout),
        (ReadTimeout, ClientBuilder::read_timeout),
        (PoolIdleTimeout, |b, value| b.pool_idle_timeout(value)),
        (Http2KeepAliveInterval, |b, value| {
            b.http2_keep_alive_interval(value)
        }),
        (
            Http2KeepAliveTimeout,
            ClientBuilder::http2_keep_alive_timeout,
        ),
    ];
    for (key, set) in setters {
        if let Some(duration) = option(options, key, humantime::parse_duration)? {
            builder = set(builder, duration);
        }
    }
    if let Some(max) = option(options, PoolMaxIdlePerHost, usize::from_str)? {
        builder = builder.pool_max_idle_per_host(max);
    }
    Ok(builder)
}

fn configure_proxy(
    mut builder: ClientBuilder,
    options: &ClientOptions,
) -> Result<ClientBuilder, reqwest::Error> {
    if let Some(url) = options.get_config_value(&ProxyUrl) {
        let mut proxy = reqwest::Proxy::all(url)?;
        if let Some(excludes) = options.get_config_value(&ProxyExcludes) {
            proxy = proxy.no_proxy(reqwest::NoProxy::from_string(&excludes));
        }
        if let Some(certificate) = options.get_config_value(&ProxyCaCertificate) {
            builder =
                builder.tls_certs_merge([reqwest::Certificate::from_pem(certificate.as_bytes())?]);
        }
        builder = builder.proxy(proxy);
    }
    Ok(builder)
}

fn enabled(options: &ClientOptions, key: ClientConfigKey) -> Result<bool, InvalidOption> {
    Ok(option(options, key, |value| {
        match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "on" | "yes" | "y" => Ok(true),
            "0" | "false" | "off" | "no" | "n" => Ok(false),
            _ => Err(std::io::Error::other("expected a boolean")),
        }
    })?
    .unwrap_or_default())
}

fn option<T, E: Into<BoxError>>(
    options: &ClientOptions,
    key: ClientConfigKey,
    parse: impl FnOnce(&str) -> Result<T, E>,
) -> Result<Option<T>, InvalidOption> {
    options
        .get_config_value(&key)
        .map(|value| {
            parse(&value).map_err(|error| InvalidOption {
                key,
                source: error.into(),
            })
        })
        .transpose()
}

struct ShuffleDns;

impl reqwest::dns::Resolve for ShuffleDns {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let mut addresses: Vec<_> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            addresses.shuffle(&mut rand::rng());
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}
