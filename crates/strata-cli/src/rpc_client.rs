//! Shared TLS/mTLS + Bearer-token gRPC client builders for `strata-cli`.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Args;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use stratadb_client::{ClientConfig, ClientTlsConfig, StrataClient};
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig as TonicClientTlsConfig, Identity};

/// Global authentication and TLS/mTLS flags accepted by every network-connected `strata-cli` command.
#[derive(Clone, Debug, Default, Args)]
pub(crate) struct ConnectionAuthArgs {
    /// Bearer JWT token attached as `Authorization: Bearer <token>`.
    #[arg(long, global = true, env = "STRATA_BEARER_TOKEN")]
    pub(crate) bearer_token: Option<String>,
    /// PEM CA certificate bundle for verifying TLS-enabled nodes.
    #[arg(long, global = true, env = "STRATA_CA_CERT")]
    pub(crate) ca_cert: Option<PathBuf>,
    /// PEM client certificate chain for mTLS authentication.
    #[arg(long, global = true, env = "STRATA_CLIENT_CERT")]
    pub(crate) client_cert: Option<PathBuf>,
    /// PEM client private key for mTLS authentication.
    #[arg(long, global = true, env = "STRATA_CLIENT_KEY")]
    pub(crate) client_key: Option<PathBuf>,
    /// Optional TLS SNI / server certificate domain override.
    #[arg(long, global = true, env = "STRATA_TLS_DOMAIN")]
    pub(crate) tls_domain: Option<String>,
}

impl ConnectionAuthArgs {
    pub(crate) fn load_client_tls(&self) -> Result<Option<ClientTlsConfig>> {
        if self.ca_cert.is_none()
            && self.client_cert.is_none()
            && self.client_key.is_none()
            && self.tls_domain.is_none()
        {
            return Ok(None);
        }
        if self.client_cert.is_some() != self.client_key.is_some() {
            bail!("--client-cert and --client-key must be supplied together");
        }
        let ca_cert_pem = self
            .ca_cert
            .as_ref()
            .map(|p| std::fs::read(p).with_context(|| format!("read --ca-cert {}", p.display())))
            .transpose()?;
        let client_cert_pem = self
            .client_cert
            .as_ref()
            .map(|p| {
                std::fs::read(p).with_context(|| format!("read --client-cert {}", p.display()))
            })
            .transpose()?;
        let client_key_pem = self
            .client_key
            .as_ref()
            .map(|p| std::fs::read(p).with_context(|| format!("read --client-key {}", p.display())))
            .transpose()?;
        Ok(Some(ClientTlsConfig {
            ca_cert_pem,
            client_cert_pem,
            client_key_pem,
            domain_name: self.tls_domain.clone(),
        }))
    }
}

pub(crate) async fn connect_admin(
    endpoint: &str,
    auth: &ConnectionAuthArgs,
) -> Result<StrataAdminClient<Channel>> {
    let tls = auth.load_client_tls()?;
    let uri = normalize_endpoint(endpoint, tls.is_some());
    if tls.is_some() && !uri.starts_with("https://") {
        bail!("refusing plaintext endpoint {uri:?} when TLS flags are configured; use https://");
    }
    let mut ep = Channel::from_shared(uri.clone())
        .with_context(|| format!("invalid gRPC endpoint {uri:?}"))?
        .connect_timeout(Duration::from_secs(10));
    if uri.starts_with("https://") || tls.is_some() {
        let mut tonic_tls = TonicClientTlsConfig::new().with_webpki_roots();
        if let Some(ref cfg) = tls {
            if let Some(ca) = &cfg.ca_cert_pem {
                tonic_tls = tonic_tls.ca_certificate(Certificate::from_pem(ca));
            }
            if let (Some(cert), Some(key)) = (&cfg.client_cert_pem, &cfg.client_key_pem) {
                tonic_tls = tonic_tls.identity(Identity::from_pem(cert, key));
            }
            if let Some(domain) = &cfg.domain_name {
                tonic_tls = tonic_tls.domain_name(domain.clone());
            }
        }
        ep = ep
            .tls_config(tonic_tls)
            .with_context(|| format!("configure TLS for {uri:?}"))?;
    }
    let channel = ep
        .connect()
        .await
        .with_context(|| format!("connect StrataAdmin at {uri}"))?;
    Ok(StrataAdminClient::new(channel))
}

pub(crate) fn authed_request<T>(msg: T, auth: &ConnectionAuthArgs) -> Result<tonic::Request<T>> {
    let mut req = tonic::Request::new(msg);
    if let Some(raw) = auth
        .bearer_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let header_val = if raw.starts_with("Bearer ") || raw.starts_with("bearer ") {
            raw.to_owned()
        } else {
            format!("Bearer {raw}")
        };
        let meta = MetadataValue::try_from(header_val.as_str())
            .context("invalid ASCII characters in --bearer-token")?;
        req.metadata_mut().insert("authorization", meta);
    }
    Ok(req)
}

pub(crate) async fn connect_strata_client(
    endpoint: &str,
    auth: &ConnectionAuthArgs,
) -> Result<StrataClient> {
    let mut cfg = ClientConfig::new(endpoint.to_owned());
    cfg.bearer_token.clone_from(&auth.bearer_token);
    cfg.tls = auth.load_client_tls()?;
    cfg.validate_on_start = false;
    StrataClient::connect(cfg)
        .await
        .with_context(|| format!("connect StrataClient to {endpoint}"))
}

fn normalize_endpoint(raw: &str, prefer_https: bool) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else if prefer_https {
        format!("https://{trimmed}")
    } else {
        format!("http://{trimmed}")
    }
}
