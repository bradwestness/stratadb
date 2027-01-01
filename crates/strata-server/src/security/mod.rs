//! Live TLS / mTLS certificate loading and OIDC/JWKS security runtime wiring for `strata-server`.

pub mod jwks;

use std::path::Path;
use std::sync::{Arc, Once};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use rustls::RootCertStore;
use rustls::ServerConfig as RustlsServerConfig;
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::ClientCertVerifier;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use strata_host::PeerClientTlsConfig;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Certificate, Identity, ServerTlsConfig};

use crate::config::{DEFAULT_JWKS_REFRESH_INTERVAL_SECS, NetworkConfig, SecurityConfig, TlsConfig};
use crate::grpc::auth::ServerAuth;
use crate::grpc::{ServerContext, build_grpc_router_with_tls, wait_for_shutdown};
use crate::http_gateway::HttpGatewayHandle;

use self::jwks::{JwksRefresher, spawn_jwks_refresh_task};

/// Started security-wired server tasks returned by [`PreparedSecurity::start_services`].
pub(crate) struct StartedSecurityServices {
    pub(crate) jwks_task: Option<JoinHandle<()>>,
    pub(crate) server_task: JoinHandle<Result<(), tonic::transport::Error>>,
    pub(crate) http_gateway: Option<HttpGatewayHandle>,
    pub(crate) http_tls: Option<TlsAcceptor>,
}

/// Prepared TLS listeners, live auth state, and optional JWKS refresher for [`crate::RunningNode`].
pub(crate) struct PreparedSecurity {
    pub(crate) grpc_tls: Option<ServerTlsConfig>,
    pub(crate) http_tls: Option<TlsAcceptor>,
    pub(crate) auth: ServerAuth,
    pub(crate) jwks_refresher: Option<JwksRefresher>,
    pub(crate) jwks_interval: Duration,
}

impl PreparedSecurity {
    /// Validates `[network.security]` and loads TLS certs, static/remote JWKS, and RBAC policy.
    pub(crate) async fn load(sec: Option<&SecurityConfig>) -> Result<Self> {
        let Some(sec) = sec else {
            return Ok(Self {
                grpc_tls: None,
                http_tls: None,
                auth: ServerAuth::disabled(),
                jwks_refresher: None,
                jwks_interval: Duration::from_secs(DEFAULT_JWKS_REFRESH_INTERVAL_SECS),
            });
        };
        sec.validate()?;
        let grpc_tls = build_tonic_server_tls_for_security(sec)?;
        let http_tls = build_http_tls_acceptor(&sec.tls)?;
        let (auth, jwks_refresher) = ServerAuth::from_security_config(sec).await?;
        Ok(Self {
            grpc_tls,
            http_tls,
            auth,
            jwks_refresher,
            jwks_interval: Duration::from_secs(sec.auth.jwks_refresh_interval_secs),
        })
    }

    /// Validates and binds all fallible listeners/routers up front before spawning any background
    /// tasks so a startup error (e.g., `EADDRINUSE` or bad TLS key) never leaks background tasks.
    pub(crate) async fn start_services(
        self,
        listener: TcpListener,
        ctx: &Arc<ServerContext>,
        network: &NetworkConfig,
    ) -> Result<StartedSecurityServices> {
        ctx.set_auth(self.auth).await;
        let router =
            build_grpc_router_with_tls(ctx, self.grpc_tls).context("configure gRPC TLS")?;
        let http_listener = match network.http_listen_addr.as_deref() {
            Some(addr) => {
                let bound = TcpListener::bind(addr)
                    .await
                    .with_context(|| format!("bind HTTP gateway on {addr}"))?;
                let local_addr = bound.local_addr().context("query HTTP local_addr")?;
                Some((bound, local_addr))
            }
            None => None,
        };

        // All fallible operations have succeeded; spawn background tasks cleanly.
        let jwks_task = self.jwks_refresher.map(|refresher| {
            spawn_jwks_refresh_task(
                Arc::clone(ctx),
                refresher,
                self.jwks_interval,
                ctx.subscribe_shutdown(),
            )
        });
        let incoming = TcpListenerStream::new(listener);
        let mut shutdown_rx = ctx.subscribe_shutdown();
        let server_task = tokio::spawn(async move {
            router
                .serve_with_incoming_shutdown(incoming, async move {
                    wait_for_shutdown(&mut shutdown_rx).await;
                })
                .await
        });
        let http_gateway = http_listener.map(|(bound, local_addr)| {
            HttpGatewayHandle::start_bound_with_tls(
                bound,
                local_addr,
                Arc::clone(ctx),
                self.http_tls.clone(),
            )
        });
        Ok(StartedSecurityServices {
            jwks_task,
            server_task,
            http_gateway,
            http_tls: self.http_tls,
        })
    }
}

static CRYPTO_PROVIDER_INIT: Once = Once::new();

fn ring_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Ensures `rustls` uses the `ring` crypto provider across tonic, reqwest, and HTTP TLS.
pub fn ensure_crypto_provider() {
    CRYPTO_PROVIDER_INIT.call_once(|| {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Builds a `tonic` [`ServerTlsConfig`] from a validated [`TlsConfig`] (supporting TLS & mTLS).
pub fn build_tonic_server_tls(cfg: &TlsConfig) -> Result<Option<ServerTlsConfig>> {
    build_tonic_server_tls_with_ca(cfg, None, false)
}

fn build_tonic_server_tls_for_security(sec: &SecurityConfig) -> Result<Option<ServerTlsConfig>> {
    if sec.tls.require_client_cert {
        let extra_peer_ca =
            if sec.peer_tls.client_ca_path.as_deref() == sec.tls.client_ca_path.as_deref() {
                None
            } else {
                sec.peer_tls.client_ca_path.as_deref()
            };
        build_tonic_server_tls_with_ca(&sec.tls, extra_peer_ca, false)
    } else if sec.peer_tls.require_client_cert {
        // OIDC + peer mTLS on shared gRPC listener: accept optional client certificates signed
        // by `peer_tls.client_ca_path` so external OIDC clients connect without a client cert
        // while `authorize_peer_grpc` strictly enforces peer mTLS on `PeerReplication` RPCs.
        build_tonic_server_tls_with_ca(&sec.tls, sec.peer_tls.client_ca_path.as_deref(), true)
    } else {
        build_tonic_server_tls_with_ca(&sec.tls, None, false)
    }
}

fn build_tonic_server_tls_with_ca(
    cfg: &TlsConfig,
    peer_ca_path: Option<&Path>,
    client_auth_optional: bool,
) -> Result<Option<ServerTlsConfig>> {
    if !cfg.is_enabled() {
        return Ok(None);
    }
    ensure_crypto_provider();
    cfg.validate("security.tls")?;
    let cert_path = cfg.cert_path.as_ref().context("missing tls.cert_path")?;
    let key_path = cfg.key_path.as_ref().context("missing tls.key_path")?;
    let cert_pem = std::fs::read(cert_path)
        .with_context(|| format!("read TLS cert {}", cert_path.display()))?;
    let key_pem =
        std::fs::read(key_path).with_context(|| format!("read TLS key {}", key_path.display()))?;
    let tls = ServerTlsConfig::new().identity(Identity::from_pem(cert_pem, key_pem));
    attach_server_client_ca(tls, cfg, peer_ca_path, client_auth_optional).map(Some)
}

fn attach_server_client_ca(
    tls: ServerTlsConfig,
    cfg: &TlsConfig,
    peer_ca_path: Option<&Path>,
    client_auth_optional: bool,
) -> Result<ServerTlsConfig> {
    if cfg.require_client_cert {
        let ca_path = cfg
            .client_ca_path
            .as_ref()
            .context("missing tls.client_ca_path for mTLS")?;
        let mut ca_pem = std::fs::read(ca_path)
            .with_context(|| format!("read TLS client CA {}", ca_path.display()))?;
        if let Some(extra_path) = peer_ca_path {
            let extra_pem = std::fs::read(extra_path)
                .with_context(|| format!("read peer TLS client CA {}", extra_path.display()))?;
            if !ca_pem.ends_with(b"\n") {
                ca_pem.push(b'\n');
            }
            ca_pem.extend_from_slice(&extra_pem);
        }
        return Ok(tls.client_ca_root(Certificate::from_pem(ca_pem)));
    }
    if client_auth_optional {
        let ca_path = peer_ca_path.context("missing peer_tls.client_ca_path for peer mTLS")?;
        let ca_pem = std::fs::read(ca_path)
            .with_context(|| format!("read peer TLS client CA {}", ca_path.display()))?;
        return Ok(tls
            .client_ca_root(Certificate::from_pem(ca_pem))
            .client_auth_optional(true));
    }
    Ok(tls)
}

/// Builds a [`PeerClientTlsConfig`] from `[network.security.peer_tls]` (or falls back to
/// `[network.security.tls]` when peer TLS shares the node's listener certs).
pub fn build_peer_client_tls(
    peer_tls: &TlsConfig,
    server_tls: &TlsConfig,
) -> Result<Option<PeerClientTlsConfig>> {
    let effective = if peer_tls.is_enabled() || peer_tls.client_ca_path.is_some() {
        peer_tls
    } else if server_tls.is_enabled() {
        server_tls
    } else {
        return Ok(None);
    };
    ensure_crypto_provider();
    let ca_path = effective
        .client_ca_path
        .as_ref()
        .or(effective.cert_path.as_ref())
        .context("peer TLS requires client_ca_path or cert_path")?;
    let mut ca_pem = std::fs::read(ca_path)
        .with_context(|| format!("read peer CA cert {}", ca_path.display()))?;
    if let Some(srv_ca) = server_tls.client_ca_path.as_ref()
        && srv_ca != ca_path
    {
        let extra = std::fs::read(srv_ca)
            .with_context(|| format!("read server CA cert {}", srv_ca.display()))?;
        if !ca_pem.ends_with(b"\n") {
            ca_pem.push(b'\n');
        }
        ca_pem.extend_from_slice(&extra);
    }
    let (client_cert_pem, client_key_pem) = match (&effective.cert_path, &effective.key_path) {
        (Some(c), Some(k)) => (
            Some(std::fs::read(c).with_context(|| format!("read peer cert {}", c.display()))?),
            Some(std::fs::read(k).with_context(|| format!("read peer key {}", k.display()))?),
        ),
        _ => (None, None),
    };
    Ok(Some(PeerClientTlsConfig {
        ca_pem,
        client_cert_pem,
        client_key_pem,
        domain_name: effective.server_name.clone(),
    }))
}

/// Builds a `tokio_rustls::TlsAcceptor` for the Connect/HTTP-JSON gateway when TLS is enabled.
pub fn build_http_tls_acceptor(cfg: &TlsConfig) -> Result<Option<TlsAcceptor>> {
    if !cfg.is_enabled() {
        return Ok(None);
    }
    ensure_crypto_provider();
    cfg.validate("security.tls")?;
    let cert_path = cfg.cert_path.as_ref().context("missing tls.cert_path")?;
    let key_path = cfg.key_path.as_ref().context("missing tls.key_path")?;
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .with_context(|| format!("open HTTP TLS cert {}", cert_path.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("parse HTTP TLS PEM certificates")?;
    if certs.is_empty() {
        bail!(
            "HTTP TLS cert file {} contains no certificates",
            cert_path.display()
        );
    }
    let key = PrivateKeyDer::from_pem_file(key_path)
        .with_context(|| format!("read HTTP TLS private key {}", key_path.display()))?;

    let builder = RustlsServerConfig::builder_with_provider(ring_crypto_provider())
        .with_safe_default_protocol_versions()
        .context("configure HTTP TLS protocol versions")?;
    let server_cfg = if cfg.require_client_cert {
        let ca_path = cfg
            .client_ca_path
            .as_ref()
            .context("missing tls.client_ca_path for HTTP mTLS")?;
        let verifier = build_client_cert_verifier(ca_path)?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .context("configure HTTP mTLS server identity")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("configure HTTP TLS server identity")?
    };
    Ok(Some(TlsAcceptor::from(Arc::new(server_cfg))))
}

/// Builds a `rustls` `WebPKI` client certificate verifier from a PEM CA bundle file.
pub(crate) fn build_client_cert_verifier(ca_path: &Path) -> Result<Arc<dyn ClientCertVerifier>> {
    ensure_crypto_provider();
    let roots = load_client_ca_roots(ca_path)?;
    WebPkiClientVerifier::builder_with_provider(Arc::new(roots), ring_crypto_provider())
        .build()
        .context("build mTLS client certificate verifier")
}

fn load_client_ca_roots(ca_path: &Path) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for ca in CertificateDer::pem_file_iter(ca_path)
        .with_context(|| format!("open client CA {}", ca_path.display()))?
    {
        roots
            .add(ca.context("parse client CA cert")?)
            .context("add client CA to root store")?;
    }
    if roots.is_empty() {
        bail!(
            "client CA file {} contains no certificates",
            ca_path.display()
        );
    }
    Ok(roots)
}
