//! Optional TLS / mTLS client configuration for [`crate::TonicPeerTransport`].

use strata_substrate::TransportError;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

/// Client-side TLS / mutual-TLS material attached to peer replication channels.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerClientTlsConfig {
    /// PEM-encoded CA certificate(s) authenticating peer server certificates.
    pub ca_pem: Vec<u8>,
    /// Optional PEM-encoded client certificate chain for mutual TLS.
    pub client_cert_pem: Option<Vec<u8>>,
    /// Optional PEM-encoded client private key paired with `client_cert_pem`.
    pub client_key_pem: Option<Vec<u8>>,
    /// Optional TLS SNI domain name override (useful when peers connect by IP).
    pub domain_name: Option<String>,
}

impl PeerClientTlsConfig {
    /// Applies this TLS/mTLS configuration to a `tonic` [`Endpoint`].
    pub(crate) fn apply(&self, endpoint: Endpoint) -> Result<Endpoint, TransportError> {
        let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&self.ca_pem));
        if let Some(domain) = &self.domain_name {
            tls = tls.domain_name(domain.clone());
        }
        if let (Some(cert), Some(key)) = (&self.client_cert_pem, &self.client_key_pem) {
            tls = tls.identity(Identity::from_pem(cert, key));
        }
        endpoint
            .tls_config(tls)
            .map_err(|e| TransportError::Protocol(format!("invalid peer TLS config: {e}")))
    }
}
