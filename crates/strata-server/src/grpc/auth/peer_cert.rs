//! Transport-level mTLS peer certificate extraction, SHA-256 subject fingerprinting, and
//! `WebPKI` certificate-chain verification for client and peer gRPC/HTTPS listeners.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use ring::digest::{SHA256, digest as sha256_digest};
use rustls::server::danger::ClientCertVerifier;
use rustls_pki_types::{CertificateDer, UnixTime};
use strata_node::security::SecurityError;
use tonic::Request;

use crate::config::SecurityConfig;
use crate::security::build_client_cert_verifier;

use super::CallerCredentials;

/// Verified transport-level mTLS peer certificate subject attached exclusively by
/// `strata-server`'s TLS transport adapters (never parsed from untrusted headers).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VerifiedPeerCert(pub(crate) String);

/// Transport-level mTLS certificate information extracted from an inbound `tonic::Request`.
#[derive(Clone, Debug, Default)]
pub struct GrpcPeerInfo {
    pub subject: Option<String>,
    pub cert_chain: Option<Vec<Vec<u8>>>,
}

impl GrpcPeerInfo {
    pub(super) fn as_creds<'a>(&'a self, auth_header: Option<&'a str>) -> CallerCredentials<'a> {
        CallerCredentials {
            auth_header,
            peer_cert_subject: self.subject.as_deref(),
            peer_cert_chain: self.cert_chain.as_deref(),
        }
    }
}

#[derive(Clone)]
pub(super) struct CertChainVerifier(Arc<dyn ClientCertVerifier>);

impl fmt::Debug for CertChainVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CertChainVerifier(..)")
    }
}

impl CertChainVerifier {
    pub(super) fn verify_chain(
        &self,
        chain: &[Vec<u8>],
        now_unix_secs: u64,
    ) -> Result<(), SecurityError> {
        let Some((leaf, rest)) = chain.split_first() else {
            return Err(SecurityError::Unauthenticated(
                "missing verified mTLS client certificate".to_owned(),
            ));
        };
        let end_entity = CertificateDer::from(leaf.as_slice());
        let intermediates: Vec<CertificateDer<'_>> = rest
            .iter()
            .map(|c| CertificateDer::from(c.as_slice()))
            .collect();
        let now = UnixTime::since_unix_epoch(Duration::from_secs(now_unix_secs));
        self.0
            .verify_client_cert(&end_entity, &intermediates, now)
            .map(|_| ())
            .map_err(|err| {
                SecurityError::Unauthenticated(format!("mTLS client certificate rejected: {err}"))
            })
    }
}

/// Loads dedicated `WebPKI` client-certificate verifiers for the client and peer CAs.
pub(super) fn load_cert_verifiers(
    sec: &SecurityConfig,
) -> Result<(Option<CertChainVerifier>, Option<CertChainVerifier>)> {
    let client = if sec.tls.require_client_cert {
        let ca = sec
            .tls
            .client_ca_path
            .as_ref()
            .context("missing tls.client_ca_path")?;
        Some(CertChainVerifier(build_client_cert_verifier(ca)?))
    } else {
        None
    };
    let peer = if sec.peer_tls.require_client_cert || sec.tls.require_client_cert {
        let ca = sec
            .peer_tls
            .client_ca_path
            .as_ref()
            .or(sec.tls.client_ca_path.as_ref())
            .context("missing peer client_ca_path")?;
        Some(CertChainVerifier(build_client_cert_verifier(ca)?))
    } else {
        None
    };
    Ok((client, peer))
}

/// Computes a stable `mtls:<full-sha256-hex>` caller subject from a verified client certificate DER.
#[must_use]
pub fn mtls_subject_from_der(cert_der: &[u8]) -> String {
    let digest = sha256_digest(&SHA256, cert_der);
    let mut hex = String::with_capacity(5 + 64);
    hex.push_str("mtls:");
    for b in digest.as_ref() {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// Extracts verified transport-level mTLS peer certificate info from a `tonic::Request`.
/// Never reads untrusted client metadata/headers.
pub fn extract_grpc_peer_info<T>(request: &Request<T>) -> GrpcPeerInfo {
    if let Some(certs) = request.peer_certs()
        && let Some(leaf) = certs.first()
    {
        let subject = mtls_subject_from_der(leaf.as_ref());
        let chain = certs.iter().map(|c| c.as_ref().to_vec()).collect();
        return GrpcPeerInfo {
            subject: Some(subject),
            cert_chain: Some(chain),
        };
    }
    let subject = request
        .extensions()
        .get::<VerifiedPeerCert>()
        .map(|p| p.0.clone());
    GrpcPeerInfo {
        subject,
        cert_chain: None,
    }
}
