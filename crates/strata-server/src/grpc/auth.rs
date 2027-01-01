//! Live OIDC/JWT + mTLS + peer-mTLS + namespace RBAC enforcement wired into `ServerContext`
//! for both gRPC services and the Connect/HTTP-JSON gateway (`AC-01`..`AC-06`).

mod context;
mod peer_cert;

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result};
use strata_node::security::{
    AccessLevel, AuthMode, CallerIdentity, JwtVerifier, NamespaceAccess, OidcVerifierConfig,
    RbacPolicy, SecurityError, VerificationKey, parse_jwks_json,
};
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::config::SecurityConfig;
use crate::security::jwks::JwksRefresher;

use super::{map_security_error, unauthenticated_status};

pub(crate) use peer_cert::VerifiedPeerCert;
use peer_cert::{CertChainVerifier, load_cert_verifiers};
pub use peer_cert::{GrpcPeerInfo, extract_grpc_peer_info, mtls_subject_from_der};

/// Verified caller identity plus effective token expiration bound (for long-lived `Subscribe` streams).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedCaller {
    pub identity: CallerIdentity,
    /// Effective Unix timestamp (seconds, inclusive of configured clock skew) after which
    /// long-lived streams must terminate with `UNAUTHENTICATED` (`AC-06`).
    pub effective_expires_at_s: Option<u64>,
}

/// Separated untrusted header credentials and verified transport-level mTLS peer identity.
#[derive(Clone, Copy, Debug, Default)]
pub struct CallerCredentials<'a> {
    pub auth_header: Option<&'a str>,
    pub peer_cert_subject: Option<&'a str>,
    pub peer_cert_chain: Option<&'a [Vec<u8>]>,
}

/// Live server authentication & authorization state mounted inside [`super::ServerContext`].
#[derive(Clone, Debug, Default)]
pub struct ServerAuth {
    verifier: Option<JwtVerifier>,
    static_keys: BTreeMap<String, VerificationKey>,
    baseline_namespaces: BTreeMap<String, NamespaceAccess>,
    policy: RbacPolicy,
    mtls_subject_roles: BTreeMap<String, BTreeSet<String>>,
    client_cert_verifier: Option<CertChainVerifier>,
    peer_cert_verifier: Option<CertChainVerifier>,
    jwks_refresher: Option<JwksRefresher>,
}

impl ServerAuth {
    /// Creates an authentication state with auth disabled (`AuthMode::Disabled`).
    #[must_use]
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Creates an OIDC/JWT + RBAC authenticator enforcing `verifier` and `policy`.
    /// Forces `policy.mode = AuthMode::Oidc` so callers cannot accidentally fail open.
    #[must_use]
    pub fn oidc(verifier: JwtVerifier, mut policy: RbacPolicy) -> Self {
        policy.mode = AuthMode::Oidc;
        let baseline_namespaces = policy.namespaces.clone();
        Self {
            verifier: Some(verifier),
            static_keys: BTreeMap::new(),
            baseline_namespaces,
            policy,
            mtls_subject_roles: BTreeMap::new(),
            client_cert_verifier: None,
            peer_cert_verifier: None,
            jwks_refresher: None,
        }
    }

    /// Creates a mutual-TLS authenticator enforcing client TLS certificates and `policy`.
    #[must_use]
    pub fn mtls(mut policy: RbacPolicy) -> Self {
        policy.mode = AuthMode::Mtls;
        let baseline_namespaces = policy.namespaces.clone();
        Self {
            verifier: None,
            static_keys: BTreeMap::new(),
            baseline_namespaces,
            policy,
            mtls_subject_roles: BTreeMap::new(),
            client_cert_verifier: None,
            peer_cert_verifier: None,
            jwks_refresher: None,
        }
    }

    /// Attaches explicit role grants for verified mTLS client certificate subjects.
    #[must_use]
    pub fn with_mtls_subject_roles(
        mut self,
        mtls_subject_roles: BTreeMap<String, BTreeSet<String>>,
    ) -> Self {
        self.mtls_subject_roles = mtls_subject_roles;
        self
    }

    /// Attaches an HTTP [`JwksRefresher`] for rate-limited unknown-`kid` refresh.
    #[must_use]
    pub fn with_jwks_refresher(mut self, refresher: JwksRefresher) -> Self {
        self.jwks_refresher = Some(refresher);
        self
    }

    /// Constructs a live [`ServerAuth`] and optional background [`JwksRefresher`] from
    /// `[network.security]`.
    pub async fn from_security_config(
        sec: &SecurityConfig,
    ) -> Result<(Self, Option<JwksRefresher>)> {
        sec.validate()?;
        let (client_cert_verifier, peer_cert_verifier) = load_cert_verifiers(sec)?;
        let policy = RbacPolicy {
            mode: sec.auth.mode,
            cluster_admin_role: sec.auth.cluster_admin_role.clone(),
            namespaces: sec.auth.namespace_grants.clone(),
        };
        let (mut auth, refresher) = match sec.auth.mode {
            AuthMode::Disabled => (Self::disabled(), None),
            AuthMode::Mtls => (
                Self::mtls(policy).with_mtls_subject_roles(sec.auth.mtls_subject_roles.clone()),
                None,
            ),
            AuthMode::Oidc => build_oidc_auth(sec, policy).await?,
        };
        auth.client_cert_verifier = client_cert_verifier;
        auth.peer_cert_verifier = peer_cert_verifier;
        Ok((auth, refresher))
    }

    /// Returns the currently configured [`AuthMode`].
    #[must_use]
    pub const fn mode(&self) -> AuthMode {
        self.policy.mode
    }

    /// Returns `true` when authentication is active (`mode != AuthMode::Disabled` or verifier installed).
    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        !matches!(self.policy.mode, AuthMode::Disabled) || self.verifier.is_some()
    }

    fn peer_cert_verifier(&self) -> Option<CertChainVerifier> {
        self.peer_cert_verifier.clone()
    }

    fn jwks_refresher(&self) -> Option<JwksRefresher> {
        self.jwks_refresher.clone()
    }

    /// Atomically replaces remote JWKS keys in the mounted [`JwtVerifier`], ignoring empty remote
    /// keysets and always preserving configured `static_jwks_path` keys.
    pub fn replace_keys(&mut self, remote_keys: BTreeMap<String, VerificationKey>) {
        if remote_keys.is_empty() {
            return;
        }
        let mut merged = self.static_keys.clone();
        merged.extend(remote_keys);
        if let Some(verifier) = self.verifier.as_mut() {
            verifier.replace_keys(merged);
        }
    }

    /// Verifies an `Authorization` header against `policy` and `verifier` for `namespace`/`keyspace`.
    pub fn authorize_header(
        &mut self,
        auth_header: Option<&str>,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let creds = CallerCredentials {
            auth_header,
            peer_cert_subject: None,
            peer_cert_chain: None,
        };
        self.authorize_credentials(creds, namespace, keyspace, required, now_secs)
    }

    /// Verifies separated header and transport-mTLS credentials for `namespace` / `keyspace`.
    pub fn authorize_credentials(
        &mut self,
        creds: CallerCredentials<'_>,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, Status> {
        self.authorize_credentials_inner(creds, namespace, keyspace, required, now_secs)
            .map_err(|e| map_security_error(&e))
    }

    fn authorize_credentials_inner(
        &mut self,
        creds: CallerCredentials<'_>,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, SecurityError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let verified = self.verify_caller_inner(creds, now_secs)?;
        let effective_level = effective_required_level(keyspace, required);
        self.policy
            .authorize(Some(&verified.identity), namespace, effective_level)?;
        Ok(Some(verified))
    }

    /// Verifies that the caller holds the cluster super-admin role (`Strata.Cluster.Admin`).
    pub fn authorize_cluster_admin(
        &mut self,
        creds: CallerCredentials<'_>,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, Status> {
        self.authorize_cluster_admin_inner(creds, now_secs)
            .map_err(|e| map_security_error(&e))
    }

    fn authorize_cluster_admin_inner(
        &mut self,
        creds: CallerCredentials<'_>,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, SecurityError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let verified = self.verify_caller_inner(creds, now_secs)?;
        if self.policy.is_cluster_admin(&verified.identity) {
            return Ok(Some(verified));
        }
        Err(SecurityError::PermissionDenied {
            namespace: "*".to_owned(),
            required: AccessLevel::Admin,
        })
    }

    /// Verifies anti-self-lockout when updating namespace access grants (`AC-05`).
    pub fn check_no_self_lockout(
        &self,
        caller: &CallerIdentity,
        namespace: &str,
        proposed: &NamespaceAccess,
    ) -> Result<(), Status> {
        self.policy
            .check_no_self_lockout(caller, namespace, proposed)
            .map_err(|e| map_security_error(&e))
    }

    /// Verifies caller identity only (without namespace RBAC) for authenticated read-only
    /// metadata endpoints such as `/v1/console/cluster`.
    pub fn verify_caller(
        &mut self,
        creds: CallerCredentials<'_>,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, Status> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.verify_caller_inner(creds, now_secs)
            .map(Some)
            .map_err(|e| map_security_error(&e))
    }

    pub(crate) fn verify_caller_only_inner(
        &mut self,
        creds: CallerCredentials<'_>,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, SecurityError> {
        if !self.is_enabled() {
            return Ok(None);
        }
        self.verify_caller_inner(creds, now_secs).map(Some)
    }

    /// Returns the currently configured RBAC grant set for `namespace`, if any.
    #[must_use]
    pub fn namespace_access(&self, namespace: &str) -> Option<&NamespaceAccess> {
        self.policy.namespaces.get(namespace)
    }

    /// Dynamically installs or replaces the RBAC grant set for `namespace` (from `ApplySchema`).
    pub fn set_namespace_access(&mut self, namespace: &str, access: NamespaceAccess) {
        self.policy.namespaces.insert(namespace.to_owned(), access);
    }

    /// Reconciles live namespace RBAC grants against the authoritative persisted `_access.json`
    /// snapshot in object storage, preserving static config baseline grants for namespaces that
    /// have no persisted override and propagating both additions and revocations cleanly.
    pub fn reconcile_persisted_namespaces(&mut self, persisted: BTreeMap<String, NamespaceAccess>) {
        let mut merged = self.baseline_namespaces.clone();
        merged.extend(persisted);
        self.policy.namespaces = merged;
    }

    fn verify_caller_inner(
        &mut self,
        creds: CallerCredentials<'_>,
        now_secs: u64,
    ) -> Result<VerifiedCaller, SecurityError> {
        if self.policy.mode == AuthMode::Mtls {
            if let (Some(verifier), Some(chain)) =
                (self.client_cert_verifier.as_ref(), creds.peer_cert_chain)
            {
                verifier.verify_chain(chain, now_secs)?;
            }
            return mtls_verified_caller(creds.peer_cert_subject, &self.mtls_subject_roles);
        }
        let Some(raw_header) = creds.auth_header.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(SecurityError::Unauthenticated(
                "missing authorization header".to_owned(),
            ));
        };
        let Some(verifier) = self.verifier.as_mut() else {
            return Err(SecurityError::Unauthenticated(
                "OIDC verifier is not configured".to_owned(),
            ));
        };
        let (identity, exp) = verifier.verify_bearer_with_expiry(raw_header, now_secs)?;
        let effective_expires_at_s = Some(exp.saturating_add(verifier.clock_skew_secs()));
        Ok(VerifiedCaller {
            identity,
            effective_expires_at_s,
        })
    }
}

async fn build_oidc_auth(
    sec: &SecurityConfig,
    policy: RbacPolicy,
) -> Result<(ServerAuth, Option<JwksRefresher>)> {
    let issuer = sec.auth.issuer.clone().unwrap_or_default();
    let audience = sec.auth.audience.clone().unwrap_or_default();
    let mut oidc_cfg = OidcVerifierConfig::new(issuer, audience);
    oidc_cfg.clock_skew_secs = sec.auth.clock_skew_secs;
    let static_keys = if let Some(path) = &sec.auth.static_jwks_path {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("read static JWKS {}", path.display()))?;
        parse_jwks_json(&raw).context("parse static JWKS JSON")?
    } else {
        BTreeMap::new()
    };
    oidc_cfg.keys.extend(static_keys.clone());
    let refresher = JwksRefresher::resolve_and_create(&sec.auth).await?;
    if let Some(ref r) = refresher {
        match r.fetch_keys().await {
            Ok(keys) if !keys.is_empty() => oidc_cfg.keys.extend(keys),
            Ok(_) if oidc_cfg.keys.is_empty() => {
                anyhow::bail!("initial JWKS fetch returned no supported signing keys");
            }
            Ok(_) => {}
            Err(err) if oidc_cfg.keys.is_empty() => {
                return Err(err).context("initial JWKS fetch failed");
            }
            Err(err) => {
                tracing::warn!(error = %err, "initial remote JWKS fetch failed; using static keys");
            }
        }
    }
    let verifier = JwtVerifier::new(oidc_cfg).context("build JWT verifier")?;
    let mut auth = ServerAuth::oidc(verifier, policy);
    auth.static_keys = static_keys;
    if let Some(ref r) = refresher {
        auth = auth.with_jwks_refresher(r.clone());
    }
    Ok((auth, refresher))
}

fn mtls_verified_caller(
    peer_cert_subject: Option<&str>,
    subject_roles: &BTreeMap<String, BTreeSet<String>>,
) -> Result<VerifiedCaller, SecurityError> {
    let Some(sub) = peer_cert_subject.map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(SecurityError::Unauthenticated(
            "missing verified mTLS client certificate".to_owned(),
        ));
    };
    let mut roles = BTreeSet::new();
    roles.insert(sub.to_owned());
    if let Some(mapped) = subject_roles.get(sub) {
        roles.extend(mapped.iter().cloned());
    }
    Ok(VerifiedCaller {
        identity: CallerIdentity {
            sub: sub.to_owned(),
            client_id: Some("mtls".to_owned()),
            roles,
            scopes: BTreeSet::new(),
        },
        effective_expires_at_s: None,
    })
}

/// Returns `true` for exact 3-segment consumer-group internal lease and dead-letter keyspaces
/// (`<ks>.leases.<consumer>` or `<ks>.deadletter.<consumer>`), which callers with
/// namespace `read` access are permitted to write (`AC-02`).
#[must_use]
pub fn is_consumer_internal_keyspace(keyspace: &str) -> bool {
    let mut parts = keyspace.split('.');
    let (Some(ks), Some(kind), Some(consumer), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    matches!(kind, "leases" | "deadletter")
        && is_valid_single_segment(ks)
        && is_valid_single_segment(consumer)
}

fn is_valid_single_segment(seg: &str) -> bool {
    !seg.is_empty()
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn effective_required_level(keyspace: Option<&str>, required: AccessLevel) -> AccessLevel {
    if required == AccessLevel::Write && keyspace.is_some_and(is_consumer_internal_keyspace) {
        return AccessLevel::Read;
    }
    required
}

/// Extracts a single `authorization` header string from gRPC metadata, failing closed if
/// multiple `authorization` headers are supplied or any value is non-ASCII.
pub fn extract_authorization_header(metadata: &MetadataMap) -> Result<Option<&str>, Status> {
    let mut iter = metadata.get_all("authorization").iter();
    let Some(first) = iter.next() else {
        return Ok(None);
    };
    if iter.next().is_some() {
        return Err(unauthenticated_status(
            "multiple authorization headers are not permitted",
        ));
    }
    first
        .to_str()
        .map(Some)
        .map_err(|_| unauthenticated_status("authorization header is not valid ASCII"))
}

#[cfg(test)]
#[path = "auth_tests.rs"]
mod tests;
