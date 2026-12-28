//! Live OIDC/JWT + namespace RBAC enforcement wired into `ServerContext` for both gRPC
//! services and the Connect/HTTP-JSON gateway (`AC-01`..`AC-06`).

use strata_node::security::{
    AccessLevel, AuthMode, CallerIdentity, JwtVerifier, NamespaceAccess, RbacPolicy, SecurityError,
};
use strata_substrate::{Clock, Env};
use tonic::Status;
use tonic::metadata::MetadataMap;

use super::{ServerContext, map_security_error, permission_denied_status, unauthenticated_status};

/// Verified caller identity plus effective token expiration bound (for long-lived `Subscribe` streams).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedCaller {
    pub identity: CallerIdentity,
    /// Effective Unix timestamp (seconds, inclusive of configured clock skew) after which
    /// long-lived streams must terminate with `UNAUTHENTICATED` (`AC-06`).
    pub effective_expires_at_s: Option<u64>,
}

/// Live server authentication & authorization state mounted inside [`ServerContext`].
#[derive(Clone, Debug, Default)]
pub struct ServerAuth {
    verifier: Option<JwtVerifier>,
    policy: RbacPolicy,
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
    pub const fn oidc(verifier: JwtVerifier, mut policy: RbacPolicy) -> Self {
        policy.mode = AuthMode::Oidc;
        Self {
            verifier: Some(verifier),
            policy,
        }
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

    /// Verifies an optional `Authorization` header value against `policy` and `verifier`.
    pub fn authorize_header(
        &mut self,
        auth_header: Option<&str>,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, Status> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let verified = self.verify_caller(auth_header, now_secs)?;
        let effective_level = effective_required_level(keyspace, required);
        self.policy
            .authorize(Some(&verified.identity), namespace, effective_level)
            .map_err(|e| map_security_error(&e))?;
        Ok(Some(verified))
    }

    /// Verifies that the caller holds the cluster super-admin role (`Strata.Cluster.Admin`).
    pub fn authorize_cluster_admin(
        &mut self,
        auth_header: Option<&str>,
        now_secs: u64,
    ) -> Result<Option<VerifiedCaller>, Status> {
        if !self.is_enabled() {
            return Ok(None);
        }
        let verified = self.verify_caller(auth_header, now_secs)?;
        if self.policy.is_cluster_admin(&verified.identity) {
            return Ok(Some(verified));
        }
        Err(permission_denied_status("*", AccessLevel::Admin))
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

    fn verify_caller(
        &mut self,
        auth_header: Option<&str>,
        now_secs: u64,
    ) -> Result<VerifiedCaller, Status> {
        let Some(raw_header) = auth_header.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(unauthenticated_status("missing authorization header"));
        };
        let Some(verifier) = self.verifier.as_mut() else {
            return Err(map_security_error(&SecurityError::Unauthenticated(
                "OIDC verifier is not configured".to_owned(),
            )));
        };
        let (identity, exp) = verifier
            .verify_bearer_with_expiry(raw_header, now_secs)
            .map_err(|e| map_security_error(&e))?;
        let effective_expires_at_s = Some(exp.saturating_add(verifier.clock_skew_secs()));
        Ok(VerifiedCaller {
            identity,
            effective_expires_at_s,
        })
    }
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

impl ServerContext {
    /// Replaces the live [`ServerAuth`] policy/verifier on this server context.
    pub async fn set_auth(&self, auth: ServerAuth) {
        *self.auth.lock().await = auth;
    }

    /// Returns the server's current wall-clock Unix timestamp in seconds.
    #[must_use]
    pub fn now_unix_secs(&self) -> u64 {
        self.env.clock().wall().0 / 1_000_000
    }

    /// Authorizes a gRPC request's metadata for `required` access on `namespace` / `keyspace`.
    pub async fn authorize_grpc(
        &self,
        metadata: &MetadataMap,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let auth_header = extract_authorization_header(metadata)?;
        let now_secs = self.now_unix_secs();
        let mut guard = self.auth.lock().await;
        guard.authorize_header(auth_header, namespace, keyspace, required, now_secs)
    }

    /// Authorizes a gRPC request's metadata as a cluster super-admin (`Strata.Cluster.Admin`).
    pub async fn authorize_grpc_cluster_admin(
        &self,
        metadata: &MetadataMap,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let auth_header = extract_authorization_header(metadata)?;
        let now_secs = self.now_unix_secs();
        let mut guard = self.auth.lock().await;
        guard.authorize_cluster_admin(auth_header, now_secs)
    }

    /// Authorizes an HTTP `Authorization` header (used by SSE `/v1/events` and health/gateway routes).
    pub async fn authorize_http_header(
        &self,
        auth_header: Option<&str>,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let now_secs = self.now_unix_secs();
        let mut guard = self.auth.lock().await;
        guard.authorize_header(auth_header, namespace, keyspace, required, now_secs)
    }
}

#[cfg(test)]
mod tests {
    use strata_node::security::OidcVerifierConfig;
    use tonic::metadata::MetadataValue;

    use super::*;

    #[test]
    fn oidc_constructor_forces_enabled_even_when_policy_mode_is_default() {
        let mut cfg = OidcVerifierConfig::new("https://idp.test", "stratadb");
        cfg.add_hs256_key("k1", b"secret-key-bytes-32-bytes-long!!".to_vec());
        let verifier = JwtVerifier::new(cfg).expect("verifier");
        let mut auth = ServerAuth::oidc(verifier, RbacPolicy::default());
        assert!(auth.is_enabled());
        assert_eq!(auth.mode(), AuthMode::Oidc);
        let err = auth
            .authorize_header(None, "default", None, AccessLevel::Read, 100)
            .expect_err("must fail closed without token");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn duplicate_authorization_metadata_fails_closed() {
        let mut meta = MetadataMap::new();
        meta.append("authorization", MetadataValue::from_static("Bearer a"));
        meta.append("authorization", MetadataValue::from_static("Bearer b"));
        let err = extract_authorization_header(&meta).expect_err("duplicate header must fail");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn consumer_internal_keyspace_requires_exact_three_segments() {
        assert!(is_consumer_internal_keyspace("orders.leases.cg1"));
        assert!(is_consumer_internal_keyspace("orders.deadletter.cg_1"));
        assert!(!is_consumer_internal_keyspace("orders.leases.cg1.index"));
        assert!(!is_consumer_internal_keyspace(".leases.cg1"));
        assert!(!is_consumer_internal_keyspace("orders.leases."));
        assert!(!is_consumer_internal_keyspace("orders"));
    }
}
