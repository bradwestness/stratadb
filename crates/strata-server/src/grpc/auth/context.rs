//! Async `ServerContext` authorization hooks for gRPC data/admin/feed RPCs, peer replication
//! mTLS enforcement, HTTP/SSE gateway requests, and single-flight unknown-`kid` JWKS retry.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use strata_node::security::{AccessLevel, SecurityError, VerificationKey};
use strata_substrate::{Clock, Env};
use tonic::metadata::MetadataMap;
use tonic::{Request, Status};

use crate::grpc::{
    ServerContext, map_security_error, permission_denied_status, unauthenticated_status,
};
use crate::observability::AuthDenyReason;

use super::{
    CallerCredentials, GrpcPeerInfo, ServerAuth, VerifiedCaller, extract_authorization_header,
    extract_grpc_peer_info,
};

impl ServerContext {
    /// Replaces the live [`ServerAuth`] policy/verifier on this server context.
    pub async fn set_auth(&self, auth: ServerAuth) {
        let enabled = auth.is_enabled();
        *self.auth.lock().await = auth;
        self.auth_enabled.store(enabled, Ordering::Release);
        crate::grpc::admin_service::access_ops::load_persisted_namespace_accesses(self).await;
    }

    /// Replaces the active remote JWKS verification keys on the mounted
    /// [`strata_node::security::JwtVerifier`].
    pub async fn replace_jwt_keys(&self, keys: BTreeMap<String, VerificationKey>) {
        self.auth.lock().await.replace_keys(keys);
    }

    /// Returns whether authentication is enabled on this server context without blocking.
    #[must_use]
    pub fn is_auth_enabled_fast(&self) -> bool {
        self.auth_enabled.load(Ordering::Acquire)
    }

    /// Returns whether authentication is enabled on this server context.
    pub async fn is_auth_enabled(&self) -> bool {
        self.auth.lock().await.is_enabled()
    }

    /// Returns the server's current wall-clock Unix timestamp in seconds.
    #[must_use]
    pub fn now_unix_secs(&self) -> u64 {
        self.env.clock().wall().0 / 1_000_000
    }

    /// Authorizes an inbound `PeerReplication` gRPC RPC against `peer_tls` mTLS client
    /// certificates when peer mTLS is enabled, or cluster-admin auth when client auth is enabled
    /// on a shared listener without peer mTLS.
    pub async fn authorize_peer_grpc<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let (peer_verifier, auth_enabled) = {
            let guard = self.auth.lock().await;
            (guard.peer_cert_verifier(), guard.is_enabled())
        };
        if let Some(verifier) = peer_verifier {
            let Some(certs) = request.peer_certs() else {
                self.metrics.record_auth_denied(AuthDenyReason::PeerMtls);
                return Err(unauthenticated_status(
                    "PeerReplication requires a verified peer mTLS client certificate",
                ));
            };
            let chain: Vec<Vec<u8>> = certs.iter().map(|c| c.as_ref().to_vec()).collect();
            verifier
                .verify_chain(&chain, self.now_unix_secs())
                .map_err(|e| {
                    self.metrics.record_auth_denied(AuthDenyReason::PeerMtls);
                    map_security_error(&e)
                })?;
            return Ok(());
        }
        if auth_enabled {
            let peer = extract_grpc_peer_info(request);
            let _ = self
                .authorize_grpc_cluster_admin(request.metadata(), &peer)
                .await?;
        }
        Ok(())
    }

    /// Authorizes a gRPC request's metadata and transport peer cert for `required` access.
    pub async fn authorize_grpc(
        &self,
        metadata: &MetadataMap,
        peer: &GrpcPeerInfo,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let auth_header = extract_authorization_header(metadata)?;
        self.authorize_with_jwks_retry(peer.as_creds(auth_header), namespace, keyspace, required)
            .await
    }

    /// Authorizes a gRPC request as a cluster super-admin (`Strata.Cluster.Admin`).
    pub async fn authorize_grpc_cluster_admin(
        &self,
        metadata: &MetadataMap,
        peer: &GrpcPeerInfo,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let auth_header = extract_authorization_header(metadata)?;
        let creds = peer.as_creds(auth_header);
        let now_secs = self.now_unix_secs();
        let (first, refresher) = {
            let mut guard = self.auth.lock().await;
            let res = guard.authorize_cluster_admin_inner(creds, now_secs);
            (res, guard.jwks_refresher())
        };
        match first {
            Ok(caller) => Ok(caller),
            Err(SecurityError::UnknownKid(ref kid)) => {
                if let Some(ref r) = refresher {
                    let _ = r.refresh_on_unknown_kid(self, kid).await;
                    let mut guard = self.auth.lock().await;
                    let res = guard.authorize_cluster_admin(creds, self.now_unix_secs());
                    if let Err(ref status) = res {
                        record_auth_status_denial(self, status);
                    }
                    return res;
                }
                self.metrics.record_auth_denied(AuthDenyReason::UnknownKid);
                Err(unauthenticated_status("unknown JWT kid"))
            }
            Err(SecurityError::PermissionDenied { .. }) => {
                self.metrics
                    .record_auth_denied(AuthDenyReason::PermissionDenied);
                Err(permission_denied_status("*", AccessLevel::Admin))
            }
            Err(err) => {
                self.metrics
                    .record_auth_denied(AuthDenyReason::Unauthenticated);
                Err(map_security_error(&err))
            }
        }
    }

    /// Authorizes an HTTP request as a cluster super-admin (`Strata.Cluster.Admin`).
    pub async fn authorize_http_cluster_admin(
        &self,
        auth_header: Option<&str>,
        peer_cert_subject: Option<&str>,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let creds = CallerCredentials {
            auth_header,
            peer_cert_subject,
            peer_cert_chain: None,
        };
        let now_secs = self.now_unix_secs();
        let (first, refresher) = {
            let mut guard = self.auth.lock().await;
            let res = guard.authorize_cluster_admin_inner(creds, now_secs);
            (res, guard.jwks_refresher())
        };
        match first {
            Ok(caller) => Ok(caller),
            Err(SecurityError::UnknownKid(ref kid)) => {
                if let Some(ref r) = refresher {
                    let _ = r.refresh_on_unknown_kid(self, kid).await;
                    let mut guard = self.auth.lock().await;
                    let res = guard.authorize_cluster_admin(creds, self.now_unix_secs());
                    if let Err(ref status) = res {
                        record_auth_status_denial(self, status);
                    }
                    return res;
                }
                self.metrics.record_auth_denied(AuthDenyReason::UnknownKid);
                Err(unauthenticated_status("unknown JWT kid"))
            }
            Err(SecurityError::PermissionDenied { .. }) => {
                self.metrics
                    .record_auth_denied(AuthDenyReason::PermissionDenied);
                Err(permission_denied_status("*", AccessLevel::Admin))
            }
            Err(err) => {
                self.metrics
                    .record_auth_denied(AuthDenyReason::Unauthenticated);
                Err(map_security_error(&err))
            }
        }
    }

    /// Checks whether an already-verified caller has `required` access to each `(namespace, keyspace)`
    /// pair in a single auth-lock acquisition (preventing per-schema JWT verification amplification).
    pub async fn check_verified_caller_access(
        &self,
        caller: &VerifiedCaller,
        targets: &[(String, Option<String>)],
        required: AccessLevel,
    ) -> Vec<bool> {
        let guard = self.auth.lock().await;
        targets
            .iter()
            .map(|(ns, _ks)| {
                guard
                    .policy
                    .authorize(Some(&caller.identity), ns, required)
                    .is_ok()
            })
            .collect()
    }

    /// Authorizes an HTTP request with separate `Authorization` header and TLS peer cert subject.
    pub async fn authorize_http_header(
        &self,
        auth_header: Option<&str>,
        peer_cert_subject: Option<&str>,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let creds = CallerCredentials {
            auth_header,
            peer_cert_subject,
            peer_cert_chain: None,
        };
        self.authorize_with_jwks_retry(creds, namespace, keyspace, required)
            .await
    }

    /// Verifies caller authentication for HTTP endpoints that require a valid authenticated
    /// principal (with JWKS unknown-`kid` refresh retry) without scoping to a single namespace.
    pub async fn verify_http_caller(
        &self,
        auth_header: Option<&str>,
        peer_cert_subject: Option<&str>,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let creds = CallerCredentials {
            auth_header,
            peer_cert_subject,
            peer_cert_chain: None,
        };
        let now_secs = self.now_unix_secs();
        let (first, refresher) = {
            let mut guard = self.auth.lock().await;
            let res = guard.verify_caller_only_inner(creds, now_secs);
            (res, guard.jwks_refresher())
        };
        match first {
            Ok(caller) => Ok(caller),
            Err(SecurityError::UnknownKid(ref kid)) => {
                if let Some(ref r) = refresher {
                    let _ = r.refresh_on_unknown_kid(self, kid).await;
                    let mut guard = self.auth.lock().await;
                    let res = guard.verify_caller(creds, self.now_unix_secs());
                    if let Err(ref status) = res {
                        record_auth_status_denial(self, status);
                    }
                    return res;
                }
                self.metrics.record_auth_denied(AuthDenyReason::UnknownKid);
                Err(unauthenticated_status("unknown JWT kid"))
            }
            Err(err) => {
                self.metrics
                    .record_auth_denied(AuthDenyReason::Unauthenticated);
                Err(map_security_error(&err))
            }
        }
    }

    async fn authorize_with_jwks_retry(
        &self,
        creds: CallerCredentials<'_>,
        namespace: &str,
        keyspace: Option<&str>,
        required: AccessLevel,
    ) -> Result<Option<VerifiedCaller>, Status> {
        let now_secs = self.now_unix_secs();
        let (first, refresher) = {
            let mut guard = self.auth.lock().await;
            let res =
                guard.authorize_credentials_inner(creds, namespace, keyspace, required, now_secs);
            (res, guard.jwks_refresher())
        };
        match first {
            Ok(caller) => Ok(caller),
            Err(SecurityError::UnknownKid(ref kid)) => {
                if let Some(ref r) = refresher {
                    let _ = r.refresh_on_unknown_kid(self, kid).await;
                    let mut guard = self.auth.lock().await;
                    let res = guard.authorize_credentials(
                        creds,
                        namespace,
                        keyspace,
                        required,
                        self.now_unix_secs(),
                    );
                    if let Err(ref status) = res {
                        record_auth_status_denial(self, status);
                    }
                    return res;
                }
                self.metrics.record_auth_denied(AuthDenyReason::UnknownKid);
                Err(unauthenticated_status("unknown JWT kid"))
            }
            Err(err) => {
                let reason = match err {
                    SecurityError::PermissionDenied { .. } => AuthDenyReason::PermissionDenied,
                    _ => AuthDenyReason::Unauthenticated,
                };
                self.metrics.record_auth_denied(reason);
                Err(map_security_error(&err))
            }
        }
    }
}

fn record_auth_status_denial(ctx: &ServerContext, status: &Status) {
    let reason = match status.code() {
        tonic::Code::PermissionDenied => AuthDenyReason::PermissionDenied,
        _ => AuthDenyReason::Unauthenticated,
    };
    ctx.metrics.record_auth_denied(reason);
}
