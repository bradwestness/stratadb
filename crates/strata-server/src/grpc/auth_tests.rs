use std::collections::{BTreeMap, BTreeSet};

use strata_node::security::{
    AccessLevel, AuthMode, JwtClaims, JwtVerifier, NamespaceAccess, OidcVerifierConfig, RbacPolicy,
    VerificationKey, sign_hs256_token,
};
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
fn duplicate_authorization_headers_fail_closed() {
    let mut meta = MetadataMap::new();
    meta.append("authorization", MetadataValue::from_static("Bearer one"));
    meta.append("authorization", MetadataValue::from_static("Bearer two"));
    let err = extract_authorization_header(&meta).expect_err("duplicate header must fail");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
}

#[test]
fn consumer_internal_keyspace_matcher_is_strict() {
    assert!(is_consumer_internal_keyspace("orders.leases.cg1"));
    assert!(is_consumer_internal_keyspace("orders.deadletter.cg_2"));
    assert!(!is_consumer_internal_keyspace("orders"));
    assert!(!is_consumer_internal_keyspace("orders.leases"));
    assert!(!is_consumer_internal_keyspace("orders.leases.cg1.extra"));
    assert!(!is_consumer_internal_keyspace("orders.other.cg1"));
}

#[test]
fn mtls_fails_closed_without_cert_ignores_auth_header_and_enforces_rbac() {
    let cert_sub = mtls_subject_from_der(b"dummy-der-cert-bytes");
    assert_eq!(cert_sub.len(), 5 + 64, "full SHA-256 hex fingerprint");
    assert!(cert_sub.starts_with("mtls:"));

    let mut namespaces = BTreeMap::new();
    namespaces.insert(
        "payments".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["payments.reader".to_owned()]),
            write: BTreeSet::new(),
            admin: BTreeSet::new(),
        },
    );
    let policy = RbacPolicy {
        mode: AuthMode::Mtls,
        namespaces,
        ..RbacPolicy::default()
    };
    let mut subject_roles = BTreeMap::new();
    subject_roles.insert(
        cert_sub.clone(),
        BTreeSet::from(["payments.reader".to_owned()]),
    );
    let mut auth = ServerAuth::mtls(policy).with_mtls_subject_roles(subject_roles);

    // 1. Missing verified peer cert fails closed even when Authorization header is sent.
    let no_cert = CallerCredentials {
        auth_header: Some("spoofed-admin@corp.io"),
        peer_cert_subject: None,
        peer_cert_chain: None,
    };
    let err = auth
        .authorize_credentials(no_cert, "payments", None, AccessLevel::Read, 100)
        .expect_err("must fail closed without verified peer cert");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    let admin_err = auth
        .authorize_cluster_admin(no_cert, 100)
        .expect_err("cluster admin must fail closed without peer cert");
    assert_eq!(admin_err.code(), tonic::Code::Unauthenticated);

    // 2. Spoofed Authorization header is ignored; identity.sub comes strictly from cert.
    let with_cert = CallerCredentials {
        auth_header: Some("spoofed-admin@corp.io"),
        peer_cert_subject: Some(&cert_sub),
        peer_cert_chain: None,
    };
    let caller = auth
        .authorize_credentials(with_cert, "payments", None, AccessLevel::Read, 100)
        .expect("payments read granted")
        .expect("verified caller");
    assert_eq!(caller.identity.sub, cert_sub);

    // 3. Namespace RBAC & cluster-admin isolation are enforced (not auto-granted admin).
    let write_err = auth
        .authorize_credentials(with_cert, "payments", None, AccessLevel::Write, 100)
        .expect_err("read-only cert must not write");
    assert_eq!(write_err.code(), tonic::Code::PermissionDenied);
    let cluster_err = auth
        .authorize_cluster_admin(with_cert, 100)
        .expect_err("non-admin cert must not be cluster admin");
    assert_eq!(cluster_err.code(), tonic::Code::PermissionDenied);
}

#[test]
fn replace_keys_ignores_empty_sets_and_preserves_static_keys() {
    let mut cfg = OidcVerifierConfig::new("https://idp.test", "stratadb");
    let static_secret = b"static-secret-key-32-bytes-long!".to_vec();
    let remote_secret = b"remote-secret-key-32-bytes-long!".to_vec();
    cfg.add_hs256_key("static-k1", static_secret.clone());
    let verifier = JwtVerifier::new(cfg).expect("verifier");
    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "default".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["reader".to_owned()]),
            ..NamespaceAccess::default()
        },
    );
    let mut auth = ServerAuth::oidc(verifier, policy);
    auth.static_keys.insert(
        "static-k1".to_owned(),
        VerificationKey::Hs256(static_secret.clone()),
    );

    let claims = JwtClaims {
        sub: "alice".to_owned(),
        iss: "https://idp.test".to_owned(),
        aud: strata_node::security::jwt::AudienceClaim::Single("stratadb".to_owned()),
        exp: 1000,
        roles: vec!["reader".to_owned()],
        ..JwtClaims::default()
    };
    let static_tok = format!(
        "Bearer {}",
        sign_hs256_token("static-k1", &static_secret, &claims).expect("sign")
    );
    let remote_tok = format!(
        "Bearer {}",
        sign_hs256_token("remote-k2", &remote_secret, &claims).expect("sign")
    );

    // Empty refresh MUST NOT wipe existing keys.
    auth.replace_keys(BTreeMap::new());
    auth.authorize_header(Some(&static_tok), "default", None, AccessLevel::Read, 500)
        .expect("static key still valid after empty refresh");

    // Non-empty remote refresh merges static + remote keys.
    let mut remote = BTreeMap::new();
    remote.insert(
        "remote-k2".to_owned(),
        VerificationKey::Hs256(remote_secret),
    );
    auth.replace_keys(remote);
    auth.authorize_header(Some(&static_tok), "default", None, AccessLevel::Read, 500)
        .expect("static key preserved after remote refresh");
    auth.authorize_header(Some(&remote_tok), "default", None, AccessLevel::Read, 500)
        .expect("remote key active after remote refresh");
}
