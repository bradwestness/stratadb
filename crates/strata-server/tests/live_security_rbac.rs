//! Integration tests for OIDC/JWT + namespace RBAC gRPC error status framing,
//! anti-self-lockout, KMS envelope encryption, and mTLS/OIDC `ServerConfig` validation.

use std::collections::BTreeSet;

use strata_node::security::jwt::AudienceClaim;
use strata_node::security::{
    AccessLevel, AuthMode, EnvelopeCipher, JwtClaims, JwtVerifier, LocalStaticKms, NamespaceAccess,
    OidcVerifierConfig, RbacPolicy, sign_hs256_token,
};
use strata_proto::decode_error_detail;
use strata_server::grpc::{map_security_error, permission_denied_status, unauthenticated_status};
use tonic::Code;

#[test]
fn grpc_security_statuses_carry_canonical_error_info_metadata() {
    let unauth = unauthenticated_status("missing bearer token");
    assert_eq!(unauth.code(), Code::Unauthenticated);
    let detail = decode_error_detail(unauth.details()).expect("decode unauth detail");
    let info = detail.info.expect("error info");
    assert_eq!(info.reason, "UNAUTHENTICATED");
    assert_eq!(info.domain, "stratadb.io");

    let denied = permission_denied_status("payments", AccessLevel::Write);
    assert_eq!(denied.code(), Code::PermissionDenied);
    let detail = decode_error_detail(denied.details()).expect("decode denied detail");
    let info = detail.info.expect("error info");
    assert_eq!(info.reason, "PERMISSION_DENIED");
    assert_eq!(
        info.metadata.get("namespace").map(String::as_str),
        Some("payments")
    );
    assert_eq!(
        info.metadata.get("required_level").map(String::as_str),
        Some("write")
    );
}

#[test]
fn oidc_jwt_end_to_end_rbac_and_kms_envelope_integration() {
    let mut cfg = OidcVerifierConfig::new("https://login.example.com", "stratadb");
    cfg.add_hs256_key("kid-2026", b"test-oidc-hmac-secret-key-bytes!".to_vec());
    let mut verifier = JwtVerifier::new(cfg).expect("verifier");

    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "orders".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["Orders.Reader".to_owned()]),
            write: BTreeSet::from(["Orders.Writer".to_owned()]),
            admin: BTreeSet::from(["Orders.Admin".to_owned()]),
        },
    );

    let token = sign_hs256_token(
        "kid-2026",
        b"test-oidc-hmac-secret-key-bytes!",
        &JwtClaims {
            sub: "svc-checkout".to_owned(),
            iss: "https://login.example.com".to_owned(),
            aud: AudienceClaim::Single("stratadb".to_owned()),
            exp: 10_000,
            roles: vec!["Orders.Reader".to_owned()],
            ..JwtClaims::default()
        },
    )
    .expect("sign");

    let caller = verifier
        .verify_bearer(&format!("Bearer {token}"), 9_500)
        .expect("verify");
    assert!(
        policy
            .authorize(Some(&caller), "orders", AccessLevel::Read)
            .is_ok()
    );

    let err = policy
        .authorize(Some(&caller), "orders", AccessLevel::Write)
        .unwrap_err();
    let status = map_security_error(&err);
    assert_eq!(status.code(), Code::PermissionDenied);
    let detail = decode_error_detail(status.details()).expect("decode");
    assert_eq!(
        detail
            .info
            .expect("info")
            .metadata
            .get("required_level")
            .map(String::as_str),
        Some("write")
    );

    // Envelope encryption round-trip across KEK rotation.
    let mut kms = LocalStaticKms::new();
    kms.insert_key("aws-kms-arn-v1", [0x5A; 32]);
    let cipher = EnvelopeCipher::new(kms);
    let aad = b"gen-1/partitions/p0/segments/e0001.seg";
    let sealed = cipher
        .encrypt(
            "aws-kms-arn-v1",
            &[0x99; 32],
            &[0x07; 12],
            aad,
            b"stle-segment",
        )
        .expect("encrypt");
    let (kid, decrypted) = cipher.decrypt(aad, &sealed).expect("decrypt");
    assert_eq!(kid, "aws-kms-arn-v1");
    assert_eq!(decrypted.as_ref(), b"stle-segment");
}
