//! Unit tests for namespace RBAC, anti-self-lockout, deterministic OIDC/JWT verification,
//! and KMS-agnostic envelope encryption.

use std::collections::BTreeSet;

use super::jwt::AudienceClaim;
use super::{
    AccessLevel, AuthMode, CallerIdentity, DEFAULT_CLUSTER_ADMIN_ROLE, EnvelopeCipher, JwtClaims,
    JwtVerifier, LocalStaticKms, NamespaceAccess, OidcVerifierConfig, RbacPolicy, SecurityError,
    sign_hs256_token,
};

fn identity(sub: &str, roles: &[&str], scopes: &[&str]) -> CallerIdentity {
    CallerIdentity {
        sub: sub.to_owned(),
        client_id: Some("svc-orders".to_owned()),
        roles: roles.iter().map(|s| (*s).to_owned()).collect(),
        scopes: scopes.iter().map(|s| (*s).to_owned()).collect(),
    }
}

#[test]
fn rbac_enforces_hierarchy_fail_closed_namespaces_and_anti_self_lockout() {
    let mut policy = RbacPolicy {
        mode: AuthMode::Oidc,
        ..RbacPolicy::default()
    };
    policy.namespaces.insert(
        "payments".to_owned(),
        NamespaceAccess {
            read: BTreeSet::from(["Payments.Reader".to_owned()]),
            write: BTreeSet::from(["Payments.Writer".to_owned()]),
            admin: BTreeSet::from(["Payments.Admin".to_owned()]),
        },
    );

    // Missing caller fails with Unauthenticated.
    assert!(matches!(
        policy.authorize(None, "payments", AccessLevel::Read),
        Err(SecurityError::Unauthenticated(_))
    ));

    let reader = identity("u-read", &["Payments.Reader"], &[]);
    assert!(
        policy
            .authorize(Some(&reader), "payments", AccessLevel::Read)
            .is_ok()
    );
    assert_eq!(
        policy.authorize(Some(&reader), "payments", AccessLevel::Write),
        Err(SecurityError::PermissionDenied {
            namespace: "payments".to_owned(),
            required: AccessLevel::Write,
        })
    );

    let writer = identity("u-write", &[], &["Payments.Writer"]);
    assert!(
        policy
            .authorize(Some(&writer), "payments", AccessLevel::Read)
            .is_ok()
    );
    assert!(
        policy
            .authorize(Some(&writer), "payments", AccessLevel::Write)
            .is_ok()
    );
    assert!(matches!(
        policy.authorize(Some(&writer), "payments", AccessLevel::Admin),
        Err(SecurityError::PermissionDenied { .. })
    ));

    let ns_admin = identity("u-admin", &["Payments.Admin"], &[]);
    assert!(
        policy
            .authorize(Some(&ns_admin), "payments", AccessLevel::Admin)
            .is_ok()
    );
    // Unconfigured namespace fails closed for non-cluster-admins.
    assert!(matches!(
        policy.authorize(Some(&ns_admin), "unconfigured", AccessLevel::Read),
        Err(SecurityError::PermissionDenied { .. })
    ));

    // Anti-self-lockout blocks ns_admin from removing their own admin grant.
    let lockout_access = NamespaceAccess {
        admin: BTreeSet::from(["Other.Admin".to_owned()]),
        ..NamespaceAccess::default()
    };
    assert_eq!(
        policy.check_no_self_lockout(&ns_admin, "payments", &lockout_access),
        Err(SecurityError::SelfLockout {
            namespace: "payments".to_owned(),
        })
    );

    // Cluster admin bypasses namespace restrictions and self-lockout.
    let cluster_admin = identity("u-root", &[DEFAULT_CLUSTER_ADMIN_ROLE], &[]);
    assert!(
        policy
            .authorize(Some(&cluster_admin), "unconfigured", AccessLevel::Admin)
            .is_ok()
    );
    assert!(
        policy
            .check_no_self_lockout(&cluster_admin, "payments", &lockout_access)
            .is_ok()
    );
}

#[test]
fn jwt_verifier_checks_signature_claims_clock_skew_and_cache() {
    let mut cfg = OidcVerifierConfig::new("https://idp.example.com", "stratadb-api");
    cfg.add_hs256_key("k1", b"super-secret-signing-key-32bytes".to_vec());
    let mut verifier = JwtVerifier::new(cfg).unwrap();

    let claims = JwtClaims {
        sub: "alice@example.com".to_owned(),
        iss: "https://idp.example.com".to_owned(),
        aud: AudienceClaim::Many(vec!["stratadb-api".to_owned(), "other".to_owned()]),
        exp: 2_000,
        nbf: Some(1_000),
        azp: Some("client-web".to_owned()),
        client_id: None,
        roles: vec!["Payments.Writer".to_owned()],
        scope: Some("strata.read strata.write".to_owned()),
        scp: None,
    };
    let token = sign_hs256_token("k1", b"super-secret-signing-key-32bytes", &claims).unwrap();
    let header = format!("Bearer {token}");

    let id = verifier.verify_bearer(&header, 1_500).unwrap();
    assert_eq!(id.sub, "alice@example.com");
    assert_eq!(id.client_id.as_deref(), Some("client-web"));
    assert!(id.roles.contains("Payments.Writer"));
    assert!(id.scopes.contains("strata.write"));
    assert_eq!(verifier.cache_len(), 1);

    // Within 300s clock skew after exp (2000 + 250 = 2250) still succeeds via cache.
    assert!(verifier.verify_bearer(&header, 2_250).is_ok());
    // Past exp + 300s skew (2301) evicts cache and rejects as expired.
    assert!(matches!(
        verifier.verify_bearer(&header, 2_301),
        Err(SecurityError::Unauthenticated(_))
    ));
    assert_eq!(verifier.cache_len(), 0);

    // Tampered token signature is rejected.
    let mut tampered = token;
    tampered.push('x');
    assert!(matches!(
        verifier.verify_bearer(&format!("Bearer {tampered}"), 1_500),
        Err(SecurityError::Unauthenticated(_))
    ));
}

#[test]
fn envelope_cipher_round_trips_rotates_keks_and_detects_tampering() {
    let mut kms = LocalStaticKms::new();
    kms.insert_key("kek-v1", [0x11_u8; 32]);
    kms.insert_key("kek-v2", [0x22_u8; 32]);
    let cipher = EnvelopeCipher::new(kms);

    let dek = [0xAB_u8; 32];
    let nonce = [0x01_u8; 12];
    let aad = b"gen-1/partitions/p1/sst/0001.sst";
    let plaintext = b"deterministic encrypted SST payload bytes";

    let sealed_v1 = cipher
        .encrypt("kek-v1", &dek, &nonce, aad, plaintext)
        .unwrap();
    let sealed_v2 = cipher
        .encrypt("kek-v2", &dek, &nonce, aad, plaintext)
        .unwrap();
    assert_ne!(sealed_v1, sealed_v2);

    let (kid1, dec1) = cipher.decrypt(aad, &sealed_v1).unwrap();
    assert_eq!(kid1, "kek-v1");
    assert_eq!(dec1.as_ref(), plaintext);

    let (kid2, dec2) = cipher.decrypt(aad, &sealed_v2).unwrap();
    assert_eq!(kid2, "kek-v2");
    assert_eq!(dec2.as_ref(), plaintext);

    // Wrong AAD (path substitution attack) fails authentication.
    assert!(matches!(
        cipher.decrypt(b"gen-1/partitions/p2/sst/0001.sst", &sealed_v1),
        Err(SecurityError::Crypto(_))
    ));

    // Bit-flip in ciphertext fails authentication.
    let mut flipped = sealed_v1.to_vec();
    let idx = flipped.len() - 40;
    flipped[idx] ^= 0x01;
    assert!(matches!(
        cipher.decrypt(aad, &flipped),
        Err(SecurityError::Crypto(_))
    ));

    // Unknown KEK fails cleanly.
    assert!(matches!(
        cipher.encrypt("kek-missing", &dek, &nonce, aad, plaintext),
        Err(SecurityError::UnknownKeyId(_))
    ));
}
