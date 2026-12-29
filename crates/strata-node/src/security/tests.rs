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

#[test]
fn local_static_kms_uses_distinct_per_dek_siv_masks_and_detects_tampering() {
    use super::KeyManagementService;

    let mut kms = LocalStaticKms::new();
    kms.insert_key("kek-v1", [0x42_u8; 32]);

    let dek_a = [0x11_u8; 32];
    let dek_b = [0x22_u8; 32];
    let wrapped_a = kms.wrap_dek("kek-v1", &dek_a).expect("wrap a");
    let wrapped_b = kms.wrap_dek("kek-v1", &dek_b).expect("wrap b");

    // Deterministic for identical inputs.
    assert_eq!(wrapped_a, kms.wrap_dek("kek-v1", &dek_a).expect("wrap a2"));
    assert_eq!(kms.unwrap_dek(&wrapped_a).expect("unwrap a"), dek_a);
    assert_eq!(kms.unwrap_dek(&wrapped_b).expect("unwrap b"), dek_b);

    // Distinct DEKs must NOT reuse the same XOR mask (no many-time pad):
    // ciphertext_a XOR ciphertext_b must differ from dek_a XOR dek_b.
    let ct_a = &wrapped_a.wrapped_key[16..48];
    let ct_b = &wrapped_b.wrapped_key[16..48];
    let ct_xor: Vec<u8> = ct_a.iter().zip(ct_b).map(|(x, y)| x ^ y).collect();
    let dek_xor: Vec<u8> = dek_a.iter().zip(&dek_b).map(|(x, y)| x ^ y).collect();
    assert_ne!(
        ct_xor, dek_xor,
        "distinct DEKs must not share a static XOR mask"
    );

    // Flipping any byte in SIV, ciphertext, or tag must fail unwrap.
    for offset in [0_usize, 16, 48, wrapped_a.wrapped_key.len() - 1] {
        let mut tampered = wrapped_a.clone();
        tampered.wrapped_key[offset] ^= 0x80;
        assert!(matches!(
            kms.unwrap_dek(&tampered),
            Err(SecurityError::Crypto(_))
        ));
    }
}

#[test]
fn jwks_verifies_rs256_es256_and_rejects_algorithm_confusion() {
    use ring::rand::SystemRandom;
    use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};

    // 1. RS256 JWKS verification + alg-confusion rejection.
    let rs_jwks = r#"{"keys":[{"kty":"RSA","use":"sig","alg":"RS256","kid":"rsa-1","n":"rLP9QvDuyhv1zb8YLbVPSbuW7wsmKHQ9KH_r0lMgJlsrpi8nUk3ezgpa4fT5VnY54C7oz06wtFRGiA7QhziNEL3xCIfViEjbbNvZEOHVJIBDhcu0tsC8gqeCWBbcCenP7zUav6wbw5QZsS0U3L9h7JzWnGRBruQs1GfKUQFY_uyPlBSq1B5BKKP7QQyVm0LOe9de1oq6R9uDlSmjbqt0f3nHIuaiG1ptqbDBs2pfEmukL0T4hr_C-JzH4MockAUlkM4lHMlMR8CvPElCHoJi9XUmhzr4jvxZSq8c2-MqJlbcR8_E-iBv8UB0CTJ3NLeeK_ZXpW_3Xuai4IszyJXe7w","e":"AQAB"}]}"#;
    let rs_jwt = "eyJhbGciOiJSUzI1NiIsImtpZCI6InJzYS0xIiwidHlwIjoiSldUIn0.eyJzdWIiOiJyc2EtYWxpY2UiLCJpc3MiOiJodHRwczovL2lkcC50ZXN0IiwiYXVkIjoic3RyYXRhZGIiLCJleHAiOjE3MDAwMDEwMDAsInJvbGVzIjpbIlN0cmF0YS5DbHVzdGVyLkFkbWluIl19.g0JJLnTVuQI8ZXYLg1TWu-WRZoOSazF68B4-xOJBMnKiAImpjd39yN20GIboQevTN2-CMEdPK4aOs_28YilVVd9Ayu12L-1kngOmzFjvLWsvJYMhXbjbScq43fYIA-epnJp_zhSqGowfN7i2Gi5Qg-H-DWKpCiTp4GfMwnIFRoiTx21wWgyEFJIsOcV7wnJApW9ySQ8Y7Qq_BcIFCg0YkpWNzbf2Zrejnicno2qrQWRyqh-ayTXAy4VpLcgs5JgS117Yx43VyOK1ox8JUeAxZ5KjQsCJT9TxSdfezjXwsob50TM_g0xDP8kKo3iFTWd9vSH3uSxdVROG4hAahsFRRg";

    let mut cfg = OidcVerifierConfig::new("https://idp.test", "stratadb");
    assert_eq!(cfg.add_jwks_json(rs_jwks).unwrap(), 1);
    let mut verifier = JwtVerifier::new(cfg).unwrap();
    let id = verifier
        .verify_bearer(&format!("Bearer {rs_jwt}"), 1_700_000_500)
        .expect("RS256 token verifies");
    assert_eq!(id.sub, "rsa-alice");

    // Alg-confusion: signing with HS256 referencing rsa-1 MUST be rejected.
    let forged = sign_hs256_token(
        "rsa-1",
        b"arbitrary",
        &JwtClaims {
            sub: "mallory".to_owned(),
            iss: "https://idp.test".to_owned(),
            aud: AudienceClaim::Single("stratadb".to_owned()),
            exp: 1_700_001_000,
            ..JwtClaims::default()
        },
    )
    .unwrap();
    assert!(matches!(
        verifier.verify_bearer(&format!("Bearer {forged}"), 1_700_000_500),
        Err(SecurityError::Unauthenticated(_))
    ));

    // Unknown kid returns SecurityError::UnknownKid so server triggers rate-limited JWKS refresh.
    let unknown = sign_hs256_token(
        "missing-kid",
        b"secret",
        &JwtClaims {
            sub: "bob".to_owned(),
            iss: "https://idp.test".to_owned(),
            aud: AudienceClaim::Single("stratadb".to_owned()),
            exp: 1_700_001_000,
            ..JwtClaims::default()
        },
    )
    .unwrap();
    assert_eq!(
        verifier.verify_bearer(&format!("Bearer {unknown}"), 1_700_000_500),
        Err(SecurityError::UnknownKid("missing-kid".to_owned()))
    );

    // 2. ES256 P-256 JWK verification.
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
    let kp =
        EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng).unwrap();
    let pub_bytes = kp.public_key().as_ref();
    assert_eq!(pub_bytes.len(), 65);
    assert_eq!(pub_bytes[0], 0x04);
    let x_b64 = super::b64url_encode(&pub_bytes[1..33]);
    let y_b64 = super::b64url_encode(&pub_bytes[33..65]);
    let ec_jwks = format!(
        r#"{{"keys":[{{"kty":"EC","crv":"P-256","use":"sig","alg":"ES256","kid":"ec-1","x":"{x_b64}","y":"{y_b64}"}}]}}"#
    );
    let mut ec_cfg = OidcVerifierConfig::new("https://idp.test", "stratadb");
    assert_eq!(ec_cfg.add_jwks_json(&ec_jwks).unwrap(), 1);
    let mut ec_verifier = JwtVerifier::new(ec_cfg).unwrap();

    let hdr = super::b64url_encode(br#"{"alg":"ES256","kid":"ec-1","typ":"JWT"}"#);
    let pay = super::b64url_encode(
        br#"{"sub":"ec-bob","iss":"https://idp.test","aud":"stratadb","exp":1700001000}"#,
    );
    let si = format!("{hdr}.{pay}");
    let sig = kp.sign(&rng, si.as_bytes()).unwrap();
    let ec_jwt = format!("{si}.{}", super::b64url_encode(sig.as_ref()));
    let ec_id = ec_verifier
        .verify_bearer(&format!("Bearer {ec_jwt}"), 1_700_000_500)
        .expect("ES256 token verifies");
    assert_eq!(ec_id.sub, "ec-bob");
}
