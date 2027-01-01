//! Static ECDSA P-256 test CA, server (`DNS:localhost`, `IP:127.0.0.1`), and client mTLS
//! certificate fixtures valid through 2095 (zero external tooling required in CI).

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair};
use strata_node::security::b64url_encode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tonic::metadata::MetadataValue;

pub(crate) fn generate_ec_key(kid: &str) -> (EcdsaKeyPair, serde_json::Value) {
    let rng = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).expect("ec");
    let kp = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng)
        .expect("kp");
    let pub_bytes = kp.public_key().as_ref();
    let jwk = serde_json::json!({
        "kty": "EC",
        "crv": "P-256",
        "use": "sig",
        "alg": "ES256",
        "kid": kid,
        "x": b64url_encode(&pub_bytes[1..33]),
        "y": b64url_encode(&pub_bytes[33..65]),
    });
    (kp, jwk)
}

pub(crate) fn sign_es256(
    kp: &EcdsaKeyPair,
    kid: &str,
    sub: &str,
    client_id: &str,
    roles: &[&str],
) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let rng = SystemRandom::new();
    let hdr = b64url_encode(
        serde_json::to_vec(&serde_json::json!({"alg": "ES256", "kid": kid, "typ": "JWT"}))
            .expect("hdr")
            .as_slice(),
    );
    let pay = b64url_encode(
        serde_json::to_vec(&serde_json::json!({
            "sub": sub,
            "client_id": client_id,
            "iss": "https://idp.live.test",
            "aud": "stratadb",
            "exp": now + 600,
            "roles": roles,
        }))
        .expect("pay")
        .as_slice(),
    );
    let si = format!("{hdr}.{pay}");
    let sig = kp.sign(&rng, si.as_bytes()).expect("sign");
    format!("{si}.{}", b64url_encode(sig.as_ref()))
}

pub(crate) fn with_bearer<T>(msg: T, token: &str) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    let val = MetadataValue::try_from(format!("Bearer {token}")).expect("meta");
    req.metadata_mut().insert("authorization", val);
    req
}

pub(crate) async fn start_jwks_http_server(body: Arc<RwLock<String>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind jwks");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let payload = body.read().expect("lock").clone();
            tokio::spawn(async move {
                let mut buf = [0_u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                    payload.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}/jwks.json")
}

pub(crate) const TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBeDCCAR6gAwIBAgIUZ1hF+JJKDjHMi1V/tZr2TlKhLggwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOc3RyYXRhLXRlc3QtY2EwIBcNMjYxMjI5MDIzODM1WhgPMjA5
NTA2MTAwMjM4MzVaMBkxFzAVBgNVBAMMDnN0cmF0YS10ZXN0LWNhMFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEwaUsGSu9VGx3NEIPAsRJLLuWcByVO4iz/Y+HAfEO
A6eWBFTsG5PFmaPSnKQia3X2+7GocPbHsg1BK/ke4udn7aNCMEAwHQYDVR0OBBYE
FK3wOSPfGHXRhpvPTAOetzwxk7T6MA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/
BAQDAgEGMAoGCCqGSM49BAMCA0gAMEUCIAb8V6rcpcQQeMQPZ3yYsilnfeoQZFi0
7VQO5EXfdqpgAiEAh9FKen6n1OFiOM4Tiv9+gohBNxFLWOjixqWWVhr/TtE=
-----END CERTIFICATE-----";

pub(crate) const TEST_SERVER_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBhjCCASygAwIBAgIUD8vyV+J/gVy5+u/OlChTHA/vVRAwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOc3RyYXRhLXRlc3QtY2EwIBcNMjYxMjI5MDIzODM1WhgPMjA5
NTA2MTAwMjM4MzVaMBQxEjAQBgNVBAMMCWxvY2FsaG9zdDBZMBMGByqGSM49AgEG
CCqGSM49AwEHA0IABPqcTND8plrbp/yO/RYBna/eKJg85sJiOj9ugIHhtYLPv1nG
DsI50wuv16kmws5f9COHvG+SLJMs1HCzh0XkJcqjVTBTMBoGA1UdEQQTMBGCCWxv
Y2FsaG9zdIcEfwAAATAJBgNVHRMEAjAAMAsGA1UdDwQEAwIHgDAdBgNVHSUEFjAU
BggrBgEFBQcDAQYIKwYBBQUHAwIwCgYIKoZIzj0EAwIDSAAwRQIhAIuHnpjOsv1k
yG47S2ry196BR/YDSFYrxTTokQBWZcFHAiAuCSjVBbTUc62u+JKbbJt8+YWx/z6y
wVN/UwYMPAZawg==
-----END CERTIFICATE-----";

pub(crate) const TEST_SERVER_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgeSTcvN8n9SWNc0hH
T0nQBHJE6IwY8iaewX8jw2t8h+ChRANCAAT6nEzQ/KZa26f8jv0WAZ2v3iiYPObC
Yjo/boCB4bWCz79Zxg7COdMLr9epJsLOX/Qjh7xvkiyTLNRws4dF5CXK
-----END PRIVATE KEY-----";

pub(crate) const TEST_CLIENT_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBjjCCATWgAwIBAgIUD8vyV+J/gVy5+u/OlChTHA/vVREwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOc3RyYXRhLXRlc3QtY2EwIBcNMjYxMjI5MDIzODM1WhgPMjA5
NTA2MTAwMjM4MzVaMB0xGzAZBgNVBAMMEnN0cmF0YS10ZXN0LWNsaWVudDBZMBMG
ByqGSM49AgEGCCqGSM49AwEHA0IABNRXLZFq2rpc/hxHhNrAWRsGU5FvPwO68mME
BHmyBlQyrz/LvqiClbYPjypeTFfNKcVPCxP8pUw8zKUg2a+WzHGjVTBTMBoGA1Ud
EQQTMBGCCWxvY2FsaG9zdIcEfwAAATAJBgNVHRMEAjAAMAsGA1UdDwQEAwIHgDAd
BgNVHSUEFjAUBggrBgEFBQcDAQYIKwYBBQUHAwIwCgYIKoZIzj0EAwIDRwAwRAIg
LqGwegFgACSPJPXjdH29eGXOLQiWeTvvFeCSidIg7WQCIA5um2qu09fCuozM7UEh
LP8bCEnm7o58LeIm16GEQzKf
-----END CERTIFICATE-----";

pub(crate) const TEST_CLIENT_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgLeGOO8qcPPtr4BVa
RbXCIR7g4/XEiMLIxUUYxA1PDumhRANCAATUVy2Ratq6XP4cR4TawFkbBlORbz8D
uvJjBAR5sgZUMq8/y76ogpW2D48qXkxXzSnFTwsT/KVMPMylINmvlsxx
-----END PRIVATE KEY-----";

pub(crate) const TEST_PEER_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBbzCCARWgAwIBAgIBATAKBggqhkjOPQQDAjAeMRwwGgYDVQQDDBNzdHJhdGEt
dGVzdC1wZWVyLWNhMCAXDTIwMDEwMTAwMDAwMFoYDzIwOTUwNjEwMDAwMDAwWjAe
MRwwGgYDVQQDDBNzdHJhdGEtdGVzdC1wZWVyLWNhMFkwEwYHKoZIzj0CAQYIKoZI
zj0DAQcDQgAEfhsyQxUmfU1CJDwZtnjVX3GB7umFWQm4/Ox8Wn9k+gAY30cLZ22E
pdujLtgH+zikn+19ccubOmaSiLL1PvqjO6NCMEAwHQYDVR0OBBYEFHrVtAMVdeot
X9LysVZPra+QFvYcMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMAoG
CCqGSM49BAMCA0gAMEUCIQC+iU19ofVVPcZTtLeby7w8Rqxrt2Qty2hv/b+Pjyty
iwIgTAQHt1sCYSk9xPTrh2/PjVrSO+PEoqR+F3Bib+egAuA=
-----END CERTIFICATE-----";

pub(crate) const TEST_PEER_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBfzCCASWgAwIBAgIBAjAKBggqhkjOPQQDAjAeMRwwGgYDVQQDDBNzdHJhdGEt
dGVzdC1wZWVyLWNhMCAXDTIwMDEwMTAwMDAwMFoYDzIwOTUwNjEwMDAwMDAwWjAb
MRkwFwYDVQQDDBBzdHJhdGEtdGVzdC1wZWVyMFkwEwYHKoZIzj0CAQYIKoZIzj0D
AQcDQgAEfniua6xue6ULGrgsDlaAje5gYz3mFszPNLQe9dT/VSyGwb94TSlsH66m
9sdWA+U+DxzpSs2m0bB8ngAvPcS3BqNVMFMwGgYDVR0RBBMwEYIJbG9jYWxob3N0
hwR/AAABMAkGA1UdEwQCMAAwCwYDVR0PBAQDAgeAMB0GA1UdJQQWMBQGCCsGAQUF
BwMBBggrBgEFBQcDAjAKBggqhkjOPQQDAgNIADBFAiAWkODSAjaWhZ4zNR+ZVtZR
83yZbRjakv5IasZwAXhYXwIhAJNzZKens6lj9SA7953ejn16hNL4rMlBEIbjY52J
6r9D
-----END CERTIFICATE-----";

pub(crate) const TEST_PEER_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgxBHMFjFQypmMwyHQ
+vFLa4j2UoMdsAJrNn+ril/CiyuhRANCAAR+eK5rrG57pQsauCwOVoCN7mBjPeYW
zM80tB711P9VLIbBv3hNKWwfrqb2x1YD5T4PHOlKzabRsHyeAC89xLcG
-----END PRIVATE KEY-----";

pub(crate) struct TlsPaths {
    pub(crate) ca: PathBuf,
    pub(crate) srv_crt: PathBuf,
    pub(crate) srv_key: PathBuf,
    pub(crate) cli_crt: PathBuf,
    pub(crate) cli_key: PathBuf,
    pub(crate) peer_ca: PathBuf,
    pub(crate) peer_crt: PathBuf,
    pub(crate) peer_key: PathBuf,
}

pub(crate) fn write_tls_fixtures(dir: &Path) -> TlsPaths {
    let paths = TlsPaths {
        ca: dir.join("ca.crt"),
        srv_crt: dir.join("server.crt"),
        srv_key: dir.join("server.key"),
        cli_crt: dir.join("client.crt"),
        cli_key: dir.join("client.key"),
        peer_ca: dir.join("peer-ca.crt"),
        peer_crt: dir.join("peer.crt"),
        peer_key: dir.join("peer.key"),
    };
    std::fs::write(&paths.ca, TEST_CA_PEM).expect("ca");
    std::fs::write(&paths.srv_crt, TEST_SERVER_CERT_PEM).expect("srv crt");
    std::fs::write(&paths.srv_key, TEST_SERVER_KEY_PEM).expect("srv key");
    std::fs::write(&paths.cli_crt, TEST_CLIENT_CERT_PEM).expect("cli crt");
    std::fs::write(&paths.cli_key, TEST_CLIENT_KEY_PEM).expect("cli key");
    std::fs::write(&paths.peer_ca, TEST_PEER_CA_PEM).expect("peer ca");
    std::fs::write(&paths.peer_crt, TEST_PEER_CERT_PEM).expect("peer crt");
    std::fs::write(&paths.peer_key, TEST_PEER_KEY_PEM).expect("peer key");
    paths
}
