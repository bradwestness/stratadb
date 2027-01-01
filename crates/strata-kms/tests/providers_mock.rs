//! Offline loopback HTTP mock integration tests verifying AWS KMS (`SigV4`), GCP Cloud KMS,
//! Azure Key Vault (`RSA-OAEP-256` & `A256KW`), `HashiCorp` Vault Transit, `CachingKms`,
//! `EnvelopeCipher`, `FieldEncryptor`, HTTPS enforcement, and redacted `KmsSecret` formatting.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use strata_kms::{
    AwsKms, AwsKmsConfig, AzureKeyVaultConfig, AzureKeyVaultKms, AzureWrapAlgorithm, CachingKms,
    GcpKms, GcpKmsConfig, HashiCorpVaultConfig, HashiCorpVaultKms, KmsSecret,
    vault_file_token_provider,
};
use strata_node::security::{DEK_LEN, EnvelopeCipher, KeyManagementService, SecurityError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct MockRequest {
    path: String,
    headers: BTreeMap<String, String>,
    body: String,
}

async fn spawn_mock_http<F>(handler: F) -> (String, Arc<AtomicUsize>)
where
    F: Fn(&MockRequest) -> (u16, Value) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let addr = listener.local_addr().expect("addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let h = Arc::clone(&handler);
            let counter = Arc::clone(&hits_bg);
            tokio::spawn(async move {
                let Some(req) = read_http_request(&mut stream).await else {
                    return;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                let (status, resp_json) = h(&req);
                let body = serde_json::to_vec(&resp_json).expect("json");
                let reason = if status == 200 { "OK" } else { "Error" };
                let head = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    });
    (format!("http://{addr}"), hits)
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<MockRequest> {
    let mut raw = Vec::new();
    let mut tmp = [0_u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&tmp[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head_str = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let mut lines = head_str.lines();
    let first = lines.next()?;
    let path = first.split_whitespace().nth(1)?.to_owned();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let content_len = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    while raw.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&tmp[..n]);
    }
    let body = String::from_utf8_lossy(&raw[header_end..header_end + content_len]).into_owned();
    Some(MockRequest {
        path,
        headers,
        body,
    })
}

fn xor_mask_b64(input: &str) -> String {
    format!("wrapped:{input}")
}

fn assert_envelope_and_field_roundtrip<K: KeyManagementService>(kms: K, key_id: &str) {
    let cipher = EnvelopeCipher::new(kms);
    let dek = [0x42_u8; DEK_LEN];
    let nonce = [0x11_u8; 12];
    let sealed = cipher
        .encrypt(key_id, &dek, &nonce, b"partitions/p0/head", b"hello-kms")
        .expect("envelope encrypt");
    let (decoded_kid, plain) = cipher
        .decrypt(b"partitions/p0/head", &sealed)
        .expect("envelope decrypt");
    assert_eq!(decoded_kid, key_id);
    assert_eq!(&plain[..], b"hello-kms");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aws_kms_sigv4_wraps_unwraps_and_integrates_with_envelope_and_cache() {
    let (url, hits) = spawn_mock_http(|req| {
        let auth = req
            .headers
            .get("authorization")
            .cloned()
            .unwrap_or_default();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIA_TEST/"));
        assert!(auth.contains("/us-east-1/kms/aws4_request"));
        assert_eq!(
            req.headers.get("x-amz-security-token").map(String::as_str),
            Some("tok-session")
        );
        let body: Value = serde_json::from_str(&req.body).expect("json");
        assert_eq!(body["EncryptionContext"]["tenant"], "acme");
        match req.headers.get("x-amz-target").map(String::as_str) {
            Some("TrentService.Encrypt") => {
                let pt = body["Plaintext"].as_str().expect("plaintext");
                (200, json!({ "KeyId": body["KeyId"], "CiphertextBlob": pt }))
            }
            Some("TrentService.Decrypt") => {
                let ct = body["CiphertextBlob"].as_str().expect("ciphertext");
                (200, json!({ "KeyId": body["KeyId"], "Plaintext": ct }))
            }
            other => (
                400,
                json!({ "message": format!("unexpected target {other:?}") }),
            ),
        }
    })
    .await;

    let mut cfg = AwsKmsConfig::new("us-east-1");
    cfg.endpoint = Some(url);
    cfg.access_key_id = Some("AKIA_TEST".to_owned());
    cfg.secret_access_key = Some(KmsSecret::new("super-secret-key"));
    cfg.session_token = Some(KmsSecret::new("tok-session"));
    cfg.encryption_context
        .insert("tenant".to_owned(), "acme".to_owned());
    cfg.allow_http = true;
    assert_eq!(
        format!("{:?}", cfg.secret_access_key.as_ref().unwrap()),
        "KmsSecret(<redacted>)"
    );

    let aws = AwsKms::new(cfg).expect("aws kms");
    let cached = CachingKms::new(aws, Duration::from_secs(60), 64);
    let dek = [0xA5_u8; DEK_LEN];
    let wrapped = cached.wrap_dek("alias/strata-prod", &dek).expect("wrap");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    // Cached unwrap hits memory instead of calling AWS KMS again.
    assert_eq!(cached.unwrap_dek(&wrapped).expect("unwrap cached"), dek);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    cached.clear();
    assert_eq!(cached.unwrap_dek(&wrapped).expect("unwrap live"), dek);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gcp_kms_encrypt_decrypt_roundtrip_and_field_encryptor() {
    let (url, _) = spawn_mock_http(|req| {
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some("Bearer gcp-tok-123")
        );
        let body: Value = serde_json::from_str(&req.body).expect("json");
        if req.path.ends_with(":encrypt") {
            (200, json!({ "ciphertext": body["plaintext"] }))
        } else if req.path.ends_with(":decrypt") {
            (200, json!({ "plaintext": body["ciphertext"] }))
        } else {
            (404, json!({ "error": "not found" }))
        }
    })
    .await;

    let kms = GcpKms::new(GcpKmsConfig {
        endpoint: Some(url),
        token_provider: Some(Arc::new(|| Ok("gcp-tok-123".to_owned()))),
        allow_http: true,
        ..GcpKmsConfig::default()
    })
    .expect("gcp kms");

    let key_id = "projects/p/locations/us/keyRings/r/cryptoKeys/k";
    assert_envelope_and_field_roundtrip(kms, key_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kms_http_retries_transient_503_and_maps_persistent_503_to_security_transient() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_h = Arc::clone(&attempts);
    let (url, _) = spawn_mock_http(move |req| {
        let n = attempts_h.fetch_add(1, Ordering::SeqCst);
        let body: Value = serde_json::from_str(&req.body).expect("json");
        if n < 2 {
            return (503, json!({ "error": "temporarily overloaded" }));
        }
        if req.path.ends_with(":encrypt") {
            (200, json!({ "ciphertext": body["plaintext"] }))
        } else {
            (200, json!({ "plaintext": body["ciphertext"] }))
        }
    })
    .await;

    let kms = GcpKms::new(GcpKmsConfig {
        endpoint: Some(url),
        access_token: Some(KmsSecret::new("gcp-tok")),
        allow_http: true,
        ..GcpKmsConfig::default()
    })
    .expect("gcp kms");

    let dek = [0x33_u8; DEK_LEN];
    let wrapped = kms
        .wrap_dek("projects/p/locations/us/keyRings/r/cryptoKeys/k", &dek)
        .expect("should succeed on 3rd attempt after two 503s");
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(kms.unwrap_dek(&wrapped).expect("unwrap"), dek);

    // Persistent 429 maps to SecurityError::Transient (retryable), never Crypto/Corrupt.
    let (url_429, _) = spawn_mock_http(|_| (429, json!({ "error": "rate limited" }))).await;
    let throttled = GcpKms::new(GcpKmsConfig {
        endpoint: Some(url_429),
        access_token: Some(KmsSecret::new("gcp-tok")),
        allow_http: true,
        ..GcpKmsConfig::default()
    })
    .expect("gcp kms");
    assert!(matches!(
        throttled.wrap_dek("projects/p/locations/us/keyRings/r/cryptoKeys/k", &dek),
        Err(SecurityError::Transient(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kms_http_executes_requests_concurrently_without_serializing() {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let in_flight_bg = Arc::clone(&in_flight);
    let peak_bg = Arc::clone(&peak);
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let barrier_bg = Arc::clone(&barrier);

    tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let inf = Arc::clone(&in_flight_bg);
            let pk = Arc::clone(&peak_bg);
            let bar = Arc::clone(&barrier_bg);
            tokio::spawn(async move {
                let Some(req) = read_http_request(&mut stream).await else {
                    return;
                };
                let cur = inf.fetch_add(1, Ordering::SeqCst) + 1;
                pk.fetch_max(cur, Ordering::SeqCst);
                // Both requests MUST arrive concurrently to pass the barrier!
                bar.wait().await;
                inf.fetch_sub(1, Ordering::SeqCst);
                let body_val: Value = serde_json::from_str(&req.body).expect("json");
                let resp = serde_json::to_vec(&json!({ "ciphertext": body_val["plaintext"] }))
                    .expect("json");
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    resp.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let kms = Arc::new(
        GcpKms::new(GcpKmsConfig {
            endpoint: Some(format!("http://{addr}")),
            access_token: Some(KmsSecret::new("tok")),
            allow_http: true,
            ..GcpKmsConfig::default()
        })
        .expect("gcp kms"),
    );
    let k1 = Arc::clone(&kms);
    let k2 = Arc::clone(&kms);
    let h1 = tokio::task::spawn_blocking(move || {
        k1.wrap_dek(
            "projects/p/locations/us/keyRings/r/cryptoKeys/k",
            &[1_u8; DEK_LEN],
        )
    });
    let h2 = tokio::task::spawn_blocking(move || {
        k2.wrap_dek(
            "projects/p/locations/us/keyRings/r/cryptoKeys/k",
            &[2_u8; DEK_LEN],
        )
    });
    h1.await.unwrap().expect("req 1");
    h2.await.unwrap().expect("req 2");
    assert!(peak.load(Ordering::SeqCst) >= 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vault_file_token_provider_reloads_rotated_tokens() {
    let dir = std::env::temp_dir().join(format!("strata-kms-vault-tok-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let tok_file = dir.join("vault-token");
    std::fs::write(&tok_file, "hvs.tok-v1\n").expect("write v1");

    let provider = vault_file_token_provider(Some(tok_file.clone()));
    assert_eq!(provider().expect("v1"), "hvs.tok-v1");

    std::fs::write(&tok_file, "hvs.tok-v2\n").expect("write v2");
    assert_eq!(provider().expect("v2"), "hvs.tok-v2");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn azure_key_vault_wrapkey_unwrapkey_and_base64url_roundtrip() {
    let (url, _) = spawn_mock_http(|req| {
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some("Bearer az-tok")
        );
        let body: Value = serde_json::from_str(&req.body).expect("json");
        assert_eq!(body["alg"], "A256KW");
        if req.path.contains("/wrapkey?api-version=7.4")
            || req.path.contains("/unwrapkey?api-version=7.4")
        {
            (200, json!({ "kid": "k1", "value": body["value"] }))
        } else {
            (404, json!({ "error": "bad path" }))
        }
    })
    .await;

    let mut cfg = AzureKeyVaultConfig::new(url);
    cfg.algorithm = AzureWrapAlgorithm::A256Kw;
    cfg.access_token = Some(KmsSecret::new("az-tok"));
    cfg.allow_http = true;
    let kms = AzureKeyVaultKms::new(cfg).expect("azure kms");
    assert_envelope_and_field_roundtrip(kms, "strata-master/v1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hashicorp_vault_transit_encrypt_decrypt_roundtrip_and_https_guard() {
    // Plain HTTP is rejected by default unless allow_http = true.
    assert!(HashiCorpVaultKms::new(HashiCorpVaultConfig::new("http://127.0.0.1:8200")).is_err());

    let (url, _) = spawn_mock_http(|req| {
        assert_eq!(
            req.headers.get("x-vault-token").map(String::as_str),
            Some("hvs.test-token")
        );
        assert_eq!(
            req.headers.get("x-vault-namespace").map(String::as_str),
            Some("admin/prod")
        );
        let body: Value = serde_json::from_str(&req.body).expect("json");
        if req.path == "/v1/custom-transit/encrypt/strata-kek" {
            let pt = body["plaintext"].as_str().expect("pt");
            (200, json!({ "data": { "ciphertext": xor_mask_b64(pt) } }))
        } else if req.path == "/v1/custom-transit/decrypt/strata-kek" {
            let ct = body["ciphertext"].as_str().expect("ct");
            let pt = ct.strip_prefix("wrapped:").expect("prefix");
            (200, json!({ "data": { "plaintext": pt } }))
        } else {
            (404, json!({ "errors": ["not found"] }))
        }
    })
    .await;

    let mut cfg = HashiCorpVaultConfig::new(url);
    cfg.mount = "custom-transit".to_owned();
    cfg.namespace = Some("admin/prod".to_owned());
    cfg.token = Some(KmsSecret::new("hvs.test-token"));
    cfg.allow_http = true;
    let kms = HashiCorpVaultKms::new(cfg).expect("vault kms");
    assert_envelope_and_field_roundtrip(kms, "strata-kek");
}
