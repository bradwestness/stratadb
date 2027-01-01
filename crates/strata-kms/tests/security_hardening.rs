//! Security regression tests for cloud KMS key-ID allowlists and strict path validation
//! (T2-01 & T2-03).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use strata_kms::{
    AwsKms, AwsKmsConfig, AzureKeyVaultConfig, AzureKeyVaultKms, GcpKms, GcpKmsConfig,
    HashiCorpVaultConfig, HashiCorpVaultKms, KmsSecret,
};
use strata_node::security::{DEK_LEN, EnvelopeCipher, KeyManagementService, WrappedDek};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_counting_mock<F>(handler: F) -> (String, Arc<AtomicUsize>)
where
    F: Fn(&str, &str) -> (u16, Value) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let h = Arc::clone(&handler);
            let counter = Arc::clone(&hits_bg);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut tmp = [0_u8; 4096];
                let end = loop {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    raw.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head = String::from_utf8_lossy(&raw[..end]).into_owned();
                let path = head
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("")
                    .to_owned();
                let mut headers = BTreeMap::new();
                for line in head.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                    }
                }
                let clen = headers
                    .get("content-length")
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(0);
                while raw.len() < end + clen {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        break;
                    };
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&tmp[..n]);
                }
                let body = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                counter.fetch_add(1, Ordering::SeqCst);
                let (status, resp) = h(&path, &body);
                let bytes = serde_json::to_vec(&resp).expect("json");
                let wire = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes.len()
                );
                let _ = stream.write_all(wire.as_bytes()).await;
                let _ = stream.write_all(&bytes).await;
            });
        }
    });
    (format!("http://{addr}"), hits)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_kms_rejects_percent_encoded_traversal_and_untrusted_key_ids_before_http() {
    let (url, hits) = spawn_counting_mock(|_, _| (200, json!({}))).await;

    let gcp = GcpKms::new(GcpKmsConfig {
        endpoint: Some(url.clone()),
        access_token: Some(KmsSecret::new("tok")),
        allowed_decrypt_key_ids: BTreeSet::from([
            "projects/p/locations/us/keyRings/r/cryptoKeys/trusted".to_owned(),
        ]),
        allow_http: true,
        ..GcpKmsConfig::default()
    })
    .expect("gcp");
    let bad_gcp_paths = [
        "projects/p/locations/us/keyRings/r/cryptoKeys/%2e%2e%2fsecret",
        "projects/p/locations/us/keyRings/r/cryptoKeys/k/extra",
        "projects/p/locations/us/keyRings/r/cryptoKeys/untrusted",
    ];
    for kid in bad_gcp_paths {
        assert!(
            gcp.unwrap_dek(&WrappedDek {
                key_id: kid.to_owned(),
                wrapped_key: vec![1, 2, 3],
            })
            .is_err(),
            "GCP must reject {kid:?}"
        );
    }

    let mut az_cfg = AzureKeyVaultConfig::new(url.clone());
    az_cfg.access_token = Some(KmsSecret::new("tok"));
    az_cfg.allowed_decrypt_key_ids = BTreeSet::from(["trusted-key/v1".to_owned()]);
    az_cfg.allow_http = true;
    let azure = AzureKeyVaultKms::new(az_cfg).expect("azure");
    for kid in ["%2e%2e/secrets/db", "a/b/c", "other-key/v1"] {
        assert!(
            azure
                .unwrap_dek(&WrappedDek {
                    key_id: kid.to_owned(),
                    wrapped_key: vec![1, 2, 3],
                })
                .is_err(),
            "Azure must reject {kid:?}"
        );
    }

    let mut v_cfg = HashiCorpVaultConfig::new(url.clone());
    v_cfg.token = Some(KmsSecret::new("tok"));
    v_cfg.allowed_decrypt_key_ids = BTreeSet::from(["strata-kek".to_owned()]);
    v_cfg.allow_http = true;
    let vault = HashiCorpVaultKms::new(v_cfg).expect("vault");
    for kid in ["%2e%2e%2fsys%2fraw", "other-kek", "a/b"] {
        assert!(
            vault
                .unwrap_dek(&WrappedDek {
                    key_id: kid.to_owned(),
                    wrapped_key: b"vault:v1:abc".to_vec(),
                })
                .is_err(),
            "Vault must reject {kid:?}"
        );
    }

    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "all rejected key_ids must fail before any outbound HTTP call"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn aws_kms_rejects_untrusted_key_id_and_mismatched_decrypt_response_key_id() {
    let (url, hits) = spawn_counting_mock(|_, body| {
        let val: Value = serde_json::from_str(body).expect("json");
        if val.get("Plaintext").is_some() {
            (
                200,
                json!({
                    "KeyId": "arn:aws:kms:us-east-1:111122223333:key/trusted",
                    "CiphertextBlob": val["Plaintext"]
                }),
            )
        } else {
            // Simulate response claiming a DIFFERENT KeyId than the allowlist!
            (
                200,
                json!({
                    "KeyId": "arn:aws:kms:us-east-1:999999999999:key/attacker",
                    "Plaintext": val["CiphertextBlob"]
                }),
            )
        }
    })
    .await;

    let trusted_arn = "arn:aws:kms:us-east-1:111122223333:key/trusted".to_owned();
    let mut cfg = AwsKmsConfig::new("us-east-1");
    cfg.endpoint = Some(url);
    cfg.access_key_id = Some("AKIA_TEST".to_owned());
    cfg.secret_access_key = Some(KmsSecret::new("secret"));
    cfg.allowed_decrypt_key_ids = BTreeSet::from([trusted_arn.clone()]);
    cfg.allow_http = true;
    let aws = AwsKms::new(cfg).expect("aws");

    // 1. Untrusted envelope key_id rejected before HTTP call.
    assert!(
        aws.unwrap_dek(&WrappedDek {
            key_id: "arn:aws:kms:us-east-1:999999999999:key/attacker".to_owned(),
            wrapped_key: vec![0xAA; DEK_LEN],
        })
        .is_err()
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    // 2. Trusted key wraps fine, but Decrypt returning an untrusted KeyId is rejected.
    let cipher = EnvelopeCipher::new(aws)
        .with_allowed_decrypt_key_ids(BTreeSet::from([trusted_arn.clone()]));
    let sealed = cipher
        .encrypt(&trusted_arn, &[0x33; DEK_LEN], &[0x44; 12], b"aad", b"hi")
        .expect("encrypt");
    assert!(
        cipher.decrypt(b"aad", &sealed).is_err(),
        "AWS KMS Decrypt returning unexpected KeyId must fail closed"
    );
}
