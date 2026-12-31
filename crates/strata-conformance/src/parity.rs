//! Cross-language SDK parity verifiers (`KY-05`, `KY-06`, `FN-01`..`FN-04`, and
//! live `(writer, reader)` CRUD interoperability).

use std::fmt::Write as _;

use anyhow::{Result, bail};
use serde_json::{Value, json};
use strata_keys::{KeyElement, encode_tuple};
use uuid::Uuid;

use crate::protocol::StdioRunner;

/// Canonical `KY-05`/`KY-06` test vectors pairing runner JSON inputs with exact Rust
/// `strata_keys::encode_tuple` reference hex output.
#[must_use]
pub fn canonical_key_vectors() -> Vec<(String, Value, String)> {
    let sample_uuid = Uuid::parse_str("01947c2a-3f5b-7a10-8000-010203040506")
        .expect("static valid RFC 9562 UUIDv7");
    let cases: Vec<(&str, Value, Vec<KeyElement>)> = vec![
        (
            "null_and_bools",
            json!([
                {"type": "null"},
                {"type": "bool", "value": false},
                {"type": "bool", "value": true}
            ]),
            vec![
                KeyElement::Null,
                KeyElement::Bool(false),
                KeyElement::Bool(true),
            ],
        ),
        (
            "string_and_escaped_bytes",
            json!([
                {"type": "string", "value": "electronics"},
                {"type": "bytes", "value": "010002"}
            ]),
            vec![
                KeyElement::String("electronics".to_owned()),
                KeyElement::Bytes(bytes::Bytes::from_static(&[0x01, 0x00, 0x02])),
            ],
        ),
        (
            "integers_neg_zero_pos_uint64",
            json!([
                {"type": "int64", "value": -1000},
                {"type": "int64", "value": -1},
                {"type": "int64", "value": 0},
                {"type": "int64", "value": 1},
                {"type": "int64", "value": 65535},
                {"type": "uint64", "value": "18446744073709551615"}
            ]),
            vec![
                KeyElement::Int64(-1000),
                KeyElement::Int64(-1),
                KeyElement::Int64(0),
                KeyElement::Int64(1),
                KeyElement::Int64(65535),
                KeyElement::Uint64(u64::MAX),
            ],
        ),
        (
            "floats_neg_zero_pos",
            json!([
                {"type": "float64", "value": -12.5},
                {"type": "float64", "value": -0.0},
                {"type": "float64", "value": 0.0},
                {"type": "float64", "value": 3.5}
            ]),
            vec![
                KeyElement::Float64(-12.5),
                KeyElement::Float64(-0.0),
                KeyElement::Float64(0.0),
                KeyElement::Float64(3.5),
            ],
        ),
        (
            "uuidv7_and_timestamp",
            json!([
                {"type": "string", "value": "events"},
                {"type": "uuid", "value": "01947c2a-3f5b-7a10-8000-010203040506"},
                {"type": "timestamp", "value": 1_735_387_200_123_456_i64}
            ]),
            vec![
                KeyElement::String("events".to_owned()),
                KeyElement::Uuid(sample_uuid),
                KeyElement::Timestamp(1_735_387_200_123_456),
            ],
        ),
    ];

    cases
        .into_iter()
        .map(|(name, input, elems)| {
            let encoded = encode_tuple(&elems).expect("canonical vector encodes");
            (name.to_owned(), input, hex_encode(&encoded))
        })
        .collect()
}

/// Verifies that `runner` produces byte-identical `encode_key` hex output against
/// `strata_keys::encode_tuple` for every vector in [`canonical_key_vectors`].
pub async fn verify_key_encoding_parity(runner: &mut StdioRunner) -> Result<()> {
    for (label, elements, expected_hex) in canonical_key_vectors() {
        let resp = runner
            .call("encode_key", json!({ "elements": elements }))
            .await?;
        if !resp.ok {
            bail!(
                "runner '{}' failed encode_key on '{label}': {:?}",
                runner.name(),
                resp.error
            );
        }
        let got_hex = resp.value.get("hex").and_then(Value::as_str).unwrap_or("");
        if got_hex != expected_hex {
            bail!(
                "KY-05 mismatch on '{label}' for '{}': expected {expected_hex}, got {got_hex}",
                runner.name()
            );
        }
    }
    let nan_resp = runner
        .call(
            "encode_key",
            json!({ "elements": [{"type": "float64", "value": "NaN"}] }),
        )
        .await?;
    if nan_resp.ok {
        bail!(
            "runner '{}' unexpectedly accepted NaN float key",
            runner.name()
        );
    }
    Ok(())
}

/// Verifies `FN-01`..`FN-04` field-naming translation parity on `runner`.
pub async fn verify_field_naming_parity(runner: &mut StdioRunner) -> Result<()> {
    let cases = [
        ("display_name", "camel_case", "displayName"),
        ("displayName", "snake_case", "display_name"),
        ("unit_price_cents", "pascal_case", "UnitPriceCents"),
        ("Raw_Field-1", "exact", "Raw_Field-1"),
    ];
    for (name, policy, expected) in cases {
        let resp = runner
            .call("field_name", json!({ "name": name, "policy": policy }))
            .await?;
        let got = resp
            .value
            .get("translated")
            .and_then(Value::as_str)
            .unwrap_or("");
        if !resp.ok || got != expected {
            bail!(
                "FN parity mismatch on '{}' ({name}/{policy}): expected '{expected}', got '{got}' (ok={})",
                runner.name(),
                resp.ok
            );
        }
    }
    Ok(())
}

/// Verifies cross-language CRUD interoperability: `writer` writes a document,
/// `reader` reads & patches it, `writer` scans with CEL filter and deletes it.
pub async fn verify_cross_language_crud(
    writer: &mut StdioRunner,
    reader: &mut StdioRunner,
    tag: &str,
) -> Result<()> {
    let key = json!(["xlang", tag, "sku-1"]);
    let put_resp = writer
        .call(
            "put",
            json!({
                "key": key,
                "json": {"title": "Cross-Lang Synth", "price": 299, "writer": writer.name()},
                "if_not_exists": true
            }),
        )
        .await?;
    if !put_resp.ok {
        bail!(
            "writer '{}' put failed: {:?}",
            writer.name(),
            put_resp.error
        );
    }

    let get_resp = reader.call("get", json!({ "key": key })).await?;
    let title = get_resp
        .value
        .get("document")
        .and_then(|d| d.get("json"))
        .and_then(|j| j.get("title"))
        .and_then(Value::as_str);
    if !get_resp.ok || title != Some("Cross-Lang Synth") {
        bail!(
            "reader '{}' get after '{}' put failed: {:?}",
            reader.name(),
            writer.name(),
            get_resp
        );
    }

    let patch_resp = reader
        .call(
            "patch",
            json!({
                "key": key,
                "ops": [{"op": "increment", "path": "/price", "delta": 1}]
            }),
        )
        .await?;
    if !patch_resp.ok {
        bail!(
            "reader '{}' patch failed: {:?}",
            reader.name(),
            patch_resp.error
        );
    }

    let scan_resp = writer
        .call(
            "scan",
            json!({
                "pattern": ["xlang", tag, "*"],
                "filter_cel": "doc.price == 300"
            }),
        )
        .await?;
    let docs_len = scan_resp
        .value
        .get("documents")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    if !scan_resp.ok || docs_len != 1 {
        bail!(
            "writer '{}' scan expected 1 doc at price 300, got {:?}",
            writer.name(),
            scan_resp
        );
    }

    let del_resp = writer.call("delete", json!({ "key": key })).await?;
    if !del_resp.ok {
        bail!(
            "writer '{}' delete failed: {:?}",
            writer.name(),
            del_resp.error
        );
    }
    Ok(())
}

/// Verifies live cross-language AES-256-GCM `$strata_enc` field encryption interoperability:
/// `writer` encrypts a structured JSON value with AAD, writes the resulting envelope into
/// live StrataDB, and `reader` fetches it, decrypts it with matching AAD (verifying exact
/// value equality), and confirms decryption fails on mismatched AAD.
pub async fn verify_cross_language_field_encryption(
    writer: &mut StdioRunner,
    reader: &mut StdioRunner,
    tag: &str,
) -> Result<()> {
    const KEY_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    let key_id = "kms-xlang-v1";
    let aad = format!("xlang-enc:{tag}:secret");
    let secret = json!({
        "ssn": "999-00-1234",
        "tier": 3,
        "active": true,
        "tags": ["alpha", "beta"],
        "writer": writer.name(),
    });

    let envelope = call_encrypt_field(writer, key_id, KEY_HEX, &secret, &aad).await?;
    let doc_key = json!(["xlang_enc", tag, "doc"]);
    let put_resp = writer
        .call(
            "put",
            json!({ "key": doc_key, "json": { "secret": envelope, "writer": writer.name() } }),
        )
        .await?;
    if !put_resp.ok {
        bail!(
            "writer '{}' put encrypted doc failed: {:?}",
            writer.name(),
            put_resp.error
        );
    }

    let get_resp = reader.call("get", json!({ "key": doc_key })).await?;
    let fetched_env = get_resp
        .value
        .get("document")
        .and_then(|d| d.get("json"))
        .and_then(|j| j.get("secret"))
        .cloned()
        .ok_or_else(|| {
            anyhow::anyhow!(
                "reader '{}' get encrypted doc after '{}' put failed: {:?}",
                reader.name(),
                writer.name(),
                get_resp
            )
        })?;
    verify_decrypt_field(
        reader,
        writer.name(),
        key_id,
        KEY_HEX,
        &fetched_env,
        &aad,
        &secret,
    )
    .await
}

async fn call_encrypt_field(
    writer: &mut StdioRunner,
    key_id: &str,
    key_hex: &str,
    secret: &Value,
    aad: &str,
) -> Result<Value> {
    let enc_resp = writer
        .call(
            "encrypt_field",
            json!({ "key_id": key_id, "key_hex": key_hex, "value": secret, "aad": aad }),
        )
        .await?;
    if !enc_resp.ok {
        bail!(
            "writer '{}' encrypt_field failed: {:?}",
            writer.name(),
            enc_resp.error
        );
    }
    let envelope = enc_resp
        .value
        .get("envelope")
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("writer '{}' missing envelope", writer.name()))?;
    let alg = envelope
        .get("$strata_enc")
        .and_then(|e| e.get("alg"))
        .and_then(Value::as_str);
    if alg != Some("AES-256-GCM") {
        bail!(
            "writer '{}' emitted non-canonical alg {:?} (envelope={envelope})",
            writer.name(),
            alg
        );
    }
    Ok(envelope)
}

async fn verify_decrypt_field(
    reader: &mut StdioRunner,
    writer_name: &str,
    key_id: &str,
    key_hex: &str,
    envelope: &Value,
    aad: &str,
    expected: &Value,
) -> Result<()> {
    let dec_resp = reader
        .call(
            "decrypt_field",
            json!({ "key_id": key_id, "key_hex": key_hex, "envelope": envelope, "aad": aad }),
        )
        .await?;
    if !dec_resp.ok || dec_resp.value.get("value") != Some(expected) {
        bail!(
            "reader '{}' decrypt_field after '{}' encrypt_field mismatch: expected {expected}, got {dec_resp:?}",
            reader.name(),
            writer_name
        );
    }
    let bad_aad_resp = reader
        .call(
            "decrypt_field",
            json!({ "key_id": key_id, "key_hex": key_hex, "envelope": envelope, "aad": "tampered-aad" }),
        )
        .await?;
    if bad_aad_resp.ok {
        bail!(
            "reader '{}' decrypted '{}' envelope with tampered AAD!",
            reader.name(),
            writer_name
        );
    }
    Ok(())
}

/// Encodes raw bytes as lowercase hexadecimal.
#[must_use]
pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
