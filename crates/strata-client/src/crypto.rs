//! Canonical cross-SDK client-side AES-256-GCM field encryption (`$strata_enc`).
//!
//! Encrypts JSON values or designated top-level JSON document fields into the canonical
//! cross-SDK `{"$strata_enc":{"alg":"AES-256-GCM","key_id":...,"nonce_hex":...,"ciphertext_hex":...}}`
//! envelope interoperable across Rust, TypeScript, Python, Go, .NET, JVM, and Terrane SDKs.

use std::fmt::Write as _;

use bytes::Bytes;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::ClientError;

const CANONICAL_ALG: &str = "AES-256-GCM";
const NONCE_LEN: usize = 12;
const GCM_TAG_LEN: usize = 16;

/// Canonical alias for [`AesGcmFieldEncryptor`] matching the other 6 StrataDB SDKs.
pub type FieldEncryptor = AesGcmFieldEncryptor;

/// Canonical cross-SDK AES-256-GCM encrypted field payload (`specs/client-behavior.md`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptedFieldPayload {
    pub alg: String,
    pub key_id: String,
    pub nonce_hex: String,
    pub ciphertext_hex: String,
}

/// Canonical cross-SDK `$strata_enc` JSON envelope interoperable across Rust, TypeScript,
/// Python, Go, .NET, JVM, and Terrane SDKs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptedFieldEnvelope {
    #[serde(rename = "$strata_enc")]
    pub strata_enc: EncryptedFieldPayload,
}

/// Raw 32-byte AES-256-GCM client-side field encryptor producing the canonical cross-SDK
/// `{"$strata_enc":{"alg":"AES-256-GCM","key_id":...,"nonce_hex":...,"ciphertext_hex":...}}`
/// envelope where `ciphertext_hex` carries `ciphertext || 16-byte GCM tag`.
pub struct AesGcmFieldEncryptor {
    key_id: String,
    key: LessSafeKey,
    rng: SystemRandom,
}

impl AesGcmFieldEncryptor {
    /// Initializes an AES-256-GCM encryptor from a 32-byte symmetric key.
    pub fn new(key_id: impl Into<String>, raw_key32: &[u8]) -> Result<Self, ClientError> {
        let key_id = key_id.into();
        if raw_key32.len() != 32 {
            return Err(ClientError::InvalidRequest {
                message: "AES-256-GCM key must be 32 bytes".to_owned(),
            });
        }
        if key_id.is_empty() {
            return Err(ClientError::InvalidRequest {
                message: "encryption key_id must not be empty".to_owned(),
            });
        }
        let unbound =
            UnboundKey::new(&AES_256_GCM, raw_key32).map_err(|_| ClientError::InvalidRequest {
                message: "invalid AES-256-GCM key".to_owned(),
            })?;
        Ok(Self {
            key_id,
            key: LessSafeKey::new(unbound),
            rng: SystemRandom::new(),
        })
    }

    /// Encrypts any JSON value with associated data `aad` into the canonical cross-SDK envelope.
    pub fn encrypt_value(
        &self,
        value: &Value,
        aad: &str,
    ) -> Result<EncryptedFieldEnvelope, ClientError> {
        let mut in_out = serde_json::to_vec(value).map_err(|e| ClientError::Internal {
            message: format!("serialize value for encryption: {e}"),
        })?;
        let mut nonce_bytes = [0_u8; NONCE_LEN];
        self.rng
            .fill(&mut nonce_bytes)
            .map_err(|_| ClientError::Internal {
                message: "CSPRNG failed to generate 12-byte GCM nonce".to_owned(),
            })?;
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        self.key
            .seal_in_place_append_tag(nonce, Aad::from(aad.as_bytes()), &mut in_out)
            .map_err(|_| ClientError::Internal {
                message: "AES-256-GCM encryption failed".to_owned(),
            })?;
        Ok(EncryptedFieldEnvelope {
            strata_enc: EncryptedFieldPayload {
                alg: CANONICAL_ALG.to_owned(),
                key_id: self.key_id.clone(),
                nonce_hex: encode_hex(&nonce_bytes),
                ciphertext_hex: encode_hex(&in_out),
            },
        })
    }

    /// Authenticates and decrypts a canonical `$strata_enc` envelope, verifying `alg`, `key_id`,
    /// `aad`, and the 128-bit GCM authentication tag.
    pub fn decrypt_value(
        &self,
        envelope: &EncryptedFieldEnvelope,
        aad: &str,
    ) -> Result<Value, ClientError> {
        let enc = &envelope.strata_enc;
        if enc.alg != CANONICAL_ALG {
            return Err(ClientError::InvalidRequest {
                message: format!("unsupported encryption algorithm {:?}", enc.alg),
            });
        }
        if enc.key_id != self.key_id {
            return Err(ClientError::InvalidRequest {
                message: format!("unexpected encryption key_id {:?}", enc.key_id),
            });
        }
        let nonce_raw = decode_hex(&enc.nonce_hex).map_err(|e| ClientError::InvalidRequest {
            message: format!("invalid nonce_hex: {e}"),
        })?;
        let nonce_arr: [u8; NONCE_LEN] =
            nonce_raw
                .try_into()
                .map_err(|_| ClientError::InvalidRequest {
                    message: "AES-256-GCM nonce must be 12 bytes".to_owned(),
                })?;
        let mut ct = decode_hex(&enc.ciphertext_hex).map_err(|e| ClientError::InvalidRequest {
            message: format!("invalid ciphertext_hex: {e}"),
        })?;
        if ct.len() < GCM_TAG_LEN {
            return Err(ClientError::InvalidRequest {
                message: "AES-256-GCM ciphertext shorter than 16-byte tag".to_owned(),
            });
        }
        let nonce = Nonce::assume_unique_for_key(nonce_arr);
        let plain = self
            .key
            .open_in_place(nonce, Aad::from(aad.as_bytes()), &mut ct)
            .map_err(|_| ClientError::InvalidRequest {
                message: "AES-256-GCM authentication failed".to_owned(),
            })?;
        serde_json::from_slice(plain).map_err(|e| ClientError::Deserialization {
            message: format!("decode decrypted field JSON: {e}"),
        })
    }

    /// Encrypts designated top-level fields of a UTF-8 JSON object document into canonical
    /// `$strata_enc` envelopes, binding per-field AAD `"{aad}:{field}"`.
    pub fn encrypt_document_fields(
        &self,
        aad: &str,
        fields: &[&str],
        json_bytes: &[u8],
    ) -> Result<Bytes, ClientError> {
        let mut root: Value =
            serde_json::from_slice(json_bytes).map_err(|e| ClientError::InvalidRequest {
                message: format!("invalid JSON for field encryption: {e}"),
            })?;
        let Some(obj) = root.as_object_mut() else {
            if fields.is_empty() {
                return Ok(Bytes::copy_from_slice(json_bytes));
            }
            return Err(ClientError::InvalidRequest {
                message: "field encryption requires a JSON object document".to_owned(),
            });
        };
        for &field in fields {
            if let Some(val) = obj.get(field) {
                let field_aad = format_field_aad(aad, field);
                let env = self.encrypt_value(val, &field_aad)?;
                let encoded = serde_json::to_value(env).map_err(|e| ClientError::Internal {
                    message: format!("encode encrypted envelope for {field:?}: {e}"),
                })?;
                obj.insert(field.to_owned(), encoded);
            }
        }
        serde_json::to_vec(&root)
            .map(Bytes::from)
            .map_err(|e| ClientError::Internal {
                message: e.to_string(),
            })
    }

    /// Decrypts designated top-level `$strata_enc` fields in a UTF-8 JSON object document,
    /// verifying per-field AAD `"{aad}:{field}"`.
    ///
    /// Fails closed if the JSON root is not an object or if any present configured field is
    /// missing a valid `$strata_enc` envelope (preventing plaintext-downgrade attacks). Use
    /// [`Self::decrypt_document_fields_lenient`] only during explicit migration of legacy
    /// unencrypted documents.
    pub fn decrypt_document_fields(
        &self,
        aad: &str,
        fields: &[&str],
        json_bytes: &[u8],
    ) -> Result<Bytes, ClientError> {
        self.decrypt_document_fields_inner(aad, fields, json_bytes, true)
    }

    /// Lenient migration variant of [`Self::decrypt_document_fields`] that leaves present
    /// configured fields untouched if they do not contain a `$strata_enc` envelope.
    pub fn decrypt_document_fields_lenient(
        &self,
        aad: &str,
        fields: &[&str],
        json_bytes: &[u8],
    ) -> Result<Bytes, ClientError> {
        self.decrypt_document_fields_inner(aad, fields, json_bytes, false)
    }

    fn decrypt_document_fields_inner(
        &self,
        aad: &str,
        fields: &[&str],
        json_bytes: &[u8],
        strict: bool,
    ) -> Result<Bytes, ClientError> {
        let mut root: Value =
            serde_json::from_slice(json_bytes).map_err(|e| ClientError::Deserialization {
                message: format!("invalid JSON for field decryption: {e}"),
            })?;
        let Some(obj) = root.as_object_mut() else {
            if !strict || fields.is_empty() {
                return Ok(Bytes::copy_from_slice(json_bytes));
            }
            return Err(ClientError::Deserialization {
                message: "field decryption requires a JSON object document".to_owned(),
            });
        };
        for &field in fields {
            let Some(raw) = obj.get(field) else {
                continue;
            };
            if raw.get("$strata_enc").is_none() {
                if strict {
                    return Err(ClientError::Deserialization {
                        message: format!(
                            "configured encrypted field {field:?} is not a $strata_enc envelope"
                        ),
                    });
                }
                continue;
            }
            let env: EncryptedFieldEnvelope =
                serde_json::from_value(raw.clone()).map_err(|e| ClientError::Deserialization {
                    message: format!("invalid $strata_enc envelope on {field:?}: {e}"),
                })?;
            let field_aad = format_field_aad(aad, field);
            let plain = self.decrypt_value(&env, &field_aad)?;
            obj.insert(field.to_owned(), plain);
        }
        serde_json::to_vec(&root)
            .map(Bytes::from)
            .map_err(|e| ClientError::Internal {
                message: e.to_string(),
            })
    }
}

/// Unambiguously frames `(aad, field)` with byte-length prefixes so `("a:b", "c")` and
/// `("a", "b:c")` can never collide and permit cross-document/cross-field ciphertext substitution.
fn format_field_aad(aad: &str, field: &str) -> String {
    format!("{}:{aad}:{}:{field}", aad.len(), field.len())
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn decode_hex(s: &str) -> Result<Vec<u8>, String> {
    if !s.len().is_multiple_of(2) {
        return Err("hex string must have even length".to_owned());
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(format!("invalid hex character {:?}", b as char)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_encryption_fails_closed_on_plaintext_downgrade_non_object_and_unknown_fields() {
        let enc = AesGcmFieldEncryptor::new("k1", &[0x22_u8; 32]).expect("enc");

        // Plaintext downgrade on a configured encrypted field must fail closed.
        let forged_plain = br#"{"name":"Alice","ssn":"123-45-6789"}"#;
        assert!(
            enc.decrypt_document_fields("users/u1", &["ssn"], forged_plain)
                .is_err(),
            "plaintext downgrade on configured encrypted field must fail closed"
        );

        // Explicit lenient variant remains available for legacy migration.
        let lenient = enc
            .decrypt_document_fields_lenient("users/u1", &["ssn"], forged_plain)
            .expect("lenient migration");
        assert_eq!(
            serde_json::from_slice::<Value>(&lenient).unwrap()["ssn"],
            "123-45-6789"
        );

        // Non-object JSON roots fail closed for both encrypt and decrypt when fields are configured.
        assert!(
            enc.encrypt_document_fields("users/u1", &["ssn"], b"[1,2,3]")
                .is_err()
        );
        assert!(
            enc.decrypt_document_fields("users/u1", &["ssn"], b"[1,2,3]")
                .is_err()
        );

        // Extra unknown fields in $strata_enc envelope or payload are rejected.
        let sealed = enc
            .encrypt_document_fields("users/u1", &["ssn"], forged_plain)
            .expect("seal");
        let mut val: Value = serde_json::from_slice(&sealed).expect("json");
        val["ssn"]["extra"] = serde_json::json!(true);
        let tampered = serde_json::to_vec(&val).expect("vec");
        assert!(
            enc.decrypt_document_fields("users/u1", &["ssn"], &tampered)
                .is_err(),
            "unknown field in envelope must be rejected"
        );

        // Length-prefixed AAD prevents ("a:b", "c") -> ("a", "b:c") ciphertext substitution.
        let doc1 = br#"{"c":"secret"}"#;
        let sealed1 = enc
            .encrypt_document_fields("a:b", &["c"], doc1)
            .expect("seal1");
        let env1: Value = serde_json::from_slice(&sealed1).expect("json1");
        let swapped = serde_json::to_vec(&serde_json::json!({ "b:c": env1["c"] })).expect("swap");
        assert!(
            enc.decrypt_document_fields("a", &["b:c"], &swapped)
                .is_err(),
            "cross-field AAD boundary confusion must be rejected"
        );
    }
}
