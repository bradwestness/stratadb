//! Opt-in client-side field encryption backed by [`strata_node::security::EnvelopeCipher`].
//!
//! Encrypts designated top-level JSON fields into `{"$strata_enc": "<hex-envelope>"}`
//! objects before `Put` and transparently decrypts them on `Get`/`Scan`.

use std::collections::BTreeSet;

use bytes::Bytes;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use strata_node::security::{DEK_LEN, EnvelopeCipher, KeyManagementService, NONCE_LEN};
use uuid::Uuid;

use crate::error::ClientError;

const ENC_WRAPPER_KEY: &str = "$strata_enc";
const CANONICAL_ALG: &str = "AES-256-GCM";
const GCM_TAG_LEN: usize = 16;

/// Canonical cross-SDK AES-256-GCM encrypted field payload (`specs/client-behavior.md`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptedFieldPayload {
    pub alg: String,
    pub key_id: String,
    pub nonce_hex: String,
    pub ciphertext_hex: String,
}

/// Canonical cross-SDK `$strata_enc` JSON envelope interoperable across Rust, TypeScript,
/// Python, Go, .NET, JVM, and Terrane SDKs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
}

/// Client-side field encryptor wrapping any [`KeyManagementService`].
pub struct FieldEncryptor<K: KeyManagementService> {
    cipher: EnvelopeCipher<K>,
    key_id: String,
    encrypted_fields: BTreeSet<String>,
}

impl<K: KeyManagementService> FieldEncryptor<K> {
    /// Creates a new [`FieldEncryptor`] encrypting `encrypted_fields` under `key_id`.
    #[must_use]
    pub fn new(
        kms: K,
        key_id: impl Into<String>,
        encrypted_fields: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            cipher: EnvelopeCipher::new(kms),
            key_id: key_id.into(),
            encrypted_fields: encrypted_fields.into_iter().collect(),
        }
    }

    /// Encrypts configured fields in UTF-8 JSON document bytes, binding `aad` (e.g. keyspace + key).
    pub fn encrypt_document(&self, aad: &[u8], json_bytes: &[u8]) -> Result<Bytes, ClientError> {
        let mut root: Value =
            serde_json::from_slice(json_bytes).map_err(|e| ClientError::InvalidRequest {
                message: format!("invalid JSON for field encryption: {e}"),
            })?;
        let Some(obj) = root.as_object_mut() else {
            return Ok(Bytes::copy_from_slice(json_bytes));
        };
        for field in &self.encrypted_fields {
            if let Some(val) = obj.get(field) {
                let plain = serde_json::to_vec(val).map_err(|e| ClientError::Internal {
                    message: format!("encode field {field:?}: {e}"),
                })?;
                let mut dek = [0_u8; DEK_LEN];
                dek[..16].copy_from_slice(Uuid::new_v4().as_bytes());
                dek[16..].copy_from_slice(Uuid::new_v4().as_bytes());
                let mut nonce = [0_u8; NONCE_LEN];
                nonce.copy_from_slice(&Uuid::new_v4().as_bytes()[..NONCE_LEN]);
                let mut field_aad = Vec::with_capacity(aad.len() + field.len() + 1);
                field_aad.extend_from_slice(aad);
                field_aad.push(b':');
                field_aad.extend_from_slice(field.as_bytes());
                let sealed = self
                    .cipher
                    .encrypt(&self.key_id, &dek, &nonce, &field_aad, &plain)
                    .map_err(|e| ClientError::Internal {
                        message: e.to_string(),
                    })?;
                let mut wrapper = Map::new();
                wrapper.insert(
                    ENC_WRAPPER_KEY.to_owned(),
                    Value::String(encode_hex(&sealed)),
                );
                obj.insert(field.clone(), Value::Object(wrapper));
            }
        }
        serde_json::to_vec(&root)
            .map(Bytes::from)
            .map_err(|e| ClientError::Internal {
                message: e.to_string(),
            })
    }

    /// Decrypts any encrypted fields in `json_bytes`, verifying `aad` authenticity.
    pub fn decrypt_document(&self, aad: &[u8], json_bytes: &[u8]) -> Result<Bytes, ClientError> {
        let mut root: Value =
            serde_json::from_slice(json_bytes).map_err(|e| ClientError::Deserialization {
                message: format!("invalid JSON for field decryption: {e}"),
            })?;
        let Some(obj) = root.as_object_mut() else {
            return Ok(Bytes::copy_from_slice(json_bytes));
        };
        for field in &self.encrypted_fields {
            let Some(hex_str) = obj
                .get(field)
                .and_then(Value::as_object)
                .and_then(|m| m.get(ENC_WRAPPER_KEY))
                .and_then(Value::as_str)
            else {
                continue;
            };
            let sealed = decode_hex(hex_str)?;
            let mut field_aad = Vec::with_capacity(aad.len() + field.len() + 1);
            field_aad.extend_from_slice(aad);
            field_aad.push(b':');
            field_aad.extend_from_slice(field.as_bytes());
            let (_, plain) = self.cipher.decrypt(&field_aad, &sealed).map_err(|e| {
                ClientError::Deserialization {
                    message: format!("decrypt field {field:?}: {e}"),
                }
            })?;
            let decoded: Value =
                serde_json::from_slice(&plain).map_err(|e| ClientError::Deserialization {
                    message: format!("decode decrypted field {field:?}: {e}"),
                })?;
            obj.insert(field.clone(), decoded);
        }
        serde_json::to_vec(&root)
            .map(Bytes::from)
            .map_err(|e| ClientError::Internal {
                message: e.to_string(),
            })
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

fn decode_hex(s: &str) -> Result<Vec<u8>, ClientError> {
    if !s.len().is_multiple_of(2) {
        return Err(ClientError::Deserialization {
            message: "odd-length encrypted field hex".to_owned(),
        });
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for [hi_b, lo_b] in s.as_bytes().as_chunks::<2>().0 {
        let hi = from_hex(*hi_b)?;
        let lo = from_hex(*lo_b)?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn from_hex(b: u8) -> Result<u8, ClientError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(ClientError::Deserialization {
            message: "invalid hex byte in encrypted field".to_owned(),
        }),
    }
}
