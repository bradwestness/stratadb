//! Opt-in client-side field encryption backed by [`strata_node::security::EnvelopeCipher`].
//!
//! Encrypts designated top-level JSON fields into `{"$strata_enc": "<hex-envelope>"}`
//! objects before `Put` and transparently decrypts them on `Get`/`Scan`.

use std::collections::BTreeSet;

use bytes::Bytes;
use serde_json::{Map, Value};
use strata_node::security::{DEK_LEN, EnvelopeCipher, KeyManagementService, NONCE_LEN};
use uuid::Uuid;

use crate::error::ClientError;

const ENC_WRAPPER_KEY: &str = "$strata_enc";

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
