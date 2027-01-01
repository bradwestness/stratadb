//! Cloud-agnostic KMS trait (`KeyManagementService`), `WrappedDek`, and local static KEK
//! provider (`LocalStaticKms`) with decrypt-only rotation support and drop zeroization.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::SecurityError;
use super::jwt::{ct_eq, hmac_sha256};

/// Data Encryption Key length in bytes (256-bit).
pub const DEK_LEN: usize = 32;

const WRAP_TAG_LEN: usize = 32;

/// Overwrites sensitive byte buffers with zeroes using `zeroize` (volatile write barrier,
/// zero `unsafe` in this workspace).
pub fn zeroize_bytes(buf: &mut [u8]) {
    zeroize::Zeroize::zeroize(buf);
}

/// Opaque DEK wrapped under a KMS Key Encryption Key (`key_id`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WrappedDek {
    pub key_id: String,
    pub wrapped_key: Vec<u8>,
}

/// Cloud-agnostic KMS seam for wrapping and unwrapping 256-bit Data Encryption Keys.
///
/// External adapters (AWS KMS, GCP Cloud KMS, Azure Key Vault, `HashiCorp` Vault) implement
/// only this 2-method trait; all envelope framing and `AES-256-GCM` encryption stay in
/// [`super::EnvelopeCipher`].
pub trait KeyManagementService: Send + Sync {
    /// Wraps `plaintext_dek` under the key encryption key identified by `key_id`.
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError>;

    /// Unwraps `wrapped` back into its 256-bit plaintext DEK.
    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError>;
}

impl KeyManagementService for Arc<dyn KeyManagementService> {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        self.as_ref().wrap_dek(key_id, plaintext_dek)
    }

    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError> {
        self.as_ref().unwrap_dek(wrapped)
    }
}

impl<K: KeyManagementService> KeyManagementService for Arc<K> {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        self.as_ref().wrap_dek(key_id, plaintext_dek)
    }

    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError> {
        self.as_ref().unwrap_dek(wrapped)
    }
}

/// Deterministic local/testing KMS holding named 256-bit Key Encryption Keys (supports rotation
/// and decryption-only retired KEKs; zeroizes keys on drop and redacts keys in `Debug`).
#[derive(Clone, Default)]
pub struct LocalStaticKms {
    keks: BTreeMap<String, [u8; DEK_LEN]>,
    decrypt_only: BTreeSet<String>,
}

impl fmt::Debug for LocalStaticKms {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalStaticKms")
            .field("key_ids", &self.keks.keys().collect::<Vec<_>>())
            .field("decrypt_only_ids", &self.decrypt_only)
            .finish()
    }
}

impl Drop for LocalStaticKms {
    fn drop(&mut self) {
        for kek in self.keks.values_mut() {
            zeroize_bytes(kek);
        }
    }
}

impl LocalStaticKms {
    /// Creates an empty [`LocalStaticKms`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            keks: BTreeMap::new(),
            decrypt_only: BTreeSet::new(),
        }
    }

    /// Registers an active 256-bit KEK (`key_id -> kek`) permitted for both wrap and unwrap.
    pub fn insert_key(&mut self, key_id: impl Into<String>, kek: [u8; DEK_LEN]) {
        let id = key_id.into();
        self.decrypt_only.remove(&id);
        self.keks.insert(id, kek);
    }

    /// Registers a retired 256-bit KEK permitted for decryption (`unwrap_dek`) only.
    pub fn insert_decrypt_only_key(&mut self, key_id: impl Into<String>, kek: [u8; DEK_LEN]) {
        let id = key_id.into();
        self.decrypt_only.insert(id.clone());
        self.keks.insert(id, kek);
    }
}

impl KeyManagementService for LocalStaticKms {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        if self.decrypt_only.contains(key_id) {
            return Err(SecurityError::InvalidConfig(format!(
                "KMS key_id {key_id:?} is configured as decrypt-only"
            )));
        }
        let kek = self
            .keks
            .get(key_id)
            .ok_or_else(|| SecurityError::UnknownKeyId(key_id.to_owned()))?;
        let siv = derive_wrap_siv(kek, key_id, plaintext_dek);
        let mask = derive_wrap_mask(kek, key_id, &siv);
        let mut ciphertext = [0_u8; DEK_LEN];
        for i in 0..DEK_LEN {
            ciphertext[i] = plaintext_dek[i] ^ mask[i];
        }
        let mut wrapped_key = Vec::with_capacity(WRAP_TAG_LEN + DEK_LEN);
        wrapped_key.extend_from_slice(&siv);
        wrapped_key.extend_from_slice(&ciphertext);
        Ok(WrappedDek {
            key_id: key_id.to_owned(),
            wrapped_key,
        })
    }

    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError> {
        let kek = self
            .keks
            .get(&wrapped.key_id)
            .ok_or_else(|| SecurityError::UnknownKeyId(wrapped.key_id.clone()))?;
        if wrapped.wrapped_key.len() != WRAP_TAG_LEN + DEK_LEN {
            return Err(SecurityError::Crypto(
                "invalid wrapped DEK length".to_owned(),
            ));
        }
        let siv: [u8; WRAP_TAG_LEN] = wrapped.wrapped_key[..WRAP_TAG_LEN]
            .try_into()
            .map_err(|_| SecurityError::Crypto("invalid wrapped DEK SIV".to_owned()))?;
        let ciphertext = &wrapped.wrapped_key[WRAP_TAG_LEN..];
        let mask = derive_wrap_mask(kek, &wrapped.key_id, &siv);
        let mut dek = [0_u8; DEK_LEN];
        for i in 0..DEK_LEN {
            dek[i] = ciphertext[i] ^ mask[i];
        }
        let expected_siv = derive_wrap_siv(kek, &wrapped.key_id, &dek);
        if !ct_eq(&expected_siv, &siv) {
            zeroize_bytes(&mut dek);
            return Err(SecurityError::Crypto(
                "wrapped DEK authentication tag mismatch".to_owned(),
            ));
        }
        Ok(dek)
    }
}

fn build_wrap_domain_input(domain: &[u8], key_id: &str, parts: &[&[u8]]) -> Vec<u8> {
    let extra: usize = parts.iter().map(|p| p.len()).sum();
    let mut input = Vec::with_capacity(domain.len() + 8 + key_id.len() + extra);
    input.extend_from_slice(domain);
    input.extend_from_slice(&(key_id.len() as u64).to_be_bytes());
    input.extend_from_slice(key_id.as_bytes());
    for part in parts {
        input.extend_from_slice(part);
    }
    input
}

fn derive_wrap_siv(
    kek: &[u8; DEK_LEN],
    key_id: &str,
    plaintext_dek: &[u8; DEK_LEN],
) -> [u8; WRAP_TAG_LEN] {
    let input = build_wrap_domain_input(b"strata-kek-siv-v2:", key_id, &[plaintext_dek]);
    hmac_sha256(kek, &input)
}

fn derive_wrap_mask(kek: &[u8; DEK_LEN], key_id: &str, siv: &[u8; WRAP_TAG_LEN]) -> [u8; DEK_LEN] {
    let input = build_wrap_domain_input(b"strata-kek-mask-v2:", key_id, &[siv]);
    hmac_sha256(kek, &input)
}
