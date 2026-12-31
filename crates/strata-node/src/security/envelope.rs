//! KMS-agnostic envelope encryption (`KeyManagementService`, `LocalStaticKms`, `EnvelopeCipher`)
//! for client-managed keys across AWS KMS, GCP KMS, Azure Key Vault, and `HashiCorp` Vault
//! (`docs/security.md`).

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::SecurityError;
use super::jwt::{ct_eq, hmac_sha256};

/// 4-byte magic prefix for StrataDB envelope-encrypted payloads (`"STEN"`).
pub const ENVELOPE_MAGIC: [u8; 4] = *b"STEN";

/// Envelope binary framing format version.
pub const ENVELOPE_VERSION: u8 = 1;

/// Data Encryption Key length in bytes (256-bit).
pub const DEK_LEN: usize = 32;

/// Per-object encryption nonce length in bytes (96-bit).
pub const NONCE_LEN: usize = 12;

const TAG_LEN: usize = 32;
const MAX_KEY_ID_LEN: usize = 256;
const MAX_WRAPPED_DEK_LEN: usize = 4096;

/// Opaque DEK wrapped under a KMS Key Encryption Key (`key_id`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WrappedDek {
    pub key_id: String,
    pub wrapped_key: Vec<u8>,
}

/// Cloud-agnostic KMS seam for wrapping and unwrapping 256-bit Data Encryption Keys.
///
/// External adapters (AWS KMS, GCP Cloud KMS, Azure Key Vault, `HashiCorp` Vault) implement
/// only this 2-method trait; all envelope framing and authenticated encryption stay in
/// [`EnvelopeCipher`].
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

/// Deterministic local/testing KMS holding named 256-bit Key Encryption Keys (supports rotation).
#[derive(Clone, Debug, Default)]
pub struct LocalStaticKms {
    keks: BTreeMap<String, [u8; DEK_LEN]>,
}

impl LocalStaticKms {
    /// Creates an empty [`LocalStaticKms`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            keks: BTreeMap::new(),
        }
    }

    /// Registers or rotates a named 256-bit KEK (`key_id -> kek`).
    pub fn insert_key(&mut self, key_id: impl Into<String>, kek: [u8; DEK_LEN]) {
        self.keks.insert(key_id.into(), kek);
    }
}

impl KeyManagementService for LocalStaticKms {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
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
        let mut wrapped_key = Vec::with_capacity(TAG_LEN + DEK_LEN);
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
        if wrapped.wrapped_key.len() != TAG_LEN + DEK_LEN {
            return Err(SecurityError::Crypto(
                "invalid wrapped DEK length".to_owned(),
            ));
        }
        let siv: [u8; TAG_LEN] = wrapped.wrapped_key[..TAG_LEN]
            .try_into()
            .map_err(|_| SecurityError::Crypto("invalid wrapped DEK SIV".to_owned()))?;
        let ciphertext = &wrapped.wrapped_key[TAG_LEN..];
        let mask = derive_wrap_mask(kek, &wrapped.key_id, &siv);
        let mut dek = [0_u8; DEK_LEN];
        for i in 0..DEK_LEN {
            dek[i] = ciphertext[i] ^ mask[i];
        }
        let expected_siv = derive_wrap_siv(kek, &wrapped.key_id, &dek);
        if !ct_eq(&expected_siv, &siv) {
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
) -> [u8; TAG_LEN] {
    let input = build_wrap_domain_input(b"strata-kek-siv-v2:", key_id, &[plaintext_dek]);
    hmac_sha256(kek, &input)
}

fn derive_wrap_mask(kek: &[u8; DEK_LEN], key_id: &str, siv: &[u8; TAG_LEN]) -> [u8; DEK_LEN] {
    let input = build_wrap_domain_input(b"strata-kek-mask-v2:", key_id, &[siv]);
    hmac_sha256(kek, &input)
}

/// Pure-Rust Encrypt-then-MAC envelope cipher backed by any [`KeyManagementService`].
///
/// Binary layout:
/// - `0..4`   magic `"STEN"`
/// - `4`      version (`1`)
/// - `5..7`   `key_id_len` (`u16` BE)
/// - `..`     `key_id` UTF-8 bytes
/// - `..+2`   `wrapped_dek_len` (`u16` BE)
/// - `..`     `wrapped_dek` bytes
/// - `..+12`  `nonce` bytes
/// - `..+N`   `ciphertext` bytes
/// - `..+32`  HMAC-SHA256 tag over `(header_bytes || aad || ciphertext)` using derived MAC subkey
pub struct EnvelopeCipher<K: KeyManagementService> {
    kms: K,
}

impl<K: KeyManagementService> EnvelopeCipher<K> {
    /// Creates an [`EnvelopeCipher`] wrapping `kms`.
    #[must_use]
    pub const fn new(kms: K) -> Self {
        Self { kms }
    }

    /// Returns a reference to the underlying KMS implementation.
    #[must_use]
    pub const fn kms(&self) -> &K {
        &self.kms
    }

    /// Encrypts `plaintext` using caller-provided deterministic/CSPRNG `dek` and `nonce`,
    /// binding `aad` (e.g. object path) into the authentication tag.
    pub fn encrypt(
        &self,
        key_id: &str,
        dek: &[u8; DEK_LEN],
        nonce: &[u8; NONCE_LEN],
        aad: &[u8],
        plaintext: &[u8],
    ) -> Result<Bytes, SecurityError> {
        if key_id.is_empty() || key_id.len() > MAX_KEY_ID_LEN {
            return Err(SecurityError::InvalidConfig(format!(
                "invalid KMS key_id length {}",
                key_id.len()
            )));
        }
        let wrapped = self.kms.wrap_dek(key_id, dek)?;
        if wrapped.wrapped_key.len() > MAX_WRAPPED_DEK_LEN {
            return Err(SecurityError::Crypto(
                "wrapped DEK exceeds maximum length".to_owned(),
            ));
        }
        let key_id_len = u16::try_from(wrapped.key_id.len())
            .map_err(|_| SecurityError::Crypto("key_id length overflow".to_owned()))?;
        let wrapped_len = u16::try_from(wrapped.wrapped_key.len())
            .map_err(|_| SecurityError::Crypto("wrapped_key length overflow".to_owned()))?;

        let (enc_key, mac_key) = derive_subkeys(dek);
        let ciphertext = apply_keystream(&enc_key, nonce, plaintext);

        let header_cap =
            4 + 1 + 2 + wrapped.key_id.len() + 2 + wrapped.wrapped_key.len() + NONCE_LEN;
        let mut out = BytesMut::with_capacity(header_cap + ciphertext.len() + TAG_LEN);
        out.put_slice(&ENVELOPE_MAGIC);
        out.put_u8(ENVELOPE_VERSION);
        out.put_u16(key_id_len);
        out.put_slice(wrapped.key_id.as_bytes());
        out.put_u16(wrapped_len);
        out.put_slice(&wrapped.wrapped_key);
        out.put_slice(nonce);
        let header_len = out.len();
        out.put_slice(&ciphertext);

        let tag = compute_envelope_tag(&mac_key, &out[..header_len], aad, &ciphertext);
        out.put_slice(&tag);
        Ok(out.freeze())
    }

    /// Decrypts and authenticates an envelope framed by [`Self::encrypt`], returning `(key_id, plaintext)`.
    pub fn decrypt(&self, aad: &[u8], envelope: &[u8]) -> Result<(String, Bytes), SecurityError> {
        if envelope.len() < 4 + 1 + 2 + 2 + NONCE_LEN + TAG_LEN {
            return Err(SecurityError::Crypto("truncated envelope".to_owned()));
        }
        if envelope[..4] != ENVELOPE_MAGIC || envelope[4] != ENVELOPE_VERSION {
            return Err(SecurityError::Crypto(
                "invalid envelope magic or version".to_owned(),
            ));
        }
        let (key_id, rest) = read_u16_slice(&envelope[5..], MAX_KEY_ID_LEN)?;
        let key_id_str = std::str::from_utf8(key_id)
            .map_err(|_| SecurityError::Crypto("non-UTF-8 key_id in envelope".to_owned()))?
            .to_owned();
        let (wrapped_key, rest) = read_u16_slice(rest, MAX_WRAPPED_DEK_LEN)?;
        if rest.len() < NONCE_LEN + TAG_LEN {
            return Err(SecurityError::Crypto("truncated envelope body".to_owned()));
        }
        let nonce: [u8; NONCE_LEN] = rest[..NONCE_LEN]
            .try_into()
            .map_err(|_| SecurityError::Crypto("invalid nonce".to_owned()))?;
        let body_and_tag = &rest[NONCE_LEN..];
        let ciphertext_len = body_and_tag.len() - TAG_LEN;
        let ciphertext = &body_and_tag[..ciphertext_len];
        let tag = &body_and_tag[ciphertext_len..];
        let header_len = envelope.len() - ciphertext_len - TAG_LEN;

        let dek = self.kms.unwrap_dek(&WrappedDek {
            key_id: key_id_str.clone(),
            wrapped_key: wrapped_key.to_vec(),
        })?;
        let (enc_key, mac_key) = derive_subkeys(&dek);
        let expected_tag = compute_envelope_tag(&mac_key, &envelope[..header_len], aad, ciphertext);
        if !ct_eq(&expected_tag, tag) {
            return Err(SecurityError::Crypto(
                "envelope authentication tag mismatch".to_owned(),
            ));
        }
        let plaintext = apply_keystream(&enc_key, &nonce, ciphertext);
        Ok((key_id_str, Bytes::from(plaintext)))
    }
}

fn read_u16_slice(buf: &[u8], max_len: usize) -> Result<(&[u8], &[u8]), SecurityError> {
    if buf.len() < 2 {
        return Err(SecurityError::Crypto("truncated length prefix".to_owned()));
    }
    let len = usize::from(u16::from_be_bytes([buf[0], buf[1]]));
    if len > max_len || buf.len() < 2 + len {
        return Err(SecurityError::Crypto("invalid field length".to_owned()));
    }
    Ok((&buf[2..2 + len], &buf[2 + len..]))
}

fn derive_subkeys(dek: &[u8; DEK_LEN]) -> ([u8; DEK_LEN], [u8; DEK_LEN]) {
    let enc = hmac_sha256(dek, b"strata-envelope-enc-v1");
    let mac = hmac_sha256(dek, b"strata-envelope-mac-v1");
    (enc, mac)
}

fn apply_keystream(enc_key: &[u8; DEK_LEN], nonce: &[u8; NONCE_LEN], input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len());
    let mut counter = 0_u64;
    for chunk in input.chunks(32) {
        let mut h = Sha256::new();
        h.update(enc_key);
        h.update(nonce);
        h.update(counter.to_be_bytes());
        let block = h.finalize();
        for (i, &b) in chunk.iter().enumerate() {
            out.push(b ^ block[i]);
        }
        counter = counter.saturating_add(1);
    }
    out
}

fn compute_envelope_tag(
    mac_key: &[u8; DEK_LEN],
    header: &[u8],
    aad: &[u8],
    ciphertext: &[u8],
) -> [u8; TAG_LEN] {
    let mut mac_data = Vec::with_capacity(header.len() + aad.len() + ciphertext.len() + 16);
    mac_data.extend_from_slice(&(header.len() as u64).to_be_bytes());
    mac_data.extend_from_slice(header);
    mac_data.extend_from_slice(&(aad.len() as u64).to_be_bytes());
    mac_data.extend_from_slice(aad);
    mac_data.extend_from_slice(ciphertext);
    hmac_sha256(mac_key, &mac_data)
}
