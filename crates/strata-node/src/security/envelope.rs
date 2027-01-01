//! Standard chunked `AES-256-GCM` envelope framing (`STEN` v1, `specs/formats.md` §3.5).

use std::collections::BTreeSet;
use std::ops::Range;

use bytes::{BufMut, Bytes, BytesMut};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};

use super::SecurityError;
pub use super::kms::{DEK_LEN, KeyManagementService, LocalStaticKms, WrappedDek, zeroize_bytes};

/// 4-byte magic prefix for StrataDB envelope-encrypted payloads (`"STEN"`).
pub const ENVELOPE_MAGIC: [u8; 4] = *b"STEN";

/// Envelope binary framing format version (`1` = chunked `AES-256-GCM`).
pub const ENVELOPE_VERSION: u8 = 1;

/// Per-object base nonce length in bytes (96-bit).
pub const NONCE_LEN: usize = 12;

/// `AES-256-GCM` authentication tag length per chunk in bytes (128-bit).
pub const TAG_LEN: usize = 16;

/// Default plaintext chunk size in bytes (`64 KiB`, matching SST data blocks).
pub const DEFAULT_CHUNK_SIZE: u32 = 64 * 1024;

const MIN_CHUNK_SIZE: u32 = 1;
const MAX_CHUNK_SIZE: u32 = 16 * 1024 * 1024;
const MAX_KEY_ID_LEN: usize = 256;
const MAX_WRAPPED_DEK_LEN: usize = 4096;
const FIXED_HEADER_PREFIX_LEN: usize = 4 + 1 + 4 + 8 + 2;

/// Maximum serialized byte length of a valid `STEN` v1 envelope header.
pub const MAX_ENVELOPE_HEADER_BYTES: usize =
    FIXED_HEADER_PREFIX_LEN + MAX_KEY_ID_LEN + 2 + MAX_WRAPPED_DEK_LEN + NONCE_LEN;

/// Parsed `STEN` v1 envelope header supporting O(range) chunked `AES-256-GCM` decryption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnvelopeHeader {
    pub chunk_size: u32,
    pub plaintext_len: u64,
    pub key_id: String,
    pub wrapped_key: Vec<u8>,
    pub base_nonce: [u8; NONCE_LEN],
    pub header_len: usize,
}

impl EnvelopeHeader {
    /// Parses a `STEN` v1 header from the leading bytes of an envelope.
    pub fn parse(buf: &[u8]) -> Result<Self, SecurityError> {
        if buf.len() < FIXED_HEADER_PREFIX_LEN + 2 + NONCE_LEN {
            return Err(SecurityError::Crypto(
                "truncated envelope header".to_owned(),
            ));
        }
        if buf[..4] != ENVELOPE_MAGIC || buf[4] != ENVELOPE_VERSION {
            return Err(SecurityError::Crypto(
                "invalid envelope magic or version".to_owned(),
            ));
        }
        let chunk_size = u32::from_be_bytes([buf[5], buf[6], buf[7], buf[8]]);
        if !(MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE).contains(&chunk_size) {
            return Err(SecurityError::Crypto(format!(
                "invalid envelope chunk_size {chunk_size}"
            )));
        }
        let plaintext_len = u64::from_be_bytes([
            buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15], buf[16],
        ]);
        let (key_id_bytes, rest) = read_u16_slice(&buf[17..], MAX_KEY_ID_LEN)?;
        if key_id_bytes.is_empty() {
            return Err(SecurityError::Crypto("empty key_id in envelope".to_owned()));
        }
        let key_id = std::str::from_utf8(key_id_bytes)
            .map_err(|_| SecurityError::Crypto("non-UTF-8 key_id in envelope".to_owned()))?
            .to_owned();
        let (wrapped_key, rest) = read_u16_slice(rest, MAX_WRAPPED_DEK_LEN)?;
        if wrapped_key.is_empty() {
            return Err(SecurityError::Crypto(
                "empty wrapped_dek in envelope".to_owned(),
            ));
        }
        if rest.len() < NONCE_LEN {
            return Err(SecurityError::Crypto("truncated envelope nonce".to_owned()));
        }
        let base_nonce: [u8; NONCE_LEN] = rest[..NONCE_LEN]
            .try_into()
            .map_err(|_| SecurityError::Crypto("invalid envelope nonce".to_owned()))?;
        let header_len = buf.len() - rest.len() + NONCE_LEN;
        Ok(Self {
            chunk_size,
            plaintext_len,
            key_id,
            wrapped_key: wrapped_key.to_vec(),
            base_nonce,
            header_len,
        })
    }

    /// Number of authenticated chunks in the envelope (`>= 1`, even for empty plaintext).
    #[must_use]
    pub const fn chunk_count(&self) -> u64 {
        if self.plaintext_len == 0 {
            1
        } else {
            self.plaintext_len.div_ceil(self.chunk_size as u64)
        }
    }

    /// Exact ciphertext + tag byte length of chunk `chunk_idx`.
    pub fn encoded_chunk_len(&self, chunk_idx: u64) -> Result<u64, SecurityError> {
        Ok(self
            .chunk_plaintext_len(chunk_idx)?
            .saturating_add(TAG_LEN as u64))
    }

    /// Exact plaintext byte length of chunk `chunk_idx`.
    pub fn chunk_plaintext_len(&self, chunk_idx: u64) -> Result<u64, SecurityError> {
        let count = self.chunk_count();
        if chunk_idx >= count {
            return Err(SecurityError::Crypto("chunk index out of range".to_owned()));
        }
        if self.plaintext_len == 0 {
            return Ok(0);
        }
        let cs = u64::from(self.chunk_size);
        if chunk_idx + 1 < count {
            Ok(cs)
        } else {
            let rem = self.plaintext_len % cs;
            Ok(if rem == 0 { cs } else { rem })
        }
    }

    /// Total expected serialized length of the complete envelope object in bytes.
    pub fn total_encoded_len(&self) -> Result<u64, SecurityError> {
        let tag_bytes = self
            .chunk_count()
            .checked_mul(TAG_LEN as u64)
            .ok_or_else(|| SecurityError::Crypto("envelope length overflow".to_owned()))?;
        (self.header_len as u64)
            .checked_add(self.plaintext_len)
            .and_then(|v| v.checked_add(tag_bytes))
            .ok_or_else(|| SecurityError::Crypto("envelope length overflow".to_owned()))
    }

    /// Returns `(chunk_range, encoded_byte_range)` covering plaintext range `start..end`.
    pub fn chunk_range_for_plaintext(
        &self,
        plain_start: u64,
        plain_end: u64,
    ) -> Result<(Range<u64>, Range<u64>), SecurityError> {
        let cs = u64::from(self.chunk_size);
        let enc_stride = cs + TAG_LEN as u64;
        let clipped_start = plain_start.min(self.plaintext_len);
        let clipped_end = plain_end.min(self.plaintext_len);
        let (first_chunk, last_chunk) = if clipped_start >= clipped_end {
            (0_u64, 0_u64)
        } else {
            (clipped_start / cs, (clipped_end - 1) / cs)
        };
        let byte_start =
            (self.header_len as u64)
                .checked_add(first_chunk.checked_mul(enc_stride).ok_or_else(|| {
                    SecurityError::Crypto("chunk byte offset overflow".to_owned())
                })?)
                .ok_or_else(|| SecurityError::Crypto("chunk byte offset overflow".to_owned()))?;
        let full_chunks_before_last = last_chunk - first_chunk;
        let last_len = self.encoded_chunk_len(last_chunk)?;
        let byte_len = full_chunks_before_last
            .checked_mul(enc_stride)
            .and_then(|v| v.checked_add(last_len))
            .ok_or_else(|| SecurityError::Crypto("chunk byte length overflow".to_owned()))?;
        let byte_end = byte_start
            .checked_add(byte_len)
            .ok_or_else(|| SecurityError::Crypto("chunk byte end overflow".to_owned()))?;
        Ok((first_chunk..(last_chunk + 1), byte_start..byte_end))
    }
}

/// Standard chunked `AES-256-GCM` envelope cipher backed by any [`KeyManagementService`].
pub struct EnvelopeCipher<K: KeyManagementService> {
    kms: K,
    allowed_decrypt_key_ids: Option<BTreeSet<String>>,
}

impl<K: KeyManagementService> EnvelopeCipher<K> {
    /// Creates an [`EnvelopeCipher`] wrapping `kms`.
    #[must_use]
    pub const fn new(kms: K) -> Self {
        Self {
            kms,
            allowed_decrypt_key_ids: None,
        }
    }

    /// Restricts decryption to envelope headers whose `key_id` appears in `allowed`,
    /// failing closed before invoking [`KeyManagementService::unwrap_dek`].
    #[must_use]
    pub fn with_allowed_decrypt_key_ids(mut self, allowed: BTreeSet<String>) -> Self {
        self.allowed_decrypt_key_ids = Some(allowed);
        self
    }

    /// Returns a reference to the underlying KMS implementation.
    #[must_use]
    pub const fn kms(&self) -> &K {
        &self.kms
    }

    /// Encrypts `plaintext` using `DEFAULT_CHUNK_SIZE` (`64 KiB`).
    pub fn encrypt(
        &self,
        key_id: &str,
        dek: &[u8; DEK_LEN],
        nonce: &[u8; NONCE_LEN],
        aad: &[u8],
        plaintext: &[u8],
    ) -> Result<Bytes, SecurityError> {
        self.encrypt_with_chunk_size(key_id, dek, nonce, aad, plaintext, DEFAULT_CHUNK_SIZE)
    }

    /// Encrypts `plaintext` with an explicit `chunk_size` (`1..=16_777_216`).
    pub fn encrypt_with_chunk_size(
        &self,
        key_id: &str,
        dek: &[u8; DEK_LEN],
        nonce: &[u8; NONCE_LEN],
        aad: &[u8],
        plaintext: &[u8],
        chunk_size: u32,
    ) -> Result<Bytes, SecurityError> {
        if key_id.is_empty() || key_id.len() > MAX_KEY_ID_LEN {
            return Err(SecurityError::InvalidConfig(format!(
                "invalid KMS key_id length {}",
                key_id.len()
            )));
        }
        if !(MIN_CHUNK_SIZE..=MAX_CHUNK_SIZE).contains(&chunk_size) {
            return Err(SecurityError::InvalidConfig(format!(
                "invalid envelope chunk_size {chunk_size}"
            )));
        }
        let wrapped = self.kms.wrap_dek(key_id, dek)?;
        let mut out = encode_envelope_header(&wrapped, chunk_size, plaintext.len(), nonce)?;
        let header_bytes = out.to_vec();
        let cs = chunk_size as usize;
        let chunk_count = if plaintext.is_empty() {
            1
        } else {
            plaintext.len().div_ceil(cs)
        };

        let aead_key = make_gcm_key(dek)?;
        for chunk_idx in 0..chunk_count {
            let start = chunk_idx * cs;
            let end = (start + cs).min(plaintext.len());
            let mut chunk_buf = Vec::with_capacity((end - start) + TAG_LEN);
            chunk_buf.extend_from_slice(&plaintext[start..end]);
            let is_final = chunk_idx + 1 == chunk_count;
            let chunk_aad = build_chunk_aad(&header_bytes, aad, chunk_idx as u64, is_final);
            let chunk_nonce = derive_chunk_nonce(nonce, chunk_idx as u64);
            aead_key
                .seal_in_place_append_tag(chunk_nonce, Aad::from(&chunk_aad), &mut chunk_buf)
                .map_err(|_| SecurityError::Crypto("AES-256-GCM seal failed".to_owned()))?;
            out.put_slice(&chunk_buf);
        }
        Ok(out.freeze())
    }

    /// Decrypts and authenticates a complete envelope framed by [`Self::encrypt`].
    pub fn decrypt(&self, aad: &[u8], envelope: &[u8]) -> Result<(String, Bytes), SecurityError> {
        let header = EnvelopeHeader::parse(envelope)?;
        let expected_len = header.total_encoded_len()?;
        if envelope.len() as u64 != expected_len {
            return Err(SecurityError::Crypto(format!(
                "envelope length mismatch (expected {expected_len}, got {})",
                envelope.len()
            )));
        }
        let header_bytes = &envelope[..header.header_len];
        let body = &envelope[header.header_len..];
        let plain =
            self.decrypt_chunks(&header, header_bytes, aad, 0..header.chunk_count(), body)?;
        Ok((header.key_id, plain))
    }

    /// Decrypts and authenticates a contiguous slice of chunks (`chunk_range`) fetched from storage.
    pub fn decrypt_chunks(
        &self,
        header: &EnvelopeHeader,
        header_bytes: &[u8],
        aad: &[u8],
        chunk_range: Range<u64>,
        encoded_chunks: &[u8],
    ) -> Result<Bytes, SecurityError> {
        if header_bytes.len() != header.header_len || chunk_range.start >= chunk_range.end {
            return Err(SecurityError::Crypto(
                "invalid chunk decrypt range".to_owned(),
            ));
        }
        let total_chunks = header.chunk_count();
        if chunk_range.end > total_chunks {
            return Err(SecurityError::Crypto(
                "chunk range exceeds envelope".to_owned(),
            ));
        }
        if let Some(allowed) = &self.allowed_decrypt_key_ids
            && !allowed.contains(&header.key_id)
        {
            return Err(SecurityError::Crypto(format!(
                "untrusted envelope key_id {:?}",
                header.key_id
            )));
        }
        let mut dek = self.kms.unwrap_dek(&WrappedDek {
            key_id: header.key_id.clone(),
            wrapped_key: header.wrapped_key.clone(),
        })?;
        let key_res = make_gcm_key(&dek);
        zeroize_bytes(&mut dek);
        let aead_key = key_res?;

        let mut offset = 0_usize;
        let mut out = BytesMut::new();
        for chunk_idx in chunk_range {
            let enc_len = usize::try_from(header.encoded_chunk_len(chunk_idx)?)
                .map_err(|_| SecurityError::Crypto("chunk length overflow".to_owned()))?;
            let end = offset
                .checked_add(enc_len)
                .ok_or_else(|| SecurityError::Crypto("chunk slice overflow".to_owned()))?;
            if end > encoded_chunks.len() {
                return Err(SecurityError::Crypto(
                    "truncated encrypted chunk".to_owned(),
                ));
            }
            let mut work = encoded_chunks[offset..end].to_vec();
            offset = end;
            let is_final = chunk_idx + 1 == total_chunks;
            let chunk_aad = build_chunk_aad(header_bytes, aad, chunk_idx, is_final);
            let chunk_nonce = derive_chunk_nonce(&header.base_nonce, chunk_idx);
            let plain = aead_key
                .open_in_place(chunk_nonce, Aad::from(&chunk_aad), &mut work)
                .map_err(|_| {
                    SecurityError::Crypto("AES-256-GCM authentication tag mismatch".to_owned())
                })?;
            out.extend_from_slice(plain);
        }
        if offset != encoded_chunks.len() {
            return Err(SecurityError::Crypto(
                "trailing bytes after encrypted chunks".to_owned(),
            ));
        }
        Ok(out.freeze())
    }
}

fn encode_envelope_header(
    wrapped: &WrappedDek,
    chunk_size: u32,
    plaintext_len: usize,
    nonce: &[u8; NONCE_LEN],
) -> Result<BytesMut, SecurityError> {
    if wrapped.key_id.is_empty() || wrapped.key_id.len() > MAX_KEY_ID_LEN {
        return Err(SecurityError::Crypto(format!(
            "KMS returned invalid wrapped key_id length {}",
            wrapped.key_id.len()
        )));
    }
    if wrapped.wrapped_key.is_empty() || wrapped.wrapped_key.len() > MAX_WRAPPED_DEK_LEN {
        return Err(SecurityError::Crypto(
            "wrapped DEK length out of bounds".to_owned(),
        ));
    }
    let key_id_len = u16::try_from(wrapped.key_id.len())
        .map_err(|_| SecurityError::Crypto("key_id length overflow".to_owned()))?;
    let wrapped_len = u16::try_from(wrapped.wrapped_key.len())
        .map_err(|_| SecurityError::Crypto("wrapped_key length overflow".to_owned()))?;
    let chunk_count = if plaintext_len == 0 {
        1
    } else {
        plaintext_len.div_ceil(chunk_size as usize)
    };
    let header_len =
        FIXED_HEADER_PREFIX_LEN + wrapped.key_id.len() + 2 + wrapped.wrapped_key.len() + NONCE_LEN;
    let total_cap = header_len
        .checked_add(plaintext_len)
        .and_then(|v| v.checked_add(chunk_count.saturating_mul(TAG_LEN)))
        .ok_or_else(|| SecurityError::Crypto("envelope size overflow".to_owned()))?;

    let mut out = BytesMut::with_capacity(total_cap);
    out.put_slice(&ENVELOPE_MAGIC);
    out.put_u8(ENVELOPE_VERSION);
    out.put_u32(chunk_size);
    out.put_u64(plaintext_len as u64);
    out.put_u16(key_id_len);
    out.put_slice(wrapped.key_id.as_bytes());
    out.put_u16(wrapped_len);
    out.put_slice(&wrapped.wrapped_key);
    out.put_slice(nonce);
    Ok(out)
}

fn make_gcm_key(dek: &[u8; DEK_LEN]) -> Result<LessSafeKey, SecurityError> {
    let unbound = UnboundKey::new(&AES_256_GCM, dek)
        .map_err(|_| SecurityError::Crypto("invalid AES-256-GCM key".to_owned()))?;
    Ok(LessSafeKey::new(unbound))
}

fn derive_chunk_nonce(base_nonce: &[u8; NONCE_LEN], chunk_idx: u64) -> Nonce {
    let mut nonce = *base_nonce;
    let idx_bytes = chunk_idx.to_be_bytes();
    for i in 0..8 {
        nonce[4 + i] ^= idx_bytes[i];
    }
    Nonce::assume_unique_for_key(nonce)
}

fn build_chunk_aad(header_bytes: &[u8], aad: &[u8], chunk_idx: u64, is_final: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(header_bytes.len() + aad.len() + 25);
    out.extend_from_slice(&(header_bytes.len() as u64).to_be_bytes());
    out.extend_from_slice(header_bytes);
    out.extend_from_slice(&(aad.len() as u64).to_be_bytes());
    out.extend_from_slice(aad);
    out.extend_from_slice(&chunk_idx.to_be_bytes());
    out.push(u8::from(is_final));
    out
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
