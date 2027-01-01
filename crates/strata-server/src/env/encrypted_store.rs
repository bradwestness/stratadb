//! Transparent KMS chunked `AES-256-GCM` envelope-encryption wrapper around any non-recursive
//! [`ObjectStore`] (`[network.security.kms]`, `specs/formats.md` §3.5).

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use ring::rand::{SecureRandom, SystemRandom};
use strata_node::security::{
    DEFAULT_CHUNK_SIZE, DEK_LEN, EnvelopeCipher, EnvelopeHeader, KeyManagementService,
    MAX_ENVELOPE_HEADER_BYTES, NONCE_LEN, SecurityError, TAG_LEN, zeroize_bytes,
};
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutAdmission, PutMode, Redundancy, StoreError, Stored,
};

pub use super::plain_store::PlainObjectStore;

/// Upper bound on an encrypted object fetched in a single whole-object read (`68 MiB`, covering
/// the `64 MiB` max SST plus `STEN` header and per-chunk GCM tags).
const MAX_ENCRYPTED_OBJECT_BYTES: u64 = 68 * 1024 * 1024;

/// Initial prefix fetched on ranged reads (`64 KiB + 512 B` so any `<= 64 KiB` object completes
/// in a single backing-store GET while large SST range reads avoid downloading the full table).
const INITIAL_RANGE_READ_BYTES: u64 = (DEFAULT_CHUNK_SIZE as u64) + 512;

/// Initial prefix fetched on `head()` to read exact `plaintext_len` from the `STEN` header.
const INITIAL_HEAD_READ_BYTES: u64 = 512;

/// Object-store decorator encrypting every written object with a fresh per-object 256-bit DEK
/// wrapped by any [`KeyManagementService`] (local static or cloud KMS) and authenticated with
/// the object path as AAD.
///
/// - `get(path, Some(range))` decrypts only the overlapping `STEN` chunks (`O(range)` I/O).
/// - `head(path)` reads the `STEN` header and reports exact plaintext byte length in `ObjectMeta.size`.
/// - `list*()` delegates directly to the backing store's listing API and reports stored object sizes.
pub struct EncryptedObjectStore {
    inner: PlainObjectStore,
    cipher: Arc<EnvelopeCipher<Arc<dyn KeyManagementService>>>,
    key_id: String,
    rng: Arc<SystemRandom>,
}

impl EncryptedObjectStore {
    /// Wraps `inner` with KMS envelope encryption using `key_id` and `kms`.
    #[must_use]
    pub fn new<K: KeyManagementService + 'static>(
        inner: PlainObjectStore,
        key_id: String,
        kms: K,
    ) -> Self {
        Self::from_arc(inner, key_id, Arc::new(kms))
    }

    /// Wraps `inner` with a dynamically dispatched [`KeyManagementService`] provider,
    /// restricting decryption to `key_id` by default.
    #[must_use]
    pub fn from_arc(
        inner: PlainObjectStore,
        key_id: String,
        kms: Arc<dyn KeyManagementService>,
    ) -> Self {
        let allowed = BTreeSet::from([key_id.clone()]);
        Self::from_arc_with_allowed_key_ids(inner, key_id, kms, allowed)
    }

    /// Wraps `inner` with a dynamically dispatched [`KeyManagementService`] provider and an
    /// explicit trusted `allowed_decrypt_key_ids` set (always including `key_id`).
    #[must_use]
    pub fn from_arc_with_allowed_key_ids(
        inner: PlainObjectStore,
        key_id: String,
        kms: Arc<dyn KeyManagementService>,
        mut allowed_decrypt_key_ids: BTreeSet<String>,
    ) -> Self {
        allowed_decrypt_key_ids.insert(key_id.clone());
        Self {
            inner,
            cipher: Arc::new(
                EnvelopeCipher::new(kms).with_allowed_decrypt_key_ids(allowed_decrypt_key_ids),
            ),
            key_id,
            rng: Arc::new(SystemRandom::new()),
        }
    }

    /// Returns `true` if the backing store beneath envelope encryption is a local filesystem store.
    #[must_use]
    pub(crate) const fn is_filesystem(&self) -> bool {
        self.inner.as_filesystem().is_some()
    }

    /// Returns `true` if the backing store beneath envelope encryption is a cloud object store.
    #[must_use]
    pub(crate) const fn is_cloud(&self) -> bool {
        self.inner.is_cloud()
    }

    async fn encrypt_body(&self, path: &ObjectPath, plaintext: Bytes) -> Result<Bytes, StoreError> {
        let cipher = Arc::clone(&self.cipher);
        let rng = Arc::clone(&self.rng);
        let key_id = self.key_id.clone();
        let aad = path.as_str().as_bytes().to_vec();
        tokio::task::spawn_blocking(move || {
            let mut dek = [0_u8; DEK_LEN];
            let mut nonce = [0_u8; NONCE_LEN];
            rng.fill(&mut dek)
                .map_err(|_| StoreError::Unavailable("CSPRNG failed generating DEK".to_owned()))?;
            rng.fill(&mut nonce).map_err(|_| {
                zeroize_bytes(&mut dek);
                StoreError::Unavailable("CSPRNG failed generating nonce".to_owned())
            })?;
            let res = cipher.encrypt(&key_id, &dek, &nonce, &aad, &plaintext);
            zeroize_bytes(&mut dek);
            res.map_err(map_encrypt_error)
        })
        .await
        .map_err(|e| StoreError::Unavailable(format!("KMS encrypt task failed: {e}")))?
    }

    async fn inner_get(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
        for_readback: bool,
    ) -> Result<Object, StoreError> {
        if for_readback {
            self.inner.get_for_readback(path, range).await
        } else {
            self.inner.get(path, range).await
        }
    }

    async fn get_full(&self, path: &ObjectPath, for_readback: bool) -> Result<Object, StoreError> {
        let obj = self
            .inner_get(path, Some(0..MAX_ENCRYPTED_OBJECT_BYTES + 1), for_readback)
            .await?;
        if obj.bytes.len() as u64 > MAX_ENCRYPTED_OBJECT_BYTES {
            return Err(StoreError::Corrupt {
                path: path.clone(),
                reason: format!(
                    "encrypted object exceeds {MAX_ENCRYPTED_OBJECT_BYTES} byte safety bound"
                ),
            });
        }
        let cipher = Arc::clone(&self.cipher);
        let aad = path.as_str().as_bytes().to_vec();
        let path_clone = path.clone();
        let ciphertext = obj.bytes;
        let plain = tokio::task::spawn_blocking(move || {
            let (_key_id, plain) = cipher
                .decrypt(&aad, &ciphertext)
                .map_err(|e| map_decrypt_error(&path_clone, e))?;
            Ok::<Bytes, StoreError>(plain)
        })
        .await
        .map_err(|e| StoreError::Unavailable(format!("KMS decrypt task failed: {e}")))??;
        Ok(Object {
            bytes: plain,
            token: obj.token,
            server_time: obj.server_time,
        })
    }

    async fn load_header_prefix(
        &self,
        path: &ObjectPath,
        initial_bytes: u64,
        fallback_bytes: u64,
        for_readback: bool,
    ) -> Result<(Object, EnvelopeHeader), StoreError> {
        let mut obj = self
            .inner_get(path, Some(0..initial_bytes), for_readback)
            .await?;
        let header = match EnvelopeHeader::parse(&obj.bytes) {
            Ok(h) => h,
            Err(_)
                if fallback_bytes > initial_bytes && (obj.bytes.len() as u64) == initial_bytes =>
            {
                obj = self
                    .inner_get(path, Some(0..fallback_bytes), for_readback)
                    .await?;
                EnvelopeHeader::parse(&obj.bytes).map_err(|e| map_decrypt_error(path, e))?
            }
            Err(e) => return Err(map_decrypt_error(path, e)),
        };
        Ok((obj, header))
    }

    async fn get_ranged(
        &self,
        path: &ObjectPath,
        range: ByteRange,
        for_readback: bool,
    ) -> Result<Object, StoreError> {
        for _attempt in 0..2_u8 {
            let (prefix_obj, header) = self
                .load_header_prefix(
                    path,
                    INITIAL_RANGE_READ_BYTES,
                    MAX_ENVELOPE_HEADER_BYTES as u64 + TAG_LEN as u64,
                    for_readback,
                )
                .await?;
            let (chunk_range, enc_byte_range) = header
                .chunk_range_for_plaintext(range.start, range.end)
                .map_err(|e| map_decrypt_error(path, e))?;
            let enc_span = enc_byte_range.end.saturating_sub(enc_byte_range.start);
            if enc_span > MAX_ENCRYPTED_OBJECT_BYTES {
                return Err(StoreError::Invalid(format!(
                    "ranged read span {enc_span} exceeds {MAX_ENCRYPTED_OBJECT_BYTES} bytes"
                )));
            }
            let header_bytes = prefix_obj.bytes.slice(0..header.header_len);
            let Some(encoded_chunks) = self
                .fetch_encoded_chunks(path, &prefix_obj, enc_byte_range, for_readback)
                .await?
            else {
                continue;
            };
            let cipher = Arc::clone(&self.cipher);
            let aad = path.as_str().as_bytes().to_vec();
            let path_clone = path.clone();
            let header_clone = header.clone();
            let first_chunk_plain_start = chunk_range.start * u64::from(header.chunk_size);
            let chunk_plain = tokio::task::spawn_blocking(move || {
                cipher
                    .decrypt_chunks(
                        &header_clone,
                        &header_bytes,
                        &aad,
                        chunk_range,
                        &encoded_chunks,
                    )
                    .map_err(|e| map_decrypt_error(&path_clone, e))
            })
            .await
            .map_err(|e| StoreError::Unavailable(format!("KMS decrypt task failed: {e}")))??;
            let sliced = slice_decrypted_chunks(
                &chunk_plain,
                first_chunk_plain_start,
                header.plaintext_len,
                range,
            );
            return Ok(Object {
                bytes: sliced,
                token: prefix_obj.token,
                server_time: prefix_obj.server_time,
            });
        }
        Err(StoreError::Unavailable(format!(
            "concurrent object overwrite during ranged encrypted read of {}",
            path.as_str()
        )))
    }

    async fn fetch_encoded_chunks(
        &self,
        path: &ObjectPath,
        prefix_obj: &Object,
        enc_byte_range: ByteRange,
        for_readback: bool,
    ) -> Result<Option<Bytes>, StoreError> {
        if enc_byte_range.end <= prefix_obj.bytes.len() as u64 {
            let start = usize::try_from(enc_byte_range.start)
                .map_err(|_| StoreError::Invalid("encrypted range start overflow".to_owned()))?;
            let end = usize::try_from(enc_byte_range.end)
                .map_err(|_| StoreError::Invalid("encrypted range end overflow".to_owned()))?;
            return Ok(Some(prefix_obj.bytes.slice(start..end)));
        }
        let fetched = self
            .inner_get(path, Some(enc_byte_range), for_readback)
            .await?;
        if fetched.token != prefix_obj.token {
            return Ok(None);
        }
        Ok(Some(fetched.bytes))
    }
}

fn slice_decrypted_chunks(
    chunk_plain: &Bytes,
    first_chunk_plain_start: u64,
    total_plain_len: u64,
    range: ByteRange,
) -> Bytes {
    let clipped_start = range.start.min(total_plain_len);
    let clipped_end = range.end.min(total_plain_len);
    if clipped_start >= clipped_end {
        return Bytes::new();
    }
    let rel_start = usize::try_from(clipped_start.saturating_sub(first_chunk_plain_start))
        .unwrap_or(chunk_plain.len())
        .min(chunk_plain.len());
    let rel_end = usize::try_from(clipped_end.saturating_sub(first_chunk_plain_start))
        .unwrap_or(chunk_plain.len())
        .min(chunk_plain.len());
    if rel_start >= rel_end {
        Bytes::new()
    } else {
        chunk_plain.slice(rel_start..rel_end)
    }
}

fn map_encrypt_error(err: SecurityError) -> StoreError {
    match err {
        SecurityError::Transient(msg) => StoreError::Unavailable(msg),
        other => StoreError::Invalid(format!("KMS envelope encrypt failed: {other}")),
    }
}

fn map_decrypt_error(path: &ObjectPath, err: SecurityError) -> StoreError {
    match err {
        SecurityError::Transient(msg) => StoreError::Unavailable(msg),
        other => StoreError::Corrupt {
            path: path.clone(),
            reason: format!("KMS envelope decrypt failed: {other}"),
        },
    }
}

impl ObjectStore for EncryptedObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match range {
            None => self.get_full(path, false).await,
            Some(r) => self.get_ranged(path, r, false).await,
        }
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        match range {
            None => self.get_full(path, true).await,
            Some(r) => self.get_ranged(path, r, true).await,
        }
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let (obj, header) = self
            .load_header_prefix(
                path,
                INITIAL_HEAD_READ_BYTES,
                MAX_ENVELOPE_HEADER_BYTES as u64,
                false,
            )
            .await?;
        Ok(ObjectMeta {
            path: path.clone(),
            size: header.plaintext_len,
            token: obj.token,
            server_time: obj.server_time,
        })
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let encrypted = self.encrypt_body(path, body).await?;
        self.inner.put(path, encrypted, mode).await
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        let encrypted = self
            .encrypt_body(path, body)
            .await
            .map_err(A::Error::from)?;
        self.inner
            .put_admitted(path, encrypted, mode, admission)
            .await
    }

    async fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let encrypted = self.encrypt_body(path, body).await?;
        self.inner.put_background(path, encrypted, mode).await
    }

    async fn put_admitted_background<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        let encrypted = self
            .encrypt_body(path, body)
            .await
            .map_err(A::Error::from)?;
        self.inner
            .put_admitted_background(path, encrypted, mode, admission)
            .await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list_for_readback(prefix, start_after).await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        self.inner
            .list_child_objects_page(prefix, continuation, limit)
            .await
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        self.inner
            .list_child_objects_page_for_readback(prefix, continuation, limit)
            .await
    }

    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        for_readback: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        self.inner.child_object_listing(prefix, limit, for_readback)
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        self.inner.list_child_prefixes(prefix).await
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        self.inner
            .list_child_prefixes_page(prefix, continuation)
            .await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[cfg(test)]
mod tests;
