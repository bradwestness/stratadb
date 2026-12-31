//! Transparent KMS envelope-encryption wrapper around any non-recursive [`ObjectStore`]
//! (`[network.security.kms]`, `docs/security.md`).

use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use ring::rand::{SecureRandom, SystemRandom};
use strata_cloud::CloudObjectStore;
use strata_host::FilesystemObjectStore;
use strata_node::security::{DEK_LEN, EnvelopeCipher, KeyManagementService, NONCE_LEN};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutAdmission, PutMode, Redundancy, StoreError, Stored,
};

/// Non-recursive concrete backing store wrapped by [`EncryptedObjectStore`].
pub enum PlainObjectStore {
    Filesystem(FilesystemObjectStore),
    Memory(MemoryObjectStore),
    Cloud(CloudObjectStore),
}

impl PlainObjectStore {
    /// Returns the underlying local filesystem store if backed by local filesystem storage.
    #[must_use]
    pub(crate) const fn as_filesystem(&self) -> Option<&FilesystemObjectStore> {
        match self {
            Self::Filesystem(s) => Some(s),
            Self::Memory(_) | Self::Cloud(_) => None,
        }
    }

    /// Returns `true` if backed directly by a cloud object store adapter.
    #[must_use]
    pub(crate) const fn is_cloud(&self) -> bool {
        matches!(self, Self::Cloud(_))
    }
}

impl ObjectStore for PlainObjectStore {
    fn redundancy(&self) -> Redundancy {
        match self {
            Self::Filesystem(s) => s.redundancy(),
            Self::Memory(s) => s.redundancy(),
            Self::Cloud(s) => s.redundancy(),
        }
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(s) => s.get(path, range).await,
            Self::Memory(s) => s.get(path, range).await,
            Self::Cloud(s) => s.get(path, range).await,
        }
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(s) => s.get_for_readback(path, range).await,
            Self::Memory(s) => s.get_for_readback(path, range).await,
            Self::Cloud(s) => s.get_for_readback(path, range).await,
        }
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        match self {
            Self::Filesystem(s) => s.head(path).await,
            Self::Memory(s) => s.head(path).await,
            Self::Cloud(s) => s.head(path).await,
        }
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Filesystem(s) => s.put(path, body, mode).await,
            Self::Memory(s) => s.put(path, body, mode).await,
            Self::Cloud(s) => s.put(path, body, mode).await,
        }
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        match self {
            Self::Filesystem(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Memory(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Cloud(s) => s.put_admitted(path, body, mode, admission).await,
        }
    }

    async fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Filesystem(s) => s.put_background(path, body, mode).await,
            _ => self.put(path, body, mode).await,
        }
    }

    async fn put_admitted_background<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        match self {
            Self::Filesystem(s) => s.put_admitted_background(path, body, mode, admission).await,
            _ => self.put_admitted(path, body, mode, admission).await,
        }
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list(prefix, start_after).await,
            Self::Memory(s) => s.list(prefix, start_after).await,
            Self::Cloud(s) => s.list(prefix, start_after).await,
        }
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_for_readback(prefix, start_after).await,
            _ => self.list(prefix, start_after).await,
        }
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_objects_page(prefix, continuation, limit).await,
            Self::Memory(s) => s.list_child_objects_page(prefix, continuation, limit).await,
            Self::Cloud(s) => s.list_child_objects_page(prefix, continuation, limit).await,
        }
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(s) => {
                s.list_child_objects_page_for_readback(prefix, continuation, limit)
                    .await
            }
            _ => {
                self.list_child_objects_page(prefix, continuation, limit)
                    .await
            }
        }
    }

    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        for_readback: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        match self {
            Self::Filesystem(s) => s.child_object_listing(prefix, limit, for_readback),
            Self::Memory(s) => s.child_object_listing(prefix, limit, for_readback),
            Self::Cloud(s) => s.child_object_listing(prefix, limit, for_readback),
        }
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_prefixes(prefix).await,
            Self::Memory(s) => s.list_child_prefixes(prefix).await,
            Self::Cloud(s) => s.list_child_prefixes(prefix).await,
        }
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Memory(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Cloud(s) => s.list_child_prefixes_page(prefix, continuation).await,
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Filesystem(s) => s.delete(path).await,
            Self::Memory(s) => s.delete(path).await,
            Self::Cloud(s) => s.delete(path).await,
        }
    }
}

/// Object-store decorator encrypting every written object with a fresh per-object 256-bit DEK
/// wrapped by any [`KeyManagementService`] (local static or cloud KMS) and authenticated with
/// the object path as AAD.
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

    /// Wraps `inner` with a dynamically dispatched [`KeyManagementService`] provider.
    #[must_use]
    pub fn from_arc(
        inner: PlainObjectStore,
        key_id: String,
        kms: Arc<dyn KeyManagementService>,
    ) -> Self {
        Self {
            inner,
            cipher: Arc::new(EnvelopeCipher::new(kms)),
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
                StoreError::Unavailable("CSPRNG failed generating nonce".to_owned())
            })?;
            cipher
                .encrypt(&key_id, &dek, &nonce, &aad, &plaintext)
                .map_err(|e| StoreError::Invalid(format!("KMS envelope encrypt failed: {e}")))
        })
        .await
        .map_err(|e| StoreError::Unavailable(format!("KMS encrypt task failed: {e}")))?
    }

    async fn decrypt_object(
        &self,
        path: &ObjectPath,
        mut obj: Object,
        requested_range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        let cipher = Arc::clone(&self.cipher);
        let aad = path.as_str().as_bytes().to_vec();
        let path_clone = path.clone();
        let ciphertext = obj.bytes;
        let plain = tokio::task::spawn_blocking(move || {
            let (_key_id, plain) =
                cipher
                    .decrypt(&aad, &ciphertext)
                    .map_err(|e| StoreError::Corrupt {
                        path: path_clone,
                        reason: format!("KMS envelope decrypt failed: {e}"),
                    })?;
            Ok::<Bytes, StoreError>(plain)
        })
        .await
        .map_err(|e| StoreError::Unavailable(format!("KMS decrypt task failed: {e}")))??;
        obj.bytes = apply_byte_range(path, plain, requested_range)?;
        Ok(obj)
    }
}

fn apply_byte_range(
    path: &ObjectPath,
    body: Bytes,
    range: Option<ByteRange>,
) -> Result<Bytes, StoreError> {
    let Some(range) = range else {
        return Ok(body);
    };
    let len = body.len();
    let start = usize::try_from(range.start).unwrap_or(len);
    let end = usize::try_from(range.end).unwrap_or(len).min(len);
    if start > end || start > len {
        return Err(StoreError::Invalid(format!(
            "byte range {}..{} out of bounds for {} (len {len})",
            range.start,
            range.end,
            path.as_str()
        )));
    }
    Ok(body.slice(start..end))
}

impl ObjectStore for EncryptedObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let obj = self.inner.get(path, None).await?;
        self.decrypt_object(path, obj, range).await
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        let obj = self.inner.get_for_readback(path, None).await?;
        self.decrypt_object(path, obj, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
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
