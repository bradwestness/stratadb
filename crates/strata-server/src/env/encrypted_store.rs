//! Transparent KMS envelope-encryption wrapper around any non-recursive [`ObjectStore`]
//! (`[network.security.kms]`, `docs/security.md`).

use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use ring::rand::{SecureRandom, SystemRandom};
use strata_cloud::CloudObjectStore;
use strata_host::FilesystemObjectStore;
use strata_node::security::{DEK_LEN, EnvelopeCipher, LocalStaticKms, NONCE_LEN};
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
/// wrapped by [`LocalStaticKms`] and authenticated with the object path as AAD.
pub struct EncryptedObjectStore {
    inner: PlainObjectStore,
    cipher: Arc<EnvelopeCipher<LocalStaticKms>>,
    key_id: String,
    rng: SystemRandom,
}

impl EncryptedObjectStore {
    /// Wraps `inner` with KMS envelope encryption using `key_id` and `kms`.
    #[must_use]
    pub fn new(inner: PlainObjectStore, key_id: String, kms: LocalStaticKms) -> Self {
        Self {
            inner,
            cipher: Arc::new(EnvelopeCipher::new(kms)),
            key_id,
            rng: SystemRandom::new(),
        }
    }

    fn encrypt_body(&self, path: &ObjectPath, plaintext: &[u8]) -> Result<Bytes, StoreError> {
        let mut dek = [0_u8; DEK_LEN];
        let mut nonce = [0_u8; NONCE_LEN];
        self.rng
            .fill(&mut dek)
            .map_err(|_| StoreError::Unavailable("CSPRNG failed generating DEK".to_owned()))?;
        self.rng
            .fill(&mut nonce)
            .map_err(|_| StoreError::Unavailable("CSPRNG failed generating nonce".to_owned()))?;
        self.cipher
            .encrypt(
                &self.key_id,
                &dek,
                &nonce,
                path.as_str().as_bytes(),
                plaintext,
            )
            .map_err(|e| StoreError::Invalid(format!("KMS envelope encrypt failed: {e}")))
    }

    fn decrypt_object(
        &self,
        path: &ObjectPath,
        mut obj: Object,
        requested_range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        let (_key_id, plain) = self
            .cipher
            .decrypt(path.as_str().as_bytes(), &obj.bytes)
            .map_err(|e| StoreError::Corrupt {
                path: path.clone(),
                reason: format!("KMS envelope decrypt failed: {e}"),
            })?;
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
        self.decrypt_object(path, obj, range)
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        let obj = self.inner.get_for_readback(path, None).await?;
        self.decrypt_object(path, obj, range)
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
        let encrypted = self.encrypt_body(path, &body)?;
        self.inner.put(path, encrypted, mode).await
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        let encrypted = self.encrypt_body(path, &body).map_err(A::Error::from)?;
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
        let encrypted = self.encrypt_body(path, &body)?;
        self.inner.put_background(path, encrypted, mode).await
    }

    async fn put_admitted_background<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        let encrypted = self.encrypt_body(path, &body).map_err(A::Error::from)?;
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
mod tests {
    use super::*;

    fn make_store() -> EncryptedObjectStore {
        let mut kms = LocalStaticKms::new();
        kms.insert_key("kek-1", [0x5A_u8; DEK_LEN]);
        EncryptedObjectStore::new(
            PlainObjectStore::Memory(MemoryObjectStore::default()),
            "kek-1".to_owned(),
            kms,
        )
    }

    #[tokio::test]
    async fn rejects_unencrypted_plaintext_and_magic_bit_flip_as_corrupt() {
        let enc = make_store();
        let p_plain = ObjectPath::parse("gen-1/partitions/p0/head.json").unwrap();
        enc.inner
            .put(
                &p_plain,
                Bytes::from_static(b"{\"forged\":true}"),
                PutMode::Create,
            )
            .await
            .unwrap();
        assert!(matches!(
            enc.get(&p_plain, None).await,
            Err(StoreError::Corrupt { .. })
        ));
        assert!(matches!(
            enc.get_for_readback(&p_plain, Some(ByteRange { start: 0, end: 4 }))
                .await,
            Err(StoreError::Corrupt { .. })
        ));

        let p_enc = ObjectPath::parse("gen-1/partitions/p0/data.bin").unwrap();
        let stored = enc
            .put(
                &p_enc,
                Bytes::from_static(b"hello encrypted"),
                PutMode::Create,
            )
            .await
            .unwrap();
        let slice = enc
            .get(&p_enc, Some(ByteRange { start: 6, end: 15 }))
            .await
            .unwrap();
        assert_eq!(slice.bytes.as_ref(), b"encrypted");

        let mut raw = enc.inner.get(&p_enc, None).await.unwrap().bytes.to_vec();
        raw[0] ^= 0x01;
        enc.inner
            .put(&p_enc, Bytes::from(raw), PutMode::Update(stored.token))
            .await
            .unwrap();
        assert!(matches!(
            enc.get(&p_enc, None).await,
            Err(StoreError::Corrupt { .. })
        ));
    }
}
