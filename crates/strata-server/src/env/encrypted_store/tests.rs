use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::security::{LocalStaticKms, WrappedDek};
use strata_substrate::memory::MemoryObjectStore;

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
    let meta = enc.head(&p_enc).await.unwrap();
    assert_eq!(meta.size, 15, "head() must report exact plaintext length");

    let slice = enc
        .get(&p_enc, Some(ByteRange { start: 6, end: 15 }))
        .await
        .unwrap();
    assert_eq!(slice.bytes.as_ref(), b"encrypted");

    // Out-of-bounds range clips cleanly to empty bytes like MemoryObjectStore / CloudObjectStore.
    let past_end = enc
        .get(
            &p_enc,
            Some(ByteRange {
                start: 100,
                end: 200,
            }),
        )
        .await
        .unwrap();
    assert!(past_end.bytes.is_empty());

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

#[tokio::test]
async fn multi_chunk_ranged_reads_and_head_size_work_across_chunk_boundaries() {
    let enc = make_store();
    // 200 KiB spans 4 x 64 KiB chunks.
    let payload: Vec<u8> = (0..200_000_usize)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let path = ObjectPath::parse("gen-1/partitions/p0/sst/large.sst").unwrap();
    enc.put(&path, Bytes::from(payload.clone()), PutMode::Create)
        .await
        .unwrap();

    let meta = enc.head(&path).await.unwrap();
    assert_eq!(meta.size, 200_000);

    // Cross-chunk range spanning chunks 1 and 2.
    let mid = enc
        .get(
            &path,
            Some(ByteRange {
                start: 65_500,
                end: 132_000,
            }),
        )
        .await
        .unwrap();
    assert_eq!(mid.bytes.as_ref(), &payload[65_500..132_000]);

    // Tail footer read in chunk 3.
    let footer = enc
        .get(
            &path,
            Some(ByteRange {
                start: 199_952,
                end: 200_000,
            }),
        )
        .await
        .unwrap();
    assert_eq!(footer.bytes.as_ref(), &payload[199_952..200_000]);
}

struct FlakyKms {
    inner: LocalStaticKms,
    fail_transient: Arc<AtomicBool>,
}

impl KeyManagementService for FlakyKms {
    fn wrap_dek(
        &self,
        key_id: &str,
        plaintext_dek: &[u8; DEK_LEN],
    ) -> Result<WrappedDek, SecurityError> {
        if self.fail_transient.load(Ordering::SeqCst) {
            return Err(SecurityError::Transient("KMS HTTP 503".to_owned()));
        }
        self.inner.wrap_dek(key_id, plaintext_dek)
    }

    fn unwrap_dek(&self, wrapped: &WrappedDek) -> Result<[u8; DEK_LEN], SecurityError> {
        if self.fail_transient.load(Ordering::SeqCst) {
            return Err(SecurityError::Transient("KMS HTTP 429".to_owned()));
        }
        self.inner.unwrap_dek(wrapped)
    }
}

#[tokio::test]
async fn transient_kms_errors_map_to_unavailable_not_corrupt() {
    let mut inner = LocalStaticKms::new();
    inner.insert_key("kek-1", [0x77_u8; DEK_LEN]);
    let fail = Arc::new(AtomicBool::new(false));
    let enc = EncryptedObjectStore::new(
        PlainObjectStore::Memory(MemoryObjectStore::default()),
        "kek-1".to_owned(),
        FlakyKms {
            inner,
            fail_transient: Arc::clone(&fail),
        },
    );
    let path = ObjectPath::parse("gen-1/partitions/p0/test.json").unwrap();
    enc.put(&path, Bytes::from_static(b"ok"), PutMode::Create)
        .await
        .unwrap();

    fail.store(true, Ordering::SeqCst);
    assert!(matches!(
        enc.get(&path, None).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        enc.get(&path, Some(ByteRange { start: 0, end: 2 })).await,
        Err(StoreError::Unavailable(_))
    ));
    let path2 = ObjectPath::parse("gen-1/partitions/p0/test2.json").unwrap();
    assert!(matches!(
        enc.put(&path2, Bytes::from_static(b"ok"), PutMode::Create)
            .await,
        Err(StoreError::Unavailable(_))
    ));
}
