use strata_node::security::LocalStaticKms;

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
