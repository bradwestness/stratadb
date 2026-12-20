//! Selects the store's execution path without changing its durability guarantees.

mod archive_readback;
pub(crate) use archive_readback::ArchiveReadback;

use bytes::Bytes;
use strata_substrate::{
    ByteRange, Object, ObjectPath, ObjectStore, PutAdmission, PutMode, StoreError, Stored,
};

#[derive(Clone, Copy)]
pub(crate) enum MetadataIo {
    Direct,
    Background,
}

impl MetadataIo {
    pub(crate) async fn get(
        self,
        store: &impl ObjectStore,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        match self {
            Self::Direct => store.get(path, range).await,
            Self::Background => store.get_for_readback(path, range).await,
        }
    }

    pub(crate) async fn put(
        self,
        store: &impl ObjectStore,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Direct => store.put(path, bytes, mode).await,
            Self::Background => store.put_background(path, bytes, mode).await,
        }
    }

    pub(crate) async fn put_admitted<A: PutAdmission>(
        self,
        store: &impl ObjectStore,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        match self {
            Self::Direct => store.put_admitted(path, bytes, mode, admission).await,
            Self::Background => {
                store
                    .put_admitted_background(path, bytes, mode, admission)
                    .await
            }
        }
    }
}
