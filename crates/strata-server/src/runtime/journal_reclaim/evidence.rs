//! Tracks the object versions that backed a shared A5 trim proof.

use std::collections::{BTreeMap, btree_map::Entry};
use std::future::ready;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Env, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutMode, Redundancy, SharedPrimaryStore, StoreError, Stored,
    VersionToken,
};

#[derive(Default)]
pub(in crate::runtime) struct CutEvidence(BTreeMap<ObjectPath, Option<VersionToken>>);

impl CutEvidence {
    pub(super) async fn verify(self, store: &impl ObjectStore) -> Result<(), StoreError> {
        for (path, expected) in self.0 {
            compare_version(
                &path,
                expected.as_ref(),
                version(store.head(&path).await)?.as_ref(),
            )?;
        }
        Ok(())
    }
}

fn compare_version(
    path: &ObjectPath,
    expected: Option<&VersionToken>,
    observed: Option<&VersionToken>,
) -> Result<(), StoreError> {
    if expected == observed {
        Ok(())
    } else {
        Err(StoreError::Precondition(path.clone()))
    }
}

fn version(result: Result<ObjectMeta, StoreError>) -> Result<Option<VersionToken>, StoreError> {
    match result {
        Ok(meta) => Ok(Some(meta.token)),
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

pub(in crate::runtime) struct ProofEnv<E: SharedPrimaryStore> {
    env: Arc<E>,
    store: Arc<ProofStore<E::PrimaryStore>>,
}

impl<E: SharedPrimaryStore> ProofEnv<E> {
    pub(in crate::runtime) fn new(env: Arc<E>) -> Self {
        Self {
            store: Arc::new(ProofStore {
                source: env.shared_primary_store(),
                evidence: Mutex::default(),
            }),
            env,
        }
    }

    pub(in crate::runtime) fn take_evidence(&self) -> Result<CutEvidence, StoreError> {
        Ok(std::mem::take(
            &mut *self.store.evidence.lock().map_err(poisoned)?,
        ))
    }
}

impl<E: SharedPrimaryStore> Env for ProofEnv<E> {
    type PrimaryStore = ProofStore<E::PrimaryStore>;
    type Log = E::Log;
    type PeerTransport = E::PeerTransport;
    type EnvClock = E::EnvClock;
    type Rng = E::Rng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.env.log_device()
    }

    fn log_device_for_partition(&self, partition: &str) -> Option<&Self::Log> {
        self.env.log_device_for_partition(partition)
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.env.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.env.clock()
    }

    fn local_node_epoch(&self, node: &str) -> Option<NonZeroU64> {
        self.env.local_node_epoch(node)
    }

    fn with_rng<T>(&self, run: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.env.with_rng(run)
    }
}

impl<E: SharedPrimaryStore> SharedPrimaryStore for ProofEnv<E> {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        Arc::clone(&self.store)
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        self.env.shared_clock()
    }
}

pub(in crate::runtime) struct ProofStore<S> {
    source: Arc<S>,
    evidence: Mutex<CutEvidence>,
}

impl<S> ProofStore<S> {
    fn observe(&self, path: &ObjectPath, token: Option<&VersionToken>) -> Result<(), StoreError> {
        match self
            .evidence
            .lock()
            .map_err(poisoned)?
            .0
            .entry(path.clone())
        {
            Entry::Vacant(slot) => {
                slot.insert(token.cloned());
                Ok(())
            }
            Entry::Occupied(slot) => compare_version(path, slot.get().as_ref(), token),
        }
    }

    fn record_read(
        &self,
        path: &ObjectPath,
        result: Result<Object, StoreError>,
    ) -> Result<Object, StoreError> {
        match &result {
            Ok(object) => self.observe(path, Some(&object.token))?,
            Err(StoreError::NotFound(_)) => self.observe(path, None)?,
            Err(_) => {}
        }
        result
    }
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> StoreError {
    StoreError::Unavailable("journal cut evidence lock poisoned".into())
}

impl<S: ObjectStore> ObjectStore for ProofStore<S> {
    fn redundancy(&self) -> Redundancy {
        self.source.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.record_read(path, self.source.get(path, range).await)
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        self.record_read(path, self.source.get_for_readback(path, range).await)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let result = self.source.head(path).await;
        match &result {
            Ok(meta) => self.observe(path, Some(&meta.token))?,
            Err(StoreError::NotFound(_)) => self.observe(path, None)?,
            Err(_) => {}
        }
        result
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.source.list(prefix, start_after).await
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.source.list_for_readback(prefix, start_after).await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        self.source
            .list_child_objects_page(prefix, continuation, limit)
            .await
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        self.source
            .list_child_objects_page_for_readback(prefix, continuation, limit)
            .await
    }

    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        for_readback: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        self.source
            .child_object_listing(prefix, limit, for_readback)
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        self.source.list_child_prefixes(prefix).await
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        self.source
            .list_child_prefixes_page(prefix, continuation)
            .await
    }

    fn put(
        &self,
        _: &ObjectPath,
        _: Bytes,
        _: PutMode,
    ) -> impl Future<Output = Result<Stored, StoreError>> + Send {
        ready(Err(StoreError::Invalid(
            "journal cut proof is read-only".into(),
        )))
    }

    fn delete(&self, _: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send {
        ready(Err(StoreError::Invalid(
            "journal cut proof is read-only".into(),
        )))
    }
}
