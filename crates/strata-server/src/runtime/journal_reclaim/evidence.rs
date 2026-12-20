//! Tracks the object versions that backed a protected A5 trim proof.

use std::collections::{BTreeMap, btree_map::Entry};
use std::future::ready;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use strata_node::coord::{A5ArchiveMode, PartitionHead, head_path, liveness_path};
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Env, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutMode, Redundancy, SharedPrimaryStore, StoreError, Stored,
    VersionToken,
};

mod filesystem;

use super::ReclaimMode;

#[derive(Default)]
pub(in crate::runtime) struct CutEvidence(BTreeMap<ObjectPath, Option<VersionToken>>);

impl CutEvidence {
    pub(super) fn allow_live_gap_to_fill(&mut self, path: &ObjectPath) {
        // The active uploader may fill its terminal slot once the verified
        // watermark is pinned. A slot whose bytes were used stays in evidence.
        if self.0.get(path).is_some_and(Option::is_none) {
            self.0.remove(path);
        }
    }

    pub(super) async fn verify_after_pin(
        mut self,
        store: &impl ObjectStore,
        current: ObjectPath,
        request_timeout: Duration,
    ) -> Result<CurrentEvidence, StoreError> {
        let expected = self
            .0
            .remove(&current)
            .flatten()
            .ok_or_else(|| StoreError::Precondition(current.clone()))?;
        stream::iter(self.0)
            .map(|(path, expected)| async move {
                tokio::time::timeout(request_timeout, verify_version(store, path, expected))
                    .await
                    .map_err(|_| {
                        StoreError::Unavailable("journal cut evidence read timed out".into())
                    })?
            })
            .buffer_unordered(16)
            .try_for_each(|()| ready(Ok(())))
            .await?;
        Ok(CurrentEvidence {
            path: current,
            expected,
        })
    }
}

pub(super) struct CurrentEvidence {
    path: ObjectPath,
    expected: VersionToken,
}

impl CurrentEvidence {
    pub(super) async fn verify(self, store: &impl ObjectStore) -> Result<(), StoreError> {
        verify_version(store, self.path, Some(self.expected)).await
    }
}

async fn verify_version(
    store: &impl ObjectStore,
    path: ObjectPath,
    expected: Option<VersionToken>,
) -> Result<(), StoreError> {
    let observed = version(store.head(&path).await)?;
    compare_version(&path, expected.as_ref(), observed.as_ref())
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
    pub(super) fn for_reclamation(
        env: Arc<E>,
        head: &PartitionHead,
        mode: &ReclaimMode,
    ) -> Result<Option<Self>, StoreError> {
        if head.degraded && head.a5_archive_mode() == A5ArchiveMode::Legacy {
            return Ok(None);
        }
        match mode {
            ReclaimMode::Filesystem(_) => Ok(Some(Self::new(env))),
            ReclaimMode::Pinned => Self::for_cloud(env, head).map(Some),
        }
    }

    pub(in crate::runtime) fn new(env: Arc<E>) -> Self {
        Self {
            store: Arc::new(ProofStore {
                source: env.shared_primary_store(),
                evidence: Mutex::default(),
                live_authority: None,
            }),
            env,
        }
    }

    pub(in crate::runtime) fn for_cloud(
        env: Arc<E>,
        head: &PartitionHead,
    ) -> Result<Self, StoreError> {
        let live_authority = [
            head_path(&head.partition_id)
                .map_err(|error| StoreError::Invalid(error.to_string()))?,
            liveness_path(&head.owner).map_err(|error| StoreError::Invalid(error.to_string()))?,
        ];
        Ok(Self {
            store: Arc::new(ProofStore {
                source: env.shared_primary_store(),
                evidence: Mutex::default(),
                live_authority: Some(live_authority),
            }),
            env,
        })
    }

    pub(super) fn follows_acknowledgements(&self) -> bool {
        self.store.live_authority.is_some()
    }

    pub(super) fn allow_live_gap_to_fill(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.store
            .evidence
            .lock()
            .map_err(poisoned)?
            .allow_live_gap_to_fill(path);
        Ok(())
    }

    pub(in crate::runtime) fn take_evidence(&self) -> Result<CutEvidence, StoreError> {
        let evidence = std::mem::take(&mut *self.store.evidence.lock().map_err(poisoned)?);
        if evidence.0.is_empty() {
            return Err(StoreError::Invalid(
                "protected journal cut has no observed object versions".into(),
            ));
        }
        Ok(evidence)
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
    live_authority: Option<[ObjectPath; 2]>,
}

impl<S> ProofStore<S> {
    fn observe(&self, path: &ObjectPath, token: Option<&VersionToken>) -> Result<(), StoreError> {
        // Pin publication binds the completed suffix to an exact head token.
        // The final authority check separately verifies the current owner boot.
        if self
            .live_authority
            .as_ref()
            .is_some_and(|paths| paths.contains(path))
        {
            return Ok(());
        }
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

#[cfg(test)]
mod tests {
    use strata_substrate::memory::MemoryObjectStore;

    use super::*;

    #[tokio::test]
    async fn cloud_evidence_tracks_archive_versions_across_heartbeat_renewal() {
        let head = head_path("p0").unwrap();
        let heartbeat = liveness_path("node-a").unwrap();
        let archive = ObjectPath::parse("segments/p0/history").unwrap();
        let proof = ProofStore {
            source: Arc::new(MemoryObjectStore::default()),
            evidence: Mutex::default(),
            live_authority: Some([head, heartbeat.clone()]),
        };
        let initial = proof
            .source
            .put(&heartbeat, Bytes::from_static(b"initial"), PutMode::Create)
            .await
            .unwrap();
        proof.get(&heartbeat, None).await.unwrap();
        let stored = proof
            .source
            .put(&archive, Bytes::new(), PutMode::Create)
            .await
            .unwrap();
        proof.get(&archive, None).await.unwrap();
        proof
            .source
            .put(
                &heartbeat,
                Bytes::from_static(b"renewed"),
                PutMode::Update(initial.token),
            )
            .await
            .unwrap();
        proof.get(&heartbeat, None).await.unwrap();

        let evidence = proof.evidence.into_inner().unwrap();
        assert_eq!(evidence.0, BTreeMap::from([(archive, Some(stored.token))]));
    }

    #[tokio::test]
    async fn evidence_rechecks_archive_and_defers_current_until_publication() {
        let store = MemoryObjectStore::default();
        let archive = ObjectPath::parse("segments/p0/history").unwrap();
        let current = ObjectPath::parse("gen-1/partitions/p0/manifests/current").unwrap();
        let archived = store
            .put(&archive, Bytes::new(), PutMode::Create)
            .await
            .unwrap();
        let manifest = store
            .put(&current, Bytes::new(), PutMode::Create)
            .await
            .unwrap();
        let evidence = || {
            CutEvidence(BTreeMap::from([
                (archive.clone(), Some(archived.token.clone())),
                (current.clone(), Some(manifest.token.clone())),
            ]))
        };

        let final_check = evidence()
            .verify_after_pin(&store, current.clone(), Duration::from_secs(1))
            .await
            .unwrap();
        store.delete(&current).await.unwrap();
        assert!(matches!(final_check.verify(&store).await,
            Err(StoreError::Precondition(path)) if path == current));

        store.delete(&archive).await.unwrap();
        let result = evidence()
            .verify_after_pin(&store, current, Duration::from_secs(1))
            .await;
        assert!(matches!(result, Err(StoreError::Precondition(path)) if path == archive));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(start_paused = true)]
    async fn bulk_recheck_outlasts_the_pin_deadline_when_individual_requests_succeed() {
        use crate::env::{ConfiguredObjectStore, test_store::PausedMemoryStore};

        let delayed = PausedMemoryStore::default();
        delayed.set_head_delay_ms(60);
        let store = ConfiguredObjectStore::PausedMemory(delayed);
        let mut evidence = CutEvidence::default();
        for i in 0..48 {
            let path = ObjectPath::parse(format!("segments/p0/history/{i}")).unwrap();
            let stored = store
                .put(&path, Bytes::new(), PutMode::Create)
                .await
                .unwrap();
            evidence.0.insert(path, Some(stored.token));
        }

        let current = ObjectPath::parse("gen-1/partitions/p0/manifests/current").unwrap();
        let stored = store
            .put(&current, Bytes::new(), PutMode::Create)
            .await
            .unwrap();
        evidence.0.insert(current.clone(), Some(stored.token));
        let budget = Duration::from_millis(100);
        let start = tokio::time::Instant::now();
        evidence
            .verify_after_pin(&store, current, budget)
            .await
            .unwrap();
        assert!(start.elapsed() > budget);
    }
}
