//! Installs a published fold receipt into the live document store.

use std::sync::Arc;

use strata_substrate::{Clock, Env, LogPosition, ObjectStore, SharedPrimaryStore};
use tokio::sync::Mutex;

use crate::{
    coord::PartitionHead,
    repl::{ReplicaState, replica::CommitInstall},
    sst::{
        BaseSnapshot,
        manifest::{ManifestScope, ManifestSnapshot},
    },
};

use super::{CommittedFold, FoldError, PartitionDocumentStore};

/// A verified base publication bound to the replica and owner epoch that published it.
pub struct PublishedFold<S: ObjectStore + 'static> {
    base: Arc<BaseSnapshot<'static, S>>,
    version: u64,
    head: PartitionHead,
    replica: Arc<ReplicaState>,
}

/// Outcome of attempting to adopt an exact publication receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FoldAdoption {
    Installed,
    Rejected,
    Retry,
    NeedsResync,
}

impl CommittedFold {
    /// Publishes a captured prefix and pins its exact manifest for live adoption.
    ///
    /// Publication has verified every referenced table.
    pub async fn publish_for_adoption<E: SharedPrimaryStore>(
        &self,
        env: &E,
    ) -> Result<Option<PublishedFold<E::PrimaryStore>>, FoldError> {
        self.publish_adoptable(env, None).await
    }

    /// Publishes a fold with a live successor bound for an exact capped cut.
    /// The owner mutex is sampled before dispatch and released before storage I/O.
    pub async fn publish_for_adoption_with_owner<E: SharedPrimaryStore>(
        &self,
        env: &E,
        owner: &Mutex<PartitionDocumentStore>,
    ) -> Result<Option<PublishedFold<E::PrimaryStore>>, FoldError> {
        self.publish_adoptable(env, Some(owner)).await
    }

    async fn publish_adoptable<E: SharedPrimaryStore>(
        &self,
        env: &E,
        owner: Option<&Mutex<PartitionDocumentStore>>,
    ) -> Result<Option<PublishedFold<E::PrimaryStore>>, FoldError> {
        let Some(published) = self.publish_inner(env, owner).await? else {
            return Ok(None);
        };
        PublishedFold::pin(env, self.scope()?, &self.head, &self.replica, published).map(Some)
    }
}

impl<S: ObjectStore + 'static> PublishedFold<S> {
    pub(super) fn pin<E: SharedPrimaryStore<PrimaryStore = S>>(
        env: &E,
        scope: ManifestScope,
        head: &PartitionHead,
        replica: &Arc<ReplicaState>,
        published: ManifestSnapshot,
    ) -> Result<Self, FoldError> {
        let version = published.current.manifest_version;
        let base = BaseSnapshot::pin_published(
            env.shared_primary_store(),
            scope,
            env.shared_clock(),
            published,
        )?;
        Ok(Self {
            base: Arc::new(base),
            version,
            head: head.clone(),
            replica: Arc::clone(replica),
        })
    }

    /// Returns the published manifest version.
    #[must_use]
    pub const fn version(&self) -> u64 {
        self.version
    }

    /// Returns the folded applied log position.
    #[must_use]
    pub fn applied(&self) -> LogPosition {
        self.base.applied_position()
    }

    /// Installs the verified prefix into the matching local replica's document store.
    ///
    /// Adoption changes the storage of a committed prefix. Requests still
    /// verify their own authority. A newer published manifest can coexist with
    /// this prefix because the overlay retains every later applied mutation.
    pub fn try_adopt<E: Env<PrimaryStore = S>>(
        &self,
        env: &E,
        store: &mut PartitionDocumentStore,
    ) -> Result<FoldAdoption, FoldError> {
        if !self.matches(store) || self.base.check_lookup_runtime().is_err() {
            return Ok(FoldAdoption::Rejected);
        }
        let log = env.log_device().ok_or(FoldError::MissingJournal)?;
        let now = env.clock().now();
        let installed =
            self.replica
                .try_with_committed_epoch(log, self.head.epoch, self.applied(), || {
                    let advanced = store.state.advance_base(Arc::clone(&self.base));
                    if advanced {
                        store.state.note_base_advanced(now);
                    }
                    advanced
                })?;
        Ok(match installed {
            CommitInstall::Checked(true) => FoldAdoption::Installed,
            CommitInstall::Checked(false) => FoldAdoption::Rejected,
            CommitInstall::Busy => FoldAdoption::Retry,
            CommitInstall::NeedsResync => FoldAdoption::NeedsResync,
        })
    }

    /// Resolves an interrupted journal operation before retrying adoption.
    /// Call without the document-store lock and recheck adoption afterward.
    pub async fn resync_replica<E: Env>(&self, env: &E) -> Result<(), FoldError> {
        let log = env.log_device().ok_or(FoldError::MissingJournal)?;
        Ok(self.replica.resync(log).await?)
    }

    fn matches(&self, store: &PartitionDocumentStore) -> bool {
        let owner = store.owner();
        let head = owner.head();
        owner.is_ready()
            && Arc::ptr_eq(&self.replica, owner.local_replica())
            && head.epoch == self.head.epoch
            && head.owner == self.head.owner
            && head.owner_node_epoch == self.head.owner_node_epoch
            && self.applied() <= store.applied_position().min(owner.commit_index())
            && self.base.manifest().is_some_and(|manifest| {
                manifest.generation.get() == head.generation
                    && manifest.partition_id == head.partition_id
            })
    }
}
