//! Read-side routing for the published full-profile owner.

use std::sync::Arc;

use strata_node::{doc::PartitionDocumentStore, repl::owner::OwnerProgress};
use strata_substrate::{Epoch, LogPoint};
use tokio::sync::{Mutex, watch};

pub(crate) struct OwnerRoute {
    pub(super) store: Arc<Mutex<PartitionDocumentStore>>,
    progress: watch::Receiver<OwnerProgress>,
    promise: watch::Receiver<Epoch>,
}

impl OwnerRoute {
    pub(super) const fn new(
        store: Arc<Mutex<PartitionDocumentStore>>,
        progress: watch::Receiver<OwnerProgress>,
        promise: watch::Receiver<Epoch>,
    ) -> Self {
        Self {
            store,
            progress,
            promise,
        }
    }

    pub(crate) fn serving_epoch(&self) -> Option<Epoch> {
        self.progress
            .borrow()
            .serving_epoch()
            .filter(|epoch| *epoch >= *self.promise.borrow())
    }

    pub(crate) fn heartbeat(&self) -> Option<(Epoch, LogPoint, Arc<[String]>)> {
        let snapshot = self.progress.borrow().heartbeat()?;
        (snapshot.0 >= *self.promise.borrow()).then_some(snapshot)
    }

    pub(super) async fn revoked(&self, epoch: Epoch) {
        let mut progress = self.progress.clone();
        let mut promise = self.promise.clone();
        tokio::select! {
            biased;
            _ = progress.wait_for(|state| state.serving_epoch() != Some(epoch)) => {}
            _ = promise.wait_for(|promised| *promised > epoch) => {}
        }
    }
}
