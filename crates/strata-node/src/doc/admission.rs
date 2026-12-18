//! Document mutation entry points with caller-supplied admission checks.

use strata_substrate::Env;

use super::{
    BatchRequest, BatchResult, DeleteRequest, DeleteResult, DocError, PartitionDocumentStore,
    PatchRequest, PatchResult, PutRequest, PutResult,
};

impl PartitionDocumentStore {
    /// Checks admission before appending a new Put record. Replays can still succeed.
    pub async fn put_with_admission<E: Env>(
        &mut self,
        env: &E,
        request: PutRequest,
        admit: impl FnOnce() -> bool + Send,
    ) -> Result<PutResult, DocError> {
        self.put_with_owner_admission(env, request, move |_| admit())
            .await
    }

    /// Checks admission before appending a new Patch record. Replays can still succeed.
    pub async fn patch_with_admission<E: Env>(
        &mut self,
        env: &E,
        request: PatchRequest,
        admit: impl FnOnce() -> bool + Send,
    ) -> Result<PatchResult, DocError> {
        self.patch_with_owner_admission(env, request, move |_| admit())
            .await
    }

    /// Checks admission before appending a new Delete record. Replays can still succeed.
    pub async fn delete_with_admission<E: Env>(
        &mut self,
        env: &E,
        request: DeleteRequest,
        admit: impl FnOnce() -> bool + Send,
    ) -> Result<DeleteResult, DocError> {
        self.delete_with_owner_admission(env, request, move |_| admit())
            .await
    }

    /// Checks admission before appending a new Batch record. Replays can still succeed.
    pub async fn batch_with_admission<E: Env>(
        &mut self,
        env: &E,
        request: BatchRequest,
        admit: impl FnOnce() -> bool + Send,
    ) -> Result<BatchResult, DocError> {
        self.batch_with_owner_admission(env, request, move |_| admit())
            .await
    }
}
