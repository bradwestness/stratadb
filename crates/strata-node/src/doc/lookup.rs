//! Captures owner reads and evaluates mutations against the applied document view.

use std::{future::Future, pin::Pin, time::Duration};

use strata_keys::{KeyTuple, encode_tuple};
use strata_substrate::{Clock, Env, MonoTime};

use super::{
    CommittedMutation, DocError, MutationReads, OwnerRead, PartitionDocumentStore, StoredDocument,
    validate::validate_encoded_key,
};

type Evaluation<'a, T> = Pin<Box<dyn Future<Output = Result<T, DocError>> + Send + 'a>>;

const MUTATION_STAGING_LIMIT_NS: u64 = 2_000_000_000;

// One budget covers the before-images and any authority check and reevaluation
// needed to stage a mutation under the owner lock.
pub(super) fn bound_staging<T>(
    clock: &impl Clock,
    uses_base: bool,
    staging: impl Future<Output = Result<T, DocError>>,
) -> impl Future<Output = Result<T, DocError>> {
    let staging = Box::pin(staging);
    async move {
        if !uses_base {
            return staging.await;
        }
        let deadline = MonoTime(clock.now().0.saturating_add(MUTATION_STAGING_LIMIT_NS));
        tokio::select! {
            biased;
            () = clock.sleep(Duration::from_nanos(MUTATION_STAGING_LIMIT_NS)) => {
                Err(DocError::MutationStagingTimeout)
            }
            result = staging => {
                if clock.now() >= deadline {
                    return Err(DocError::MutationStagingTimeout);
                }
                result
            }
        }
    }
}

impl PartitionDocumentStore {
    /// Confirms owner read-index authority, applies the confirmed prefix, and
    /// captures the value or immutable base needed for this point read.
    pub async fn capture_get<E: Env>(
        &mut self,
        env: &E,
        key: &[u8],
    ) -> Result<OwnerRead, DocError> {
        validate_encoded_key(key)?;
        self.confirm_read_authority(env).await?;
        Ok(self.state.capture(key))
    }

    /// Returns the document at the linearizable owner read position.
    pub async fn get<E: Env>(
        &mut self,
        env: &E,
        key: &[u8],
    ) -> Result<Option<StoredDocument>, DocError> {
        self.capture_get(env, key).await?.resolve().await
    }

    /// Convenience linearizable [`Self::get`] accepting a [`KeyTuple`].
    pub async fn get_tuple<E: Env>(
        &mut self,
        env: &E,
        tuple: &KeyTuple,
    ) -> Result<Option<StoredDocument>, DocError> {
        let encoded = encode_tuple(&tuple.0)?;
        self.get(env, &encoded).await
    }

    pub(super) async fn evaluate_single<E: Env, R: Sync>(
        &mut self,
        env: &E,
        request: &R,
        key: &[u8],
        reads: Option<&MutationReads>,
        evaluate: fn(&R, Option<&StoredDocument>) -> Result<CommittedMutation, DocError>,
    ) -> Result<CommittedMutation, DocError> {
        self.evaluate_with_authority(env, &(request, key, reads), |store, &(req, key, reads)| {
            Box::pin(async move {
                let previous = store.state.mutation_before_image(key, reads).await?;
                evaluate(req, previous.as_ref())
            })
        })
        .await
    }

    pub(super) async fn evaluate_with_authority<E: Env, R, T>(
        &mut self,
        env: &E,
        request: &R,
        eval: impl for<'a> Fn(&'a Self, &'a R) -> Evaluation<'a, T>,
    ) -> Result<T, DocError> {
        match eval(self, request).await {
            Err(err) if is_state_dependent_error(&err) => {
                let before = self.applied_position;
                self.confirm_read_authority(env).await?;
                if self.applied_position > before {
                    eval(self, request).await
                } else {
                    Err(err)
                }
            }
            result => result,
        }
    }
}

const fn is_state_dependent_error(err: &DocError) -> bool {
    matches!(
        err,
        DocError::NotFound
            | DocError::VersionMismatch { .. }
            | DocError::Patch(_)
            | DocError::InvalidRequest(_)
    )
}
