//! Captures owner reads and evaluates mutations against the applied document view.

use std::{
    future::{Future, poll_fn},
    pin::{Pin, pin},
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
    time::Duration,
};

use strata_keys::{KeyTuple, encode_tuple};
use strata_substrate::{Clock, Env, LogPosition, MonoTime};

use super::state::DocumentState;
use super::{
    CommittedMutation, DocError, MutationReads, OwnerRead, PartitionDocumentStore, PointRead,
    StoredDocument, validate::validate_encoded_key,
};

type Evaluation<'a, T> = Pin<Box<dyn Future<Output = Result<T, DocError>> + Send + 'a>>;

const MUTATION_STAGING_LIMIT_NS: u64 = 2_000_000_000;

/// An applied document view protected by one owner read-index confirmation.
pub struct OwnerReadView<'a> {
    state: &'a DocumentState,
    position: LogPosition,
    effective_now_us: u64,
}

impl OwnerReadView<'_> {
    /// Captures a point lookup at the confirmed position.
    pub fn capture(&self, key: &[u8]) -> Result<OwnerRead, DocError> {
        validate_encoded_key(key)?;
        Ok(self
            .state
            .capture(key, self.position, self.effective_now_us))
    }
}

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
    /// Returns the effective microsecond timestamp for immediate TTL expiration hiding:
    /// `max(applied_hlc_us, bounded_wall_clock_us)` (`T1`).
    #[must_use]
    pub fn effective_expiry_now_us<E: Env>(&self, env: &E) -> u64 {
        let applied_hlc = u64::try_from(self.committed_hlc_us).unwrap_or(0);
        let clock = env.clock();
        let bounded_wall = self.hlc.bounded_wall_us(clock.wall().0, clock.now());
        applied_hlc.max(bounded_wall)
    }

    /// Captures the locally applied value without confirming owner authority.
    pub fn capture_eventual(&self, key: &[u8]) -> Result<PointRead, DocError> {
        let now_us = u64::try_from(self.committed_hlc_us).unwrap_or(0);
        self.capture_eventual_at(key, now_us)
    }

    /// Captures the locally applied value using `effective_now_us` for TTL expiry hiding.
    pub fn capture_eventual_at(
        &self,
        key: &[u8],
        effective_now_us: u64,
    ) -> Result<PointRead, DocError> {
        validate_encoded_key(key)?;
        let now_us = u64::try_from(self.committed_hlc_us)
            .unwrap_or(0)
            .max(effective_now_us);
        Ok(self.state.capture(key, self.applied_position, now_us))
    }

    /// Confirms owner read-index authority, applies the confirmed prefix, and
    /// captures the value or immutable base needed for this point read.
    pub async fn capture_get<E: Env>(
        &mut self,
        env: &E,
        key: &[u8],
    ) -> Result<OwnerRead, DocError> {
        validate_encoded_key(key)?;
        self.confirm_read_authority(env).await?;
        let now_us = self.effective_expiry_now_us(env);
        Ok(self.state.capture(key, self.applied_position, now_us))
    }

    /// Confirms owner authority once for the requested point lookups in a round.
    pub async fn confirm_gets<E: Env>(&mut self, env: &E) -> Result<OwnerReadView<'_>, DocError> {
        self.confirm_read_authority(env).await?;
        Ok(self.read_view(env))
    }

    /// Stops an abandoned confirmation during read-only work.
    /// Any submitted shrink or resumed recovery still reaches a reconciled local outcome.
    pub async fn confirm_gets_until_abandoned<E: Env>(
        &mut self,
        env: &E,
        abandoned: impl Future<Output = ()> + Send,
    ) -> Result<Option<OwnerReadView<'_>>, DocError> {
        let protected = &AtomicBool::new(false);
        let mut abandoned = pin!(abandoned);
        let cancel = poll_fn(|cx| {
            if protected.load(Ordering::Relaxed) {
                Poll::Pending
            } else {
                abandoned.as_mut().poll(cx)
            }
        });
        let result = tokio::select! {
            biased;
            () = cancel => return Ok(None),
            result = self.confirm_read_authority_protected(env, |value| async move {
                let was_protected = protected.swap(value, Ordering::Relaxed);
                if was_protected && !value {
                    // Poll abandonment before starting the next check or submitting another CAS.
                    tokio::task::yield_now().await;
                }
            }) => result,
        };
        result?;
        Ok(Some(self.read_view(env)))
    }

    fn read_view<E: Env>(&self, env: &E) -> OwnerReadView<'_> {
        OwnerReadView {
            state: &self.state,
            position: self.applied_position,
            effective_now_us: self.effective_expiry_now_us(env),
        }
    }

    pub(super) async fn confirm_read_authority<E: Env>(&mut self, env: &E) -> Result<(), DocError> {
        self.confirm_read_authority_protected(env, |_| async {})
            .await
    }

    async fn confirm_read_authority_protected<E: Env, F: Future<Output = ()> + Send>(
        &mut self,
        env: &E,
        set_protected: impl Fn(bool) -> F + Sync,
    ) -> Result<(), DocError> {
        if !self.owner.is_ready() {
            // Recovery may reconcile a previous CAS and perform durable journal changes.
            set_protected(true).await;
            let recovery = self
                .owner
                .resume_reconfig_if_needed(env, self.config.reconfig_policy.as_ref())
                .await;
            if recovery.is_err() || self.owner.is_ready() {
                self.finish_owner_operation(recovery).await?;
            }
            set_protected(false).await;
        }
        let result = match &self.config.reconfig_policy {
            Some(policy) => self.owner.read_index_or_peer_timeout(env, policy).await,
            None => self.owner.read_index(env).await.map(Some),
        };
        let result = match result {
            Ok(None) => {
                let shrink = self.owner.shrink_with_protection(env, &set_protected).await;
                self.finish_owner_operation(shrink.map(|_| ())).await?;
                set_protected(false).await;
                self.owner.read_index(env).await.map(|_| ())
            }
            result => result.map(|_| ()),
        };
        self.finish_owner_operation(result).await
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
        self.evaluate_with_authority(
            env,
            &(request, key, reads, env),
            |store, &(req, key, reads, env)| {
                Box::pin(async move {
                    let now_us = store.effective_expiry_now_us(env);
                    let previous = store.state.live_before_image(key, reads, now_us).await?;
                    evaluate(req, previous.as_ref())
                })
            },
        )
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

fn is_state_dependent_error(err: &DocError) -> bool {
    match err {
        DocError::NotFound
        | DocError::VersionMismatch { .. }
        | DocError::ConditionFailed(_)
        | DocError::Patch(_)
        | DocError::InvalidRequest(_) => true,
        DocError::BatchOp { source, .. } => is_state_dependent_error(source),
        _ => false,
    }
}
