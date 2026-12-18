//! Publishes a claim after the exact head and local fencing checks.

use std::ops::ControlFlow;

use strata_substrate::{Clock, Env, ObjectStore, VersionToken};

use super::{
    CoordError, HeadCasOutcome, PartitionHead, PrecheckFence, StormGuard, TakeoverOutcome,
    place_archive_fence, prepare_head_update, record_if_store_outage,
};

pub(super) async fn publish_claim<E: Env, R: From<CoordError>>(
    env: &E,
    token: &VersionToken,
    proposed: &PartitionHead,
    guard: &mut StormGuard,
    policy: &PrecheckFence<'_>,
    fence_local: impl AsyncFnOnce(&mut StormGuard) -> Result<(), R>,
    before_submit: impl AsyncFnOnce(&mut StormGuard) -> Result<(), R>,
) -> Result<TakeoverOutcome, R> {
    let (store, clock) = (env.primary_store(), env.clock());
    let update = prepare_head_update(store, token, proposed)
        .await
        .inspect_err(|err| record_if_store_outage(err, guard, clock))?;
    let outcome = match update {
        ControlFlow::Break(conflict) => conflict,
        ControlFlow::Continue(update) => {
            fence_local(guard).await?;
            guard.record_takeover_attempt(clock.now());
            let update = update
                .resolve(store)
                .await
                .inspect_err(|err| record_if_store_outage(err, guard, clock))?;
            before_submit(guard).await?;
            update
                .submit(store)
                .await
                .inspect_err(|err| record_if_store_outage(err, guard, clock))?
        }
    };
    if let HeadCasOutcome::Committed { head, .. } = &outcome {
        confirm_takeover_fence(store, head)
            .await
            .inspect_err(|err| record_if_store_outage(err, guard, clock))?;
    }
    guard.record_store_success(clock.now());
    match outcome {
        HeadCasOutcome::Committed { head, token } => Ok(TakeoverOutcome::Won { head, token }),
        HeadCasOutcome::Conflict { current, token } => {
            policy.verify_token(&token)?;
            Ok(TakeoverOutcome::LostRace { current, token })
        }
    }
}

pub(crate) async fn confirm_takeover_fence<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
) -> Result<(), CoordError> {
    if let Some(fence) = &head.archive_fence {
        place_archive_fence(store, &head.partition_id, fence, &head.owner, head.epoch).await?;
    }
    Ok(())
}
