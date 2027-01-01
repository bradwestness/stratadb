//! Metadata-only partition `Split` engine (`pre-flush -> pause -> Seal -> zero-copy child
//! manifests & heads -> parent Split -> routing v+1`) with crash-safe roll-forward (`I7`).

mod child_manifest;
mod chooser;
mod error;
mod roll_forward;
mod stateless;

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_substrate::{Env, Epoch, LogPosition, SharedPrimaryStore};

use crate::catalog::{decode_hex, encode_hex, load_latest_routing};
use crate::coord::{
    HeadCasOutcome, KeyRangeHex, PartitionHead, PartitionState, SplitIntent, cas_update_head,
    load_head,
};
use crate::doc::{PartitionDocumentStore, ScanPattern, ScanRequest};
use crate::repl::{LogRecord, ReplicaState};
use crate::sst::manifest::{ManifestScope, ManifestStore};

pub use child_manifest::publish_inherited_child_manifest;
pub use chooser::{choose_split_key, validate_explicit_split_key};
pub use error::SplitError;
use roll_forward::roll_forward_split_with_hook;
pub use stateless::execute_stateless_split;

/// Inputs specifying a metadata-only partition split.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitRequest {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspace: String,
    pub left_child_id: String,
    pub right_child_id: String,
    pub group_depth: Option<usize>,
    /// Optional explicit split key (must align with `group_depth` if set).
    pub explicit_split_key: Option<Bytes>,
    /// Optional target owner for the right child (defaults to parent owner).
    pub right_child_owner: Option<String>,
    /// Optional deterministic test hook to simulate a crash right after a named step.
    pub crash_after: Option<SplitCrashPoint>,
}

/// Deterministic crash-injection points across the metadata-only split state machine (`I7`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitCrashPoint {
    /// Crash after recording `split_intent` on the parent head, BEFORE committing `Seal`.
    AfterSplitIntentBeforeSeal,
    /// Crash immediately after committing `LogRecord::Seal` (point of no return).
    AfterSealBeforeChildManifests,
    /// Crash after creating the left child manifest, before the right child manifest.
    AfterLeftChildManifest,
    /// Crash after creating both child manifests, before creating child heads.
    AfterChildManifestsBeforeHeads,
    /// Crash after creating child heads, before marking parent head `Split`.
    AfterChildHeadsBeforeParentSplit,
    /// Crash after marking parent head `Split`, before publishing `RoutingTable` `v + 1`.
    AfterParentSplitBeforeRouting,
}

/// Completed split summary returned by [`execute_metadata_only_split`] and [`roll_forward_split`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitOutcome {
    pub parent_partition_id: String,
    pub left_child_id: String,
    pub right_child_id: String,
    pub split_key: Bytes,
    pub seal_position: LogPosition,
    pub child_epoch: Epoch,
    pub routing_version: NonZeroU64,
    pub left_head: PartitionHead,
    pub right_head: PartitionHead,
}

/// Parameters needed to idempotently roll forward a split from any post-`Seal` crash point (`I7`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollForwardPlan {
    pub generation: NonZeroU64,
    pub namespace: String,
    pub keyspace: String,
    pub parent_partition_id: String,
    pub parent_epoch: Epoch,
    pub parent_range: KeyRangeHex,
    pub parent_replicas: BTreeSet<String>,
    pub parent_owner: String,
    pub right_child_owner: String,
    pub tier_profile: crate::TierProfile,
    pub retention_class: crate::coord::RetentionClass,
    pub split_key: Bytes,
    pub left_child_id: String,
    pub right_child_id: String,
    pub seal_position: LogPosition,
    pub target_routing_version: NonZeroU64,
}

/// Executes a metadata-only partition split on an active owner [`PartitionDocumentStore`].
pub async fn execute_metadata_only_split<E: SharedPrimaryStore>(
    env: &E,
    store: &mut PartitionDocumentStore,
    req: SplitRequest,
) -> Result<SplitOutcome, SplitError> {
    let head = store.owner().head().clone();
    if head.state != PartitionState::Active {
        return Err(SplitError::InvalidRequest(format!(
            "parent partition {} is in non-active state {:?}",
            head.partition_id, head.state
        )));
    }
    let parent_range = head.range.clone().unwrap_or(KeyRangeHex {
        min_key_hex: String::new(),
        max_key_hex: String::new(),
    });
    let parent_min = decode_hex(&parent_range.min_key_hex)?;
    let parent_max = decode_hex(&parent_range.max_key_hex)?;
    let split_key = resolve_split_key(env, store, &req, &parent_min, &parent_max).await?;

    // Pre-flush parent memtable while parent is still active.
    flush_if_dirty(env, store).await?;

    let (plan, sealed_manifest) =
        seal_parent_for_split(env, store, &head, parent_range, split_key, &req).await?;
    let outcome =
        roll_forward_split_with_hook(env, &plan, sealed_manifest.as_ref(), req.crash_after).await?;
    let (final_parent_head, final_parent_tok) =
        load_head(env.primary_store(), &plan.parent_partition_id).await?;
    store
        .owner_mut()
        .adopt_head_update(final_parent_head, final_parent_tok);
    Ok(outcome)
}

async fn flush_if_dirty<E: SharedPrimaryStore>(
    env: &E,
    store: &mut PartitionDocumentStore,
) -> Result<(), SplitError> {
    if let Some(fold) = store.capture_fold() {
        let _ = fold.publish(env).await?;
    }
    Ok(())
}

async fn seal_parent_for_split<E: SharedPrimaryStore>(
    env: &E,
    store: &mut PartitionDocumentStore,
    head: &PartitionHead,
    parent_range: KeyRangeHex,
    split_key: Bytes,
    req: &SplitRequest,
) -> Result<(RollForwardPlan, Option<crate::sst::manifest::SstManifest>), SplitError> {
    let (current_routing, _) = load_latest_routing(
        env.primary_store(),
        req.generation,
        &req.namespace,
        &req.keyspace,
    )
    .await?;
    let target_routing_version = current_routing
        .version
        .checked_add(1)
        .ok_or_else(|| SplitError::InvalidRequest("routing version overflow".to_owned()))?;

    let mut intent = SplitIntent {
        split_key_hex: encode_hex(&split_key),
        left_child_id: req.left_child_id.clone(),
        right_child_id: req.right_child_id.clone(),
        target_routing_version,
        sealed_position: None,
        sealed_manifest_version: None,
    };
    mark_parent_split_intent(env, store, intent.clone()).await?;
    if req.crash_after == Some(SplitCrashPoint::AfterSplitIntentBeforeSeal) {
        return Err(SplitError::AbortedBeforeSeal);
    }

    flush_if_dirty(env, store).await?;
    let seal_record = LogRecord::Seal {
        split_key: split_key.clone(),
        left_child_id: req.left_child_id.clone(),
        right_child_id: req.right_child_id.clone(),
    };
    let seal_res = store
        .owner_mut()
        .commit_control_record(env, seal_record)
        .await;
    // Once `LogRecord::Seal` has been submitted to the parent's replicated log,
    // immediately step down the owner so no post-Seal mutation can ever commit
    // even if a subsequent metadata/roll-forward step fails.
    store.owner_mut().step_down();
    let seal_position = seal_res?;
    store.sync_applied_log().await?;

    let parent_scope = ManifestScope::new(req.generation, &head.partition_id)?;
    let sealed_manifest = ManifestStore::new(env, parent_scope)?
        .load()
        .await?
        .and_then(|snap| snap.manifest);
    intent.sealed_position = Some(seal_position);
    intent.sealed_manifest_version = sealed_manifest.as_ref().map(|m| m.manifest_version);
    mark_parent_split_intent(env, store, intent).await?;

    let plan = RollForwardPlan {
        generation: req.generation,
        namespace: req.namespace.clone(),
        keyspace: req.keyspace.clone(),
        parent_partition_id: head.partition_id.clone(),
        parent_epoch: head.epoch,
        parent_range,
        parent_replicas: head.replicas.clone(),
        parent_owner: head.owner.clone(),
        right_child_owner: req
            .right_child_owner
            .clone()
            .unwrap_or_else(|| head.owner.clone()),
        tier_profile: head.tier_profile,
        retention_class: head.retention_class,
        split_key,
        left_child_id: req.left_child_id.clone(),
        right_child_id: req.right_child_id.clone(),
        seal_position,
        target_routing_version,
    };
    Ok((plan, sealed_manifest))
}

/// Idempotently completes all post-`Seal` split steps from any crash point (`I7`).
pub async fn roll_forward_split<E: Env>(
    env: &E,
    plan: &RollForwardPlan,
) -> Result<SplitOutcome, SplitError> {
    let parent_scope = ManifestScope::new(plan.generation, &plan.parent_partition_id)?;
    let sealed_manifest = ManifestStore::new(env, parent_scope)?
        .load()
        .await?
        .and_then(|snap| snap.manifest);
    roll_forward_split_with_hook(env, plan, sealed_manifest.as_ref(), None).await
}

/// Aborts an unsealed split after a pre-`Seal` crash by clearing `split_intent` on the parent head.
pub async fn abort_unsealed_split<E: Env>(
    env: &E,
    parent_partition_id: &str,
) -> Result<PartitionHead, SplitError> {
    let (head, token) = load_head(env.primary_store(), parent_partition_id).await?;
    if head.split_intent.is_none() || head.state != PartitionState::Active {
        return Ok(head);
    }
    let next = head.next_clear_split_intent(head.write_nonce.saturating_add(1))?;
    match cas_update_head(env.primary_store(), &token, &next).await? {
        HeadCasOutcome::Committed { head, .. } => Ok(head),
        HeadCasOutcome::Conflict { current, .. } => Ok(current),
    }
}

/// Scans `replica`'s committed log for a [`LogRecord::Seal`] entry, returning `(position, record)`.
pub async fn find_seal_record(
    replica: &ReplicaState,
) -> Result<Option<(LogPosition, LogRecord)>, SplitError> {
    let commit = replica.commit_index().await;
    let mut pos = LogPosition(1);
    while pos <= commit {
        let entries = replica.entries_from(pos, 256).await;
        if entries.is_empty() {
            break;
        }
        for entry in entries {
            if entry.position > commit {
                break;
            }
            let rec = LogRecord::decode(&entry.payload)?;
            if matches!(rec, LogRecord::Seal { .. }) {
                return Ok(Some((entry.position, rec)));
            }
            pos = LogPosition(entry.position.0.saturating_add(1));
        }
    }
    Ok(None)
}

async fn resolve_split_key<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
    req: &SplitRequest,
    parent_min: &[u8],
    parent_max: &[u8],
) -> Result<Bytes, SplitError> {
    if let Some(explicit) = &req.explicit_split_key {
        return validate_explicit_split_key(explicit, parent_min, parent_max, req.group_depth);
    }
    let page = store
        .scan_linearizable(
            env,
            &ScanRequest {
                pattern: ScanPattern::new(),
                limit: crate::doc::MAX_SCAN_LIMIT,
                ..ScanRequest::default()
            },
        )
        .await?;
    let keys_and_weights: Vec<(Bytes, u64)> = page
        .documents
        .iter()
        .map(|d| (d.key.clone(), (d.key.len() + d.json.len()) as u64))
        .collect();
    choose_split_key(&keys_and_weights, req.group_depth)
}

async fn mark_parent_split_intent<E: Env>(
    env: &E,
    store: &mut PartitionDocumentStore,
    intent: SplitIntent,
) -> Result<(), SplitError> {
    let head = store.owner().head().clone();
    let token = store.owner().head_token().clone();
    let next = head.next_mark_split_intent(intent, head.write_nonce.saturating_add(1))?;
    match cas_update_head(env.primary_store(), &token, &next).await? {
        HeadCasOutcome::Committed { head, token } => {
            store.owner_mut().adopt_head_update(head, token);
            Ok(())
        }
        HeadCasOutcome::Conflict { .. } => Err(SplitError::Conflict(
            "concurrent head update while recording split_intent".to_owned(),
        )),
    }
}
