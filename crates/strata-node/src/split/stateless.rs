//! Metadata-only partition split for stateless `object` and `memory-object` partitions (`O1`, `I7`).

use bytes::Bytes;
use strata_substrate::{Clock, Env};

use crate::catalog::{decode_hex, encode_hex, load_latest_routing};
use crate::coord::{
    HeadCasOutcome, KeyRangeHex, PartitionHead, PartitionState, SplitIntent, cas_update_head,
    load_head,
};
use crate::doc::{MAX_SCAN_LIMIT, ScanPattern, ScanRequest};
use crate::oblog::OblogOwner;
use crate::sst::manifest::{ManifestScope, ManifestStore, SstManifest};

use super::chooser::{choose_split_key, validate_explicit_split_key};
use super::error::SplitError;
use super::roll_forward::roll_forward_split_with_hook;
use super::{RollForwardPlan, SplitCrashPoint, SplitOutcome, SplitRequest};

/// Executes a metadata-only partition split on an active stateless [`OblogOwner`]:
/// folds the overlay to SST, records `split_intent`, commits a `StleKind::Seal` frame,
/// steps down the parent owner, and rolls forward zero-copy child manifests, child heads,
/// parent `Split` state, and `RoutingTable` `v + 1`.
pub async fn execute_stateless_split<E: Env>(
    env: &E,
    owner: &mut OblogOwner,
    req: SplitRequest,
) -> Result<SplitOutcome, SplitError> {
    let head = owner.head().clone();
    if req.generation.get() != head.generation {
        return Err(SplitError::InvalidRequest(format!(
            "split request generation {} does not match parent head generation {}",
            req.generation.get(),
            head.generation
        )));
    }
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
    let split_key = resolve_stateless_split_key(env, owner, &req, &parent_min, &parent_max).await?;
    let _ = owner.fold_to_sst(env).await?;

    let (plan, sealed_manifest) =
        seal_stateless_parent(env, owner, &head, parent_range, split_key, &req).await?;
    let outcome =
        roll_forward_split_with_hook(env, &plan, sealed_manifest.as_ref(), req.crash_after).await?;
    let (final_parent_head, final_parent_tok) =
        load_head(env.primary_store(), &plan.parent_partition_id).await?;
    owner.adopt_head_update(final_parent_head, final_parent_tok);
    Ok(outcome)
}

async fn seal_stateless_parent<E: Env>(
    env: &E,
    owner: &mut OblogOwner,
    head: &PartitionHead,
    parent_range: KeyRangeHex,
    split_key: Bytes,
    req: &SplitRequest,
) -> Result<(RollForwardPlan, Option<SstManifest>), SplitError> {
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
    mark_stateless_split_intent(env, owner, intent.clone()).await?;
    if req.crash_after == Some(SplitCrashPoint::AfterSplitIntentBeforeSeal) {
        return Err(SplitError::AbortedBeforeSeal);
    }

    let _ = owner.fold_to_sst(env).await?;
    let seal_position = owner
        .commit_split_seal(
            env,
            split_key.clone(),
            req.left_child_id.clone(),
            req.right_child_id.clone(),
        )
        .await?;

    let parent_scope = ManifestScope::new(req.generation, &head.partition_id)?;
    let sealed_manifest = ManifestStore::new(env, parent_scope)?
        .load()
        .await?
        .and_then(|snap| snap.manifest);
    intent.sealed_position = Some(seal_position);
    intent.sealed_manifest_version = sealed_manifest.as_ref().map(|m| m.manifest_version);
    mark_stateless_split_intent(env, owner, intent).await?;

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

async fn resolve_stateless_split_key<E: Env>(
    env: &E,
    owner: &OblogOwner,
    req: &SplitRequest,
    parent_min: &[u8],
    parent_max: &[u8],
) -> Result<Bytes, SplitError> {
    if let Some(explicit) = &req.explicit_split_key {
        return validate_explicit_split_key(explicit, parent_min, parent_max, req.group_depth);
    }
    let now_us = env.clock().wall().0;
    let page = owner
        .scan_merged(
            env,
            &ScanRequest {
                pattern: ScanPattern::new(),
                limit: MAX_SCAN_LIMIT,
                ..ScanRequest::default()
            },
            now_us,
        )
        .await?;
    let keys_and_weights: Vec<(Bytes, u64)> = page
        .documents
        .iter()
        .map(|d| (d.key.clone(), (d.key.len() + d.json.len()) as u64))
        .collect();
    choose_split_key(&keys_and_weights, req.group_depth)
}

async fn mark_stateless_split_intent<E: Env>(
    env: &E,
    owner: &mut OblogOwner,
    intent: SplitIntent,
) -> Result<(), SplitError> {
    let head = owner.head().clone();
    let token = owner.head_token().clone();
    let next = head.next_mark_split_intent(intent, head.write_nonce.saturating_add(1))?;
    match cas_update_head(env.primary_store(), &token, &next).await? {
        HeadCasOutcome::Committed { head, token } => {
            owner.adopt_head_update(head, token);
            Ok(())
        }
        HeadCasOutcome::Conflict { .. } => Err(SplitError::Conflict(
            "concurrent head update while recording stateless split_intent".to_owned(),
        )),
    }
}
