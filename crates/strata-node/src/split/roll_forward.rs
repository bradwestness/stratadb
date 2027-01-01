//! Idempotent post-`Seal` roll-forward steps: zero-copy child v1 manifests, child heads,
//! parent `Split` transition, and `RoutingTable` `v + 1` publication (`I7`).

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_substrate::{Clock, Env, Epoch, ObjectStore};

use crate::catalog::{
    PartitionRoutingEntry, RoutingTable, encode_hex, load_latest_routing, publish_routing_version,
};
use crate::coord::{
    CoordError, HeadCasOutcome, KeyRangeHex, PartitionHead, PartitionState, SplitLineage,
    SplitResultMeta, cas_update_head, create_head, load_head,
};
use crate::sst::manifest::SstManifest;

use super::child_manifest::publish_inherited_child_manifest;
use super::error::SplitError;
use super::{RollForwardPlan, SplitCrashPoint, SplitOutcome};

pub(super) async fn roll_forward_split_with_hook<E: Env>(
    env: &E,
    plan: &RollForwardPlan,
    parent_manifest: Option<&SstManifest>,
    crash_after: Option<SplitCrashPoint>,
) -> Result<SplitOutcome, SplitError> {
    if crash_after == Some(SplitCrashPoint::AfterSealBeforeChildManifests) {
        return Err(SplitError::Conflict("injected crash after Seal".to_owned()));
    }
    let store = env.primary_store();
    let now_ms = (env.clock().wall().0 / 1_000).max(1);
    let split_key_hex = encode_hex(&plan.split_key);
    let child_epoch = Epoch(
        plan.parent_epoch
            .0
            .checked_add(1)
            .ok_or_else(|| SplitError::InvalidRequest("epoch overflow".to_owned()))?,
    );
    let left_range = KeyRangeHex {
        min_key_hex: plan.parent_range.min_key_hex.clone(),
        max_key_hex: split_key_hex.clone(),
    };
    let right_range = KeyRangeHex {
        min_key_hex: split_key_hex.clone(),
        max_key_hex: plan.parent_range.max_key_hex.clone(),
    };

    publish_both_child_manifests(
        store,
        plan,
        child_epoch,
        &left_range,
        &right_range,
        parent_manifest,
        now_ms,
        crash_after,
    )
    .await?;

    let lineage = SplitLineage {
        parent_partition_id: plan.parent_partition_id.clone(),
        parent_seal_position: plan.seal_position,
        split_key_hex: split_key_hex.clone(),
    };
    let left_replicas =
        child_replicas_for_profile(plan.tier_profile, &plan.parent_owner, &plan.parent_replicas);
    let right_replicas = child_replicas_for_profile(
        plan.tier_profile,
        &plan.right_child_owner,
        &plan.parent_replicas,
    );
    let left_head = ensure_child_head(
        store,
        &plan.left_child_id,
        plan.generation.get(),
        child_epoch,
        &plan.parent_owner,
        &left_replicas,
        plan.tier_profile,
        plan.retention_class,
        left_range.clone(),
        lineage.clone(),
        10,
    )
    .await?;
    let right_head = ensure_child_head(
        store,
        &plan.right_child_id,
        plan.generation.get(),
        child_epoch,
        &plan.right_child_owner,
        &right_replicas,
        plan.tier_profile,
        plan.retention_class,
        right_range.clone(),
        lineage,
        11,
    )
    .await?;
    if crash_after == Some(SplitCrashPoint::AfterChildHeadsBeforeParentSplit) {
        return Err(SplitError::Conflict(
            "injected crash after child heads".to_owned(),
        ));
    }

    mark_parent_split_complete(store, plan, &split_key_hex).await?;
    if crash_after == Some(SplitCrashPoint::AfterParentSplitBeforeRouting) {
        return Err(SplitError::Conflict(
            "injected crash after parent Split head".to_owned(),
        ));
    }

    let routing_version =
        publish_split_routing(store, plan, child_epoch, &left_range, &right_range, now_ms).await?;

    Ok(SplitOutcome {
        parent_partition_id: plan.parent_partition_id.clone(),
        left_child_id: plan.left_child_id.clone(),
        right_child_id: plan.right_child_id.clone(),
        split_key: plan.split_key.clone(),
        seal_position: plan.seal_position,
        child_epoch,
        routing_version,
        left_head,
        right_head,
    })
}

#[allow(clippy::too_many_arguments)]
async fn publish_both_child_manifests<S: ObjectStore>(
    store: &S,
    plan: &RollForwardPlan,
    child_epoch: Epoch,
    left_range: &KeyRangeHex,
    right_range: &KeyRangeHex,
    parent_manifest: Option<&SstManifest>,
    now_ms: u64,
    crash_after: Option<SplitCrashPoint>,
) -> Result<(), SplitError> {
    let _ = publish_inherited_child_manifest(
        store,
        plan.generation,
        &plan.left_child_id,
        child_epoch,
        left_range,
        &plan.parent_partition_id,
        parent_manifest,
        now_ms,
        1,
    )
    .await?;
    if crash_after == Some(SplitCrashPoint::AfterLeftChildManifest) {
        return Err(SplitError::Conflict(
            "injected crash after left child manifest".to_owned(),
        ));
    }
    let _ = publish_inherited_child_manifest(
        store,
        plan.generation,
        &plan.right_child_id,
        child_epoch,
        right_range,
        &plan.parent_partition_id,
        parent_manifest,
        now_ms,
        2,
    )
    .await?;
    if crash_after == Some(SplitCrashPoint::AfterChildManifestsBeforeHeads) {
        return Err(SplitError::Conflict(
            "injected crash after child manifests".to_owned(),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn ensure_child_head<S: ObjectStore>(
    store: &S,
    child_id: &str,
    generation: u64,
    child_epoch: Epoch,
    owner: &str,
    replicas: &BTreeSet<String>,
    tier_profile: crate::TierProfile,
    retention_class: crate::coord::RetentionClass,
    range: KeyRangeHex,
    lineage: SplitLineage,
    write_nonce: u64,
) -> Result<PartitionHead, SplitError> {
    let candidate = PartitionHead::initial_split_child(
        child_id,
        generation,
        child_epoch,
        owner,
        replicas.clone(),
        tier_profile,
        retention_class,
        range.clone(),
        lineage.clone(),
        write_nonce,
    )?;
    match create_head(store, &candidate).await {
        Ok(_) => Ok(candidate),
        Err(CoordError::HeadAlreadyExists(_)) => {
            let (existing, _) = load_head(store, child_id).await?;
            if existing.range.as_ref() == Some(&range)
                && existing.split_lineage.as_deref() == Some(&lineage)
            {
                Ok(existing)
            } else {
                Err(SplitError::Conflict(format!(
                    "existing child head {child_id} mismatches expected split lineage"
                )))
            }
        }
        Err(err) => Err(err.into()),
    }
}

async fn mark_parent_split_complete<S: ObjectStore>(
    store: &S,
    plan: &RollForwardPlan,
    split_key_hex: &str,
) -> Result<(), SplitError> {
    let result_meta = SplitResultMeta {
        split_key_hex: split_key_hex.to_owned(),
        left_child_id: plan.left_child_id.clone(),
        right_child_id: plan.right_child_id.clone(),
        seal_position: plan.seal_position,
        routing_version: plan.target_routing_version,
    };
    let (head, token) = load_head(store, &plan.parent_partition_id).await?;
    if head.state == PartitionState::Split {
        if head.split_result.as_deref() == Some(&result_meta) {
            return Ok(());
        }
        return Err(SplitError::Conflict(format!(
            "parent {} already Split with different result",
            plan.parent_partition_id
        )));
    }
    let next = head.next_mark_split_complete(result_meta, head.write_nonce.saturating_add(1))?;
    match cas_update_head(store, &token, &next).await? {
        HeadCasOutcome::Committed { .. } => Ok(()),
        HeadCasOutcome::Conflict { current, .. } if current.state == PartitionState::Split => {
            Ok(())
        }
        HeadCasOutcome::Conflict { .. } => Err(SplitError::Conflict(
            "concurrent head update while marking parent Split".to_owned(),
        )),
    }
}

async fn publish_split_routing<S: ObjectStore>(
    store: &S,
    plan: &RollForwardPlan,
    child_epoch: Epoch,
    left_range: &KeyRangeHex,
    right_range: &KeyRangeHex,
    now_ms: u64,
) -> Result<NonZeroU64, SplitError> {
    let (current, ptr_tok) =
        load_latest_routing(store, plan.generation, &plan.namespace, &plan.keyspace).await?;
    if current.version >= plan.target_routing_version
        && current
            .partitions
            .iter()
            .any(|p| p.partition_id == plan.left_child_id && !p.sealed)
    {
        return Ok(current.version);
    }
    let left_replicas: Vec<String> =
        child_replicas_for_profile(plan.tier_profile, &plan.parent_owner, &plan.parent_replicas)
            .into_iter()
            .collect();
    let right_replicas: Vec<String> = child_replicas_for_profile(
        plan.tier_profile,
        &plan.right_child_owner,
        &plan.parent_replicas,
    )
    .into_iter()
    .collect();
    let mut next_partitions = Vec::with_capacity(current.partitions.len() + 2);
    let mut replaced = false;
    for entry in &current.partitions {
        if entry.partition_id == plan.parent_partition_id && !entry.sealed {
            let mut sealed_parent = entry.clone();
            sealed_parent.sealed = true;
            sealed_parent.child_partition_ids =
                vec![plan.left_child_id.clone(), plan.right_child_id.clone()];
            next_partitions.push(sealed_parent);
            next_partitions.push(child_route(
                &plan.left_child_id,
                left_range,
                child_epoch,
                &plan.parent_owner,
                &left_replicas,
            ));
            next_partitions.push(child_route(
                &plan.right_child_id,
                right_range,
                child_epoch,
                &plan.right_child_owner,
                &right_replicas,
            ));
            replaced = true;
        } else {
            next_partitions.push(entry.clone());
        }
    }
    if !replaced {
        return Err(SplitError::Conflict(format!(
            "active parent partition {} not found in routing v{}",
            plan.parent_partition_id,
            current.version.get()
        )));
    }
    let next_table = RoutingTable {
        version: plan.target_routing_version,
        updated_at_ms: now_ms.max(current.updated_at_ms.saturating_add(1)),
        partitions: next_partitions,
        ..current
    };
    let _ = publish_routing_version(store, &next_table, ptr_tok.as_ref()).await?;
    Ok(next_table.version)
}

fn child_replicas_for_profile(
    profile: crate::TierProfile,
    child_owner: &str,
    parent_replicas: &BTreeSet<String>,
) -> BTreeSet<String> {
    if matches!(
        profile,
        crate::TierProfile::Object | crate::TierProfile::MemoryObject
    ) {
        BTreeSet::from([child_owner.to_owned()])
    } else {
        parent_replicas.clone()
    }
}

fn child_route(
    partition_id: &str,
    range: &KeyRangeHex,
    epoch: Epoch,
    owner: &str,
    replicas: &[String],
) -> PartitionRoutingEntry {
    PartitionRoutingEntry {
        partition_id: partition_id.to_owned(),
        min_key_hex: range.min_key_hex.clone(),
        max_key_hex: range.max_key_hex.clone(),
        epoch,
        owner: owner.to_owned(),
        replicas: replicas.to_vec(),
        sealed: false,
        child_partition_ids: Vec::new(),
    }
}
