//! Graceful zero-fence ownership handoff and routing updates for stateless `object` and
//! `memory-object` partitions (`O1`, KEDA host scale-out & `DrainNode`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use rand::RngCore;
use strata_substrate::{Clock, Env, Epoch, LogPosition, VersionToken};

use crate::archive::{ArchivePartition, PhysicalSlot, UploadHandle, read_slot, segment_path_in};
use crate::catalog::{CatalogError, RoutingTable, load_latest_routing, publish_routing_version};
use crate::coord::{HeadCasOutcome, PartitionHead, cas_update_head, head_path, load_head};

use super::cache::OblogMemoryPolicy;
use super::storage::load_existing_base_position;
use super::takeover::{MAX_TAKEOVER_SCAN_SLOTS, collect_trusted_frames, load_all_owner_history};
use super::{CommittedOblogFrame, OblogError, OblogOwner, require_stateless_profile};

const MAX_ROUTING_CAS_RETRIES: usize = 8;

/// Summary returned by [`execute_stateless_handoff`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatelessHandoffOutcome {
    pub partition_id: String,
    pub from_owner: String,
    pub to_owner: String,
    pub new_epoch: Epoch,
    pub folded_manifest_version: Option<u64>,
    pub routing_version: Option<u64>,
}

/// Gracefully hands off ownership of an active stateless `object`/`memory-object` partition to
/// `target_node_id` (at its live `target_node_epoch` incarnation):
/// 1. Folds any dirty overlay to SST so the target starts directly from the SST manifest without
///    replaying segments or placing an `STFN` fence on the source node's shared canonical stream.
/// 2. Immediately fences the local `OblogOwner` so no post-fold writes can commit concurrently.
/// 3. CAS-updates `PartitionHead` to `owner = target_node_id`, `owner_node_epoch = target_node_epoch`,
///    `replicas = {target_node_id}`, `activated = false`, `epoch = epoch + 1`.
/// 4. Optionally updates `RoutingTable` (`v + 1`) when `catalog_route = Some((gen, ns, ks))`.
pub async fn execute_stateless_handoff<E: Env>(
    env: &E,
    owner: &mut OblogOwner,
    target_node_id: impl Into<String>,
    target_node_epoch: NonZeroU64,
    catalog_route: Option<(NonZeroU64, &str, &str)>,
) -> Result<StatelessHandoffOutcome, OblogError> {
    owner.require_active()?;
    let target_node_id = target_node_id.into();
    let from_owner = owner.head().owner.clone();
    let partition_id = owner.head().partition_id.clone();
    if target_node_id.is_empty() || target_node_id == from_owner {
        return Err(OblogError::InvalidPartition(format!(
            "invalid stateless handoff target {target_node_id:?} from {from_owner:?}"
        )));
    }

    let folded_manifest_version = owner.fold_to_sst(env).await?;

    let (current_head, current_token) = load_head(env.primary_store(), &partition_id).await?;
    if current_head.owner != from_owner || current_head.epoch != owner.head().epoch {
        owner.mark_fenced();
        return Err(OblogError::HeadConflict(head_path(&partition_id)?));
    }
    let nonce = env.with_rng(RngCore::next_u64);
    let next_head =
        current_head.next_stateless_handoff(target_node_id.clone(), target_node_epoch, nonce)?;

    let committed = commit_stateless_handoff_head(
        env.primary_store(),
        owner,
        &partition_id,
        &current_token,
        &next_head,
    )
    .await?;

    let routing_version = if let Some((generation, ns, ks)) = catalog_route {
        update_routing_partition_owner(
            env,
            generation,
            ns,
            ks,
            &partition_id,
            &target_node_id,
            committed.epoch,
            Some(&committed),
        )
        .await?
    } else {
        None
    };

    Ok(StatelessHandoffOutcome {
        partition_id,
        from_owner,
        to_owner: target_node_id,
        new_epoch: committed.epoch,
        folded_manifest_version,
        routing_version,
    })
}

async fn commit_stateless_handoff_head<S: strata_substrate::ObjectStore>(
    store: &S,
    owner: &mut OblogOwner,
    partition_id: &str,
    current_token: &VersionToken,
    next_head: &PartitionHead,
) -> Result<PartitionHead, OblogError> {
    match cas_update_head(store, current_token, next_head).await {
        Ok(HeadCasOutcome::Committed { head, .. }) => {
            owner.mark_fenced();
            Ok(head)
        }
        Ok(HeadCasOutcome::Conflict { .. }) => {
            owner.mark_fenced();
            Err(OblogError::HeadConflict(head_path(partition_id)?))
        }
        Err(err) => {
            if matches!(
                err,
                crate::coord::CoordError::Store(strata_substrate::StoreError::Indeterminate(_))
            ) {
                owner.mark_fenced();
            }
            Err(err.into())
        }
    }
}

/// Resumes a stateless `object` or `memory-object` partition already activated by the **same**
/// `(node_id, node_epoch)` incarnation (for example, after a scale-to-zero `DrainNode(drain=true)`
/// fold + step-down followed by `DrainNode(drain=false)` on the same pod).
///
/// Reads any already-landed segments in `(node_id, node_epoch)` without writing an `STFN` fence
/// (returning [`OblogError::Fenced`] if a remote node already fenced this incarnation), loads the
/// SST manifest base, and reconstructs [`OblogOwner`] with exact `next_position` continuity.
pub async fn resume_same_incarnation_oblog<E: Env>(
    env: &E,
    node_id: impl Into<String>,
    node_epoch: NonZeroU64,
    head: PartitionHead,
    head_token: VersionToken,
    upload: UploadHandle,
) -> Result<OblogOwner, OblogError> {
    let node_id = node_id.into();
    require_stateless_profile(head.tier_profile)?;
    if !head.activated || head.owner != node_id || head.owner_node_epoch != node_epoch.get() {
        return Err(OblogError::Fenced);
    }
    let partition = ArchivePartition::parse(&head.partition_id)
        .ok_or_else(|| OblogError::InvalidPartition(head.partition_id.clone()))?;
    let store = env.primary_store();
    let mut segments = Vec::new();
    for sequence in 1..=MAX_TAKEOVER_SCAN_SLOTS {
        let path = segment_path_in(
            Some(&partition),
            head.generation,
            head.retention_class,
            &node_id,
            node_epoch.get(),
            sequence,
        )?;
        match read_slot(store, &path, node_epoch.get(), sequence).await? {
            PhysicalSlot::Segment(segment) => segments.push(segment),
            PhysicalSlot::Fence(_) => return Err(OblogError::Fenced),
            PhysicalSlot::Missing => break,
        }
        tokio::task::yield_now().await;
    }
    let full_history = load_all_owner_history(store, &head).await?;
    let mut trusted_by_pos: BTreeMap<LogPosition, CommittedOblogFrame> = BTreeMap::new();
    collect_trusted_frames(
        &partition,
        &full_history,
        &node_id,
        node_epoch.get(),
        &segments,
        &mut trusted_by_pos,
    )?;
    let generation = NonZeroU64::new(head.generation).unwrap_or(NonZeroU64::MIN);
    let (has_sst_base, base_applied_position) =
        load_existing_base_position(env, generation, &head.partition_id).await?;
    let replayed: Vec<CommittedOblogFrame> = trusted_by_pos.into_values().collect();
    OblogOwner::new_with_base(
        node_id,
        node_epoch,
        head,
        head_token,
        upload,
        replayed,
        has_sst_base,
        base_applied_position,
        OblogMemoryPolicy::default(),
    )
}

/// CAS-updates the active `RoutingTable` entry for `partition_id` to advertise `new_owner` and
/// `new_epoch`, retrying on concurrent routing version conflicts up to `MAX_ROUTING_CAS_RETRIES`.
///
/// Returns `Ok(Some(new_version))` when updated, or `Ok(None)` if the routing table does not
/// exist, the partition is already sealed, or `new_owner` + `new_epoch` are already advertised.
#[allow(clippy::too_many_arguments)]
pub async fn update_routing_partition_owner<E: Env>(
    env: &E,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    partition_id: &str,
    new_owner: &str,
    new_epoch: Epoch,
    head_hint: Option<&PartitionHead>,
) -> Result<Option<u64>, OblogError> {
    let store = env.primary_store();
    for _ in 0..MAX_ROUTING_CAS_RETRIES {
        let (current, ptr_tok) =
            match load_latest_routing(store, generation, namespace, keyspace).await {
                Ok(loaded) => loaded,
                Err(CatalogError::RoutingNotFound { .. }) => return Ok(None),
                Err(err) => {
                    return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                        err.to_string(),
                    )));
                }
            };
        let Some(next_table) =
            build_reassigned_routing(&current, env, partition_id, new_owner, new_epoch, head_hint)
        else {
            return Ok(None);
        };
        match publish_routing_version(store, &next_table, ptr_tok.as_ref()).await {
            Ok(_) => return Ok(Some(next_table.version.get())),
            Err(CatalogError::VersionConflict { .. }) => {}
            Err(err) => {
                return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                    err.to_string(),
                )));
            }
        }
    }
    Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
        format!(
            "exhausted {MAX_ROUTING_CAS_RETRIES} routing table CAS retries for {namespace}/{keyspace} partition {partition_id}"
        ),
    )))
}

fn build_reassigned_routing<E: Env>(
    current: &RoutingTable,
    env: &E,
    partition_id: &str,
    new_owner: &str,
    new_epoch: Epoch,
    head_hint: Option<&PartitionHead>,
) -> Option<RoutingTable> {
    let next_ver = current.version.checked_add(1)?;
    let mut partitions = current.partitions.clone();
    let entry = partitions
        .iter_mut()
        .find(|p| p.partition_id == partition_id && !p.sealed)?;
    if entry.epoch > new_epoch || (entry.epoch == new_epoch && entry.owner == new_owner) {
        return None;
    }
    new_owner.clone_into(&mut entry.owner);
    entry.epoch = new_epoch;
    if let Some(head) = head_hint {
        entry.replicas = head.replicas.iter().cloned().collect();
    } else if !entry.replicas.iter().any(|r| r == new_owner) {
        entry.replicas.push(new_owner.to_owned());
    }
    let now_ms = (env.clock().wall().0 / 1_000).max(1);
    Some(RoutingTable {
        version: next_ver,
        updated_at_ms: now_ms.max(current.updated_at_ms.saturating_add(1)),
        partitions,
        ..current.clone()
    })
}
