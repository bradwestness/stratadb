use std::cell::Cell;

use crate::runtime::partition_startup::{ReclaimedStartupTarget, retry_reclaimed_proof};

use super::super::shared_live::slot_path;
use super::*;

#[tokio::test]
async fn reclaimed_shared_only_owner_restarts_with_an_inherited_pin_at_or_before_the_cut() {
    Box::pin(assert_restarts_with_inherited_pin(InheritedPin::AtCut)).await;
    Box::pin(assert_restarts_with_inherited_pin(InheritedPin::BeforeCut)).await;
}

#[tokio::test]
async fn reclaimed_shared_only_owner_restarts_with_an_inherited_pin_beyond_its_tip() {
    Box::pin(assert_restarts_with_inherited_pin(InheritedPin::BeyondTip)).await;
}

#[tokio::test]
async fn reclaimed_shared_only_owner_restarts_with_a_stale_entry_at_the_inherited_pin() {
    Box::pin(assert_restarts_with_inherited_pin(
        InheritedPin::ConflictingTip,
    ))
    .await;
}

#[derive(Clone, Copy)]
enum InheritedPin {
    BeforeCut,
    AtCut,
    BeyondTip,
    ConflictingTip,
}

async fn assert_restarts_with_inherited_pin(inherited_pin: InheritedPin) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let claim = Box::pin(prepare_inherited_claim(path, inherited_pin)).await;
    if matches!(
        inherited_pin,
        InheritedPin::BeyondTip | InheritedPin::ConflictingTip
    ) {
        let (_, restarted) = open_reclaimed_startup(&shared_config(path)).await;
        assert_replayed_pin_startup(&restarted.replica, &claim).await;
    }
    assert_restarts_shared_owner(path, &claim.store, &claim.pending, claim.cut, claim.written)
        .await;
}

struct InheritedClaim {
    store: FilesystemObjectStore,
    previous: PartitionHead,
    pending: PartitionHead,
    local_tip: LogPoint,
    pin: LogPoint,
    cut: LogPoint,
    written: LogPoint,
}

async fn prepare_inherited_claim(path: &Path, inherited_pin: InheritedPin) -> InheritedClaim {
    let (store, before, cut, written) = prepare_shared_owner(path, Some(PEER)).await;
    let (before, peer_tip) = if matches!(inherited_pin, InheritedPin::ConflictingTip) {
        append_unarchived_entry(path, written).await;
        activate_peer(path, &store, &before, written).await
    } else {
        (before, written)
    };
    let pending = publish_peer_claim(path, &store, &before, cut, peer_tip, inherited_pin).await;
    let pin = pending.sealed_recovery_anchor.as_ref().unwrap();
    if matches!(inherited_pin, InheritedPin::BeyondTip) {
        let log = open_quorum_journal(&journal_path(path, OWNER));
        log.append(Some(LogPosition(written.position.0 - 1)), &[])
            .await
            .unwrap();
    }
    let (env, startup) = open_reclaimed_startup(&shared_config(path)).await;
    assert!(startup.replica.commit_index().await > cut.position);
    let env = reboot_for_claim(env, &store, OWNER, ActivationFault::AfterClaim).await;
    store.delete(&liveness_path(PEER).unwrap()).await.unwrap();
    interrupt_staged_claim(&startup.replica, env, OWNER, &pending, cut).await;
    let (inherited, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(inherited.owner, OWNER);
    assert_eq!(inherited.sealed_recovery_anchor.as_ref(), Some(pin));
    let local_tip = startup.replica.last_point().await;
    match inherited_pin {
        InheritedPin::BeforeCut | InheritedPin::AtCut => {}
        InheritedPin::BeyondTip => assert!(local_tip.position < pin.point.position),
        InheritedPin::ConflictingTip => {
            assert_eq!(local_tip.position, pin.point.position);
            assert!(local_tip.epoch < pin.point.epoch);
        }
    }
    InheritedClaim {
        store,
        previous: before,
        pending: inherited,
        local_tip,
        pin: pin.point,
        cut,
        written,
    }
}

async fn assert_replayed_pin_startup(replica: &ReplicaState, claim: &InheritedClaim) {
    assert_eq!(replica.last_point().await, claim.local_tip);
    let committed = replica.commit_index().await;
    assert!(claim.cut.position < committed && committed < claim.pin.position);
}

#[tokio::test]
async fn reclaimed_pending_owner_retries_unavailable_suffix_catalog_listing() {
    Box::pin(assert_suffix_failure(SuffixFault::Catalog)).await;
}

#[tokio::test]
async fn reclaimed_pending_owner_retries_unavailable_suffix_slot_read() {
    Box::pin(assert_suffix_failure(SuffixFault::Slot)).await;
}

#[tokio::test]
async fn reclaimed_pending_owner_rejects_invalid_suffix_slot_read() {
    Box::pin(assert_suffix_failure(SuffixFault::InvalidSlot)).await;
}

#[derive(Clone, Copy)]
enum SuffixFault {
    Catalog,
    Slot,
    InvalidSlot,
}

async fn assert_suffix_failure(fault: SuffixFault) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let claim = Box::pin(prepare_inherited_claim(path, InheritedPin::BeyondTip)).await;
    let record = load_head(&claim.store, PARTITION).await.unwrap();
    assert_eq!(record.0, claim.pending);
    let env = TestEnv::new(open_quorum_journal(&journal_path(path, OWNER)))
        .await
        .with_store(claim.store.clone());
    let env = match fault {
        SuffixFault::Catalog => env.busy_listing(
            ObjectPath::parse(format!(
                "gen-{}/catalogs/{}/{}",
                claim.previous.generation, claim.previous.owner, claim.previous.owner_node_epoch
            ))
            .unwrap(),
        ),
        SuffixFault::Slot | SuffixFault::InvalidSlot => {
            let slot = slot_path(&claim.previous, claim.previous.retention_class, 1);
            let error = match fault {
                SuffixFault::InvalidSlot => StoreError::Invalid("invalid suffix slot read".into()),
                _ => StoreError::Unavailable("suffix slot read busy".into()),
            };
            env.fail_readback(slot, error)
        }
    };
    let policy = crate::runtime::TakeoverPolicy::configured(&shared_config(path))
        .unwrap()
        .unwrap();
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let admissions = Cell::new(0);
    let result = retry_reclaimed_proof(&env, &replica, |head| {
        assert_eq!(head, &record.0);
        admissions.set(admissions.get() + 1);
        Ok(Some(ReclaimedStartupTarget::PendingSealedOwner(
            OWNER,
            policy.streams().retention(),
        )))
    })
    .await;
    if matches!(fault, SuffixFault::InvalidSlot) {
        let error = result.unwrap_err();
        assert!(format!("{error:#}").contains("invalid suffix slot read"));
        assert_eq!(admissions.get(), 1);
        assert_eq!(replica.commit_index().await, LogPosition(0));
    } else {
        let (installed, anchor) = result.unwrap().unwrap();
        assert_eq!(installed, record);
        assert_eq!(admissions.get(), 2);
        assert_eq!(anchor.base.point, claim.cut);
        assert_replayed_pin_startup(&replica, &claim).await;
    }
}

async fn append_unarchived_entry(path: &Path, written: LogPoint) {
    let log = open_quorum_journal(&journal_path(path, OWNER));
    let mut entry = log.read(written.position, 1).await.unwrap().remove(0);
    entry.position = LogPosition(written.position.0 + 1);
    log.append(None, &[entry]).await.unwrap();
}

async fn publish_peer_claim(
    path: &Path,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    cut: LogPoint,
    written: LogPoint,
    inherited_pin: InheritedPin,
) -> PartitionHead {
    let (env, replica) = open_peer_replica(path).await;
    let expected_pin = match inherited_pin {
        InheritedPin::BeforeCut => LogPoint {
            position: before.owner_history[&cut.epoch.0].first_position.unwrap(),
            epoch: cut.epoch,
        },
        InheritedPin::AtCut => cut,
        InheritedPin::BeyondTip | InheritedPin::ConflictingTip => written,
    };
    replica.advance_commit_index(expected_pin.position).await;
    let env = reboot_for_claim(env, store, PEER, ActivationFault::AfterClaim).await;
    store.delete(&liveness_path(OWNER).unwrap()).await.unwrap();
    interrupt_staged_claim(&replica, env, PEER, before, LogPoint::default()).await;
    let (pending, _) = load_head(store, PARTITION).await.unwrap();
    assert_eq!(pending.owner, PEER);
    let pin = pending.sealed_recovery_anchor.as_ref().unwrap();
    assert_eq!(pin.point, expected_pin);

    pending
}
