use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_substrate::memory::{ManualClock, MemoryObjectStore};
use strata_substrate::{Epoch, LogPosition, ObjectStore};

use super::*;
use crate::coord::{
    BootRetirement, HeadCasOutcome, LivenessTracker, MAX_OWNER_HISTORY, OwnerHistoryEntry,
    cas_update_head, create_head, head_path, load_head, load_owner_history_entry,
};

#[derive(Deserialize)]
struct PreviousRevision {
    #[serde(
        rename = "revision",
        alias = "head_version",
        alias = "checkpoint_revision",
        alias = "retirement_revision",
        alias = "retirement_checkpoint_revision"
    )]
    _revision: u64,
}

#[derive(Deserialize)]
struct StagedRevision {
    #[serde(
        rename = "revision",
        alias = "checkpoint_revision",
        alias = "staged_a5_revision",
        alias = "retirement_staged_a5_revision"
    )]
    _revision: u64,
}

fn initial() -> PartitionHead {
    PartitionHead::initial("p0", "node-a", BTreeSet::from(["node-a".to_owned()]), 1).unwrap()
}

fn staged(head: &PartitionHead) -> PartitionHead {
    head.next_activate_with_node_epoch(
        2,
        Some(LogPosition(1)),
        NonZeroU64::new(7),
        A5ArchiveMode::Staged,
    )
    .unwrap()
}

#[test]
fn fence_serial_requires_a_checksum_bound_to_the_head() {
    let head = initial();
    let serial = NonZeroU64::MIN;
    let bytes = head.encode_with_fence_serial(Some(serial)).unwrap();
    assert_eq!(
        PartitionHead::decode_with_fence_serial(&bytes).unwrap(),
        (head, Some(serial))
    );

    let wire: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(&bytes).unwrap();
    assert!(serde_json::from_slice::<PreviousRevision>(&bytes).is_err());
    for fields in [
        &["journal_cut_fence_serial"][..],
        &["journal_cut_fence_crc32c"],
        &["journal_cut_fence_serial", "journal_cut_fence_crc32c"],
    ] {
        let mut incomplete = wire.clone();
        for field in fields {
            incomplete.remove(*field).unwrap();
        }
        let bytes = serde_json::to_vec(&incomplete).unwrap();
        assert!(matches!(
            PartitionHead::from_json_bytes(&bytes),
            Err(CoordError::Codec(_))
        ));
    }
    for (field, value) in [
        ("journal_cut_fence_serial", 2.into()),
        ("generation", 2.into()),
        ("partition_id", "p1".into()),
        ("journal_cut_fence_revision", 2.into()),
    ] {
        let mut corrupt = wire.clone();
        corrupt.insert(field.into(), value);
        let bytes = serde_json::to_vec(&corrupt).unwrap();
        assert!(matches!(
            PartitionHead::from_json_bytes(&bytes),
            Err(CoordError::Codec(_))
        ));
    }

    let mut unmarked = wire;
    let revision = unmarked.remove("journal_cut_fence_revision").unwrap();
    unmarked.insert("revision".into(), revision);
    assert!(matches!(
        PartitionHead::from_json_bytes(&serde_json::to_vec(&unmarked).unwrap()),
        Err(CoordError::Codec(_))
    ));
}

#[test]
fn staged_a5_head_requires_the_staged_revision_alias() {
    let original = initial();
    let legacy = original.to_json_bytes().unwrap();
    assert!(serde_json::from_slice::<PreviousRevision>(&legacy).is_ok());
    let legacy = PartitionHead::from_json_bytes(&legacy).unwrap();
    assert_eq!(legacy.a5_archive_mode(), A5ArchiveMode::Legacy);

    let head = staged(&legacy);
    let encoded = head.to_json_bytes().unwrap();
    assert!(serde_json::from_slice::<PreviousRevision>(&encoded).is_err());
    assert_eq!(PartitionHead::from_json_bytes(&encoded).unwrap(), head);
    let mut body: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    let fields = body.as_object_mut().unwrap();
    let revision = fields.remove("staged_a5_revision").unwrap();
    fields.insert("revision".to_owned(), revision);
    let misleading = serde_json::to_vec(&body).unwrap();
    assert!(matches!(
        PartitionHead::from_json_bytes(&misleading),
        Err(CoordError::Codec(_))
    ));
}

#[tokio::test]
async fn shared_a5_cutover_survives_history_spill_and_fences_staged_readers() {
    let store = MemoryObjectStore::default();
    let head = staged(&initial());
    assert!(serde_json::from_slice::<StagedRevision>(&head.to_json_bytes().unwrap()).is_ok());
    let token = create_head(&store, &head).await.unwrap();
    let next = head.next_enable_shared_a5(9).unwrap();
    let HeadCasOutcome::Committed {
        mut head,
        mut token,
    } = cas_update_head(&store, &token, &next).await.unwrap()
    else {
        panic!("expected the cutover to commit");
    };
    let shared_entry = head.owner_history[&1].clone();
    let path = head_path("p0").unwrap();
    assert!(
        serde_json::from_slice::<StagedRevision>(&store.get(&path, None).await.unwrap().bytes)
            .is_err()
    );

    for boot in 8..=8 + u64::try_from(MAX_OWNER_HISTORY).unwrap() {
        let mut next = head
            .next_takeover_with_node_epoch(
                "node-a",
                boot,
                boot,
                Some(super::super::super::ArchiveFenceRef {
                    survivor_node: "node-a".into(),
                    next_seq: 2,
                }),
            )
            .unwrap();
        next.sealed_recovery_required = true;
        if !head.activated {
            head.record_abandoned_predecessor(&mut next).unwrap();
        }
        let HeadCasOutcome::Committed {
            head: committed,
            token: version,
        } = cas_update_head(&store, &token, &next).await.unwrap()
        else {
            panic!("expected the sealed claim to commit");
        };
        (head, token) = (committed, version);
    }
    assert!(!head.owner_history.contains_key(&1));
    assert_eq!(
        load_owner_history_entry(&store, &head, Epoch(1))
            .await
            .unwrap(),
        Some(shared_entry)
    );
    let bytes = store.get(&path, None).await.unwrap().bytes;
    assert!(serde_json::from_slice::<StagedRevision>(&bytes).is_err());
    assert_eq!(PartitionHead::from_json_bytes(&bytes).unwrap(), head);
    let mut json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    json["shared_a5_since_epoch"] = 2.into();
    assert!(PartitionHead::from_json_bytes(&serde_json::to_vec(&json).unwrap()).is_err());
}

#[tokio::test]
async fn spilled_staged_history_keeps_the_reader_fence() {
    let store = MemoryObjectStore::default();
    let staged = staged(&initial());
    let mut token = create_head(&store, &staged).await.unwrap();
    let mut head = staged.clone();
    let path = head_path("p0").unwrap();
    // Test the first spill and a later legacy spill that links to it.
    for step in 1..=MAX_OWNER_HISTORY + 1 {
        let mut next = head
            .next_shrink_degraded("node-a", head.write_nonce + 1)
            .unwrap();
        next.staged_a5_checkpoint_epoch = None;
        let HeadCasOutcome::Committed {
            head: current,
            token: committed,
        } = cas_update_head(&store, &token, &next).await.unwrap()
        else {
            panic!("expected the successor claim to commit");
        };
        (head, token) = (current, committed);
        if step >= MAX_OWNER_HISTORY {
            assert!(!head.owner_history.contains_key(&1));
            let bytes = store.get(&path, None).await.unwrap().bytes;
            assert!(serde_json::from_slice::<PreviousRevision>(&bytes).is_err());
            assert_eq!(
                load_head(&store, "p0").await.unwrap(),
                (head.clone(), token.clone())
            );
            assert_eq!(head.staged_a5_checkpoint_epoch, NonZeroU64::new(1));
        }
    }
    assert_eq!(
        load_owner_history_entry(&store, &head, Epoch(1))
            .await
            .unwrap()
            .as_ref(),
        staged.owner_history.get(&1)
    );

    let mut downgraded: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&store.get(&path, None).await.unwrap().bytes).unwrap();
    let revision = downgraded.remove("staged_a5_revision").unwrap();
    downgraded.insert("checkpoint_revision".into(), revision);
    downgraded.remove("staged_a5_checkpoint_epoch").unwrap();
    assert!(PartitionHead::from_json_bytes(&serde_json::to_vec(&downgraded).unwrap()).is_err());

    let BootRetirement::Pending(retirement) = LivenessTracker::default()
        .prepare_retirement(&store, "node-a", 7, &ManualClock::default())
        .await
        .unwrap()
    else {
        panic!("expected a retirement intent for the missing boot");
    };
    assert!(
        retirement
            .reserve(
                &store,
                "p0",
                &token,
                || Ok(()),
                async || Ok::<_, CoordError>(())
            )
            .await
            .unwrap()
    );
    let bytes = store.get(&path, None).await.unwrap().bytes;
    assert!(serde_json::from_slice::<PreviousRevision>(&bytes).is_err());
    assert_eq!(load_head(&store, "p0").await.unwrap(), (head, token));
}

#[test]
fn stage_marker_and_checkpoint_checksum_are_both_required() {
    let mut head = initial();
    head.epoch = Epoch(2);
    head.owner_history = [(2, OwnerHistoryEntry::new(head.epoch, &head.owner))].into();
    head.history_checkpoint =
        Some(ObjectPath::parse("gen-1/partitions/p0/history/e-000000000001.json").unwrap());
    let head = staged(&head);
    let bytes = head.to_json_bytes().unwrap();
    assert_eq!(PartitionHead::from_json_bytes(&bytes).unwrap(), head);

    let mut missing_checksum: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(
        missing_checksum
            .as_object_mut()
            .unwrap()
            .remove("history_checkpoint_crc32c")
            .is_some()
    );
    assert!(
        PartitionHead::from_json_bytes(&serde_json::to_vec(&missing_checksum).unwrap()).is_err()
    );
    let mut changed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    changed["owner_history"]["2"]["last_position"] = serde_json::Value::from(2_u64);
    assert!(PartitionHead::from_json_bytes(&serde_json::to_vec(&changed).unwrap()).is_err());
}

#[test]
fn fenced_head_rejects_missing_checkpoint_and_checksum() {
    let mut head = initial();
    head.epoch = Epoch(2);
    head.owner_history = [(2, OwnerHistoryEntry::new(head.epoch, &head.owner))].into();
    head.history_checkpoint =
        Some(ObjectPath::parse("gen-1/partitions/p0/history/e-000000000001.json").unwrap());
    let bytes = head
        .encode_with_fence_serial(Some(NonZeroU64::MIN))
        .unwrap();
    assert_eq!(PartitionHead::from_json_bytes(&bytes).unwrap(), head);
    let mut fields: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&bytes).unwrap();
    fields.remove("history_checkpoint").unwrap();
    fields.remove("history_checkpoint_crc32c").unwrap();
    assert!(matches!(
        PartitionHead::from_json_bytes(&serde_json::to_vec(&fields).unwrap()),
        Err(CoordError::Codec(_))
    ));
}

#[tokio::test]
async fn acknowledging_a5_cannot_drop_the_activated_archive_mode() {
    let store = MemoryObjectStore::default();
    let head = staged(&initial());
    let token = create_head(&store, &head).await.unwrap();
    let mut downgrade = head.next_acknowledge_a5(3, LogPosition(2)).unwrap();
    downgrade.owner_history.get_mut(&1).unwrap().a5_archive_mode = A5ArchiveMode::Legacy;
    assert!(matches!(
        cas_update_head(&store, &token, &downgrade).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert_eq!(load_head(&store, "p0").await.unwrap(), (head, token));
}

#[tokio::test]
async fn successor_retains_the_previous_epochs_archive_mode() {
    let store = MemoryObjectStore::default();
    let head = staged(&initial());
    let token = create_head(&store, &head).await.unwrap();
    let boot = NonZeroU64::new(8).unwrap();
    let next = head.next_restart_owner(boot, 3).unwrap();
    let HeadCasOutcome::Committed {
        head: pending,
        token,
    } = cas_update_head(&store, &token, &next).await.unwrap()
    else {
        panic!("expected the restart claim to commit");
    };
    assert_eq!(pending.a5_archive_mode(), A5ArchiveMode::Legacy);
    let activated = pending
        .next_activate_with_node_epoch(4, Some(LogPosition(2)), Some(boot), A5ArchiveMode::Legacy)
        .unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &activated).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let (current, _) = load_head(&store, "p0").await.unwrap();
    assert_eq!(current.a5_archive_mode(), A5ArchiveMode::Legacy);
    assert_eq!(current.owner_history[&1], head.owner_history[&1]);
    let fields: serde_json::Value =
        serde_json::from_slice(&current.to_json_bytes().unwrap()).unwrap();
    assert_eq!(fields["staged_a5_revision"], current.revision);
}
