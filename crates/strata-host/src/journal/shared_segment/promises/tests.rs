use std::os::unix::fs::symlink;

use tempfile::TempDir;

use super::*;
use crate::journal::NodeJournal;
use crate::journal::shared_format::{ControlKind, ControlRecord};
use crate::journal::shared_segment::SegmentRecord;

fn meta(epoch: u64, witness_epoch: u64, witness_position: u64) -> ReplicaMeta {
    ReplicaMeta {
        promised_epoch: Epoch(epoch),
        min_witness_point: LogPoint {
            epoch: Epoch(witness_epoch),
            position: LogPosition(witness_position),
        },
    }
}

fn raw_reset(partition_id: u64) -> SegmentRecord {
    SegmentRecord::Control(ControlRecord {
        kind: ControlKind::Reset,
        partition_id,
        epoch: Epoch(1),
        point: LogPoint::default(),
    })
}

#[test]
fn promises_merge_monotonically_per_partition_and_survive_rotation() {
    let dir = TempDir::new().unwrap();
    let mut node = NodeJournal::open(dir.path(), 48).unwrap();
    node.append(&[raw_reset(3)]).unwrap();
    assert_eq!(node.load_replica_meta(3).unwrap(), None);
    node.save_replica_meta(4, &meta(8, 4, 15)).unwrap();
    node.save_replica_meta(4, &meta(6, 4, 16)).unwrap();
    node.save_replica_meta(4, &meta(11, 3, 99)).unwrap();
    node.save_replica_meta(u64::MAX, &meta(1, 0, 0)).unwrap();
    node.append(&[raw_reset(4)]).unwrap();
    assert_eq!(node.load_replica_meta(4).unwrap(), Some(meta(11, 4, 16)));
    drop(node);

    let reopened = NodeJournal::open(dir.path(), 48).unwrap();
    assert_eq!(
        reopened.load_replica_meta(4).unwrap(),
        Some(meta(11, 4, 16))
    );
    assert_eq!(reopened.load_replica_meta(3).unwrap(), None);
    assert_eq!(
        reopened.load_replica_meta(u64::MAX).unwrap(),
        Some(meta(1, 0, 0))
    );
}

#[test]
fn corrupt_or_foreign_promises_never_authorize_a_merge() {
    let dir = TempDir::new().unwrap();
    let journal = LockedDirectory::open(dir.path()).unwrap();
    let mut store = PromiseStore::open(&journal, PromiseDirectory::CreateIfMissing).unwrap();
    store.save(&journal, 15, &meta(3, 2, 1)).unwrap();
    let foreign = fs::read(store.path(15)).unwrap();
    fs::write(store.path(16), &foreign).unwrap();
    assert!(matches!(
        store.load(&journal, 16),
        Err(LogError::Corrupt(message)) if message.contains("invalid replica promise")
    ));

    let mut damaged = foreign;
    damaged[20] ^= 1;
    fs::write(store.path(15), &damaged).unwrap();
    assert!(matches!(
        store.save(&journal, 15, &meta(7, 6, 5)),
        Err(LogError::Corrupt(message)) if message.contains("invalid replica promise")
    ));
    assert_eq!(fs::read(store.path(15)).unwrap(), damaged);
}

#[test]
fn an_uncertain_promise_fails_closed_until_reopen() {
    let dir = TempDir::new().unwrap();
    let journal = LockedDirectory::open(dir.path()).unwrap();
    let mut store = PromiseStore::open(&journal, PromiseDirectory::CreateIfMissing).unwrap();
    store.save(&journal, 15, &meta(3, 2, 1)).unwrap();
    let result = store.save_with(&journal, 15, &meta(7, 6, 5), |store, journal, id, meta| {
        store.publish(journal, id, meta)?;
        Err(LogError::Io("injected uncertain acknowledgement".into()))
    });
    assert!(result.is_err());
    assert!(store.load(&journal, 15).is_err());
    assert!(store.save(&journal, 15, &meta(4, 3, 2)).is_err());
    drop(store);
    drop(journal);

    let mut node = NodeJournal::open(dir.path(), 48).unwrap();
    assert_eq!(node.load_replica_meta(15).unwrap(), Some(meta(7, 6, 5)));
    node.save_replica_meta(15, &meta(4, 3, 2)).unwrap();
    assert_eq!(node.load_replica_meta(15).unwrap(), Some(meta(7, 6, 5)));
}

#[test]
fn promise_directory_is_never_opened_through_a_symlink() {
    let dir = TempDir::new().unwrap();
    let target = TempDir::new().unwrap();
    let path = dir.path().join(DIRECTORY);
    symlink(target.path(), &path).unwrap();
    assert_invalid_promise_directory(dir.path(), &path);
    assert_eq!(fs::read_dir(target.path()).unwrap().count(), 0);
}

#[test]
fn a_file_in_place_of_the_promise_directory_is_corrupt() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(DIRECTORY);
    fs::write(&path, b"not a promise directory").unwrap();
    assert_invalid_promise_directory(dir.path(), &path);
}

fn assert_invalid_promise_directory(dir: &Path, path: &Path) {
    assert!(matches!(
        NodeJournal::open(dir, 48),
        Err(LogError::Corrupt(message)) if message.contains(path.to_str().unwrap())
    ));
}
