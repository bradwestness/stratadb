use std::fs;
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};
use tempfile::TempDir;

use super::FilesystemObjectStore;
use super::io::{LOCK_FILE_NAME, OBJECT_MAGIC, open_lock_file};

#[tokio::test]
async fn filesystem_object_store_passes_conformance_suite() {
    let dir = TempDir::new().expect("tempdir");
    let store = Arc::new(FilesystemObjectStore::open(dir.path()).expect("open fs store"));
    run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
        .await
        .expect("filesystem object store must pass OS1-OS11");
}

#[tokio::test]
async fn single_file_layout_sweeps_stale_tmp_only_when_unlocked() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open");
    assert!(!dir.path().join("tokens").exists());

    let stale = dir.path().join("tmp").join("abandoned.tmp");
    fs::write(&stale, b"partial-write").expect("write stale tmp");

    // While another handle holds the exclusive lock, open() must not delete active tmp files.
    let lock = open_lock_file(&dir.path().join(LOCK_FILE_NAME)).expect("open lock");
    lock.lock().expect("acquire exclusive lock");
    let _other = FilesystemObjectStore::open(dir.path()).expect("open while locked");
    assert!(
        stale.exists(),
        "active tmp file must not be deleted while locked"
    );
    drop(lock);

    // Once unlocked, reopening sweeps stale tmp files.
    let _reopened = FilesystemObjectStore::open(dir.path()).expect("reopen unlocked");
    assert!(
        !stale.exists(),
        "stale tmp file must be swept on unlocked open"
    );
    drop(store);
}

#[tokio::test]
async fn directory_and_file_namespaces_do_not_collide() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open");
    let parent = ObjectPath::parse("partitions/p1").expect("parent");
    let child = ObjectPath::parse("partitions/p1/head").expect("child");

    store
        .put(&child, Bytes::from_static(b"head-v1"), PutMode::Create)
        .await
        .expect("create child");

    // Parent path is a directory on disk, not an object.
    assert!(matches!(
        store.get(&parent, None).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.head(&parent).await,
        Err(StoreError::NotFound(_))
    ));
    store
        .delete(&parent)
        .await
        .expect("OS8 idempotent delete on dir prefix");

    // Object at parent path can coexist with child objects under parent/.
    let parent_stored = store
        .put(&parent, Bytes::from_static(b"parent-obj"), PutMode::Create)
        .await
        .expect("create parent object alongside child dir");
    assert_eq!(
        store.get(&parent, None).await.expect("get parent").bytes,
        Bytes::from_static(b"parent-obj")
    );
    let listed = store
        .list(Some(&parent), None)
        .await
        .expect("list under parent");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].path, child);

    store.delete(&child).await.expect("delete child");
    assert_eq!(
        store
            .head(&parent)
            .await
            .expect("parent survives child delete")
            .token,
        parent_stored.token
    );
    store.delete(&parent).await.expect("delete parent");
    store
        .put(&parent, Bytes::from_static(b"recreated"), PutMode::Create)
        .await
        .expect("recreate parent after pruning empty dirs");
}

#[tokio::test]
async fn multi_handle_concurrent_create_and_cas_enforce_os1_os2() {
    let dir = TempDir::new().expect("tempdir");
    let path = ObjectPath::parse("cluster/fence").expect("path");
    let workers = 8usize;

    let mut handles = Vec::with_capacity(workers);
    for idx in 0..workers {
        let root = dir.path().to_path_buf();
        let p = path.clone();
        handles.push(tokio::spawn(async move {
            let store = FilesystemObjectStore::open(root).expect("independent handle");
            store
                .put(&p, Bytes::from(format!("creator-{idx}")), PutMode::Create)
                .await
        }));
    }
    let mut created_token = None;
    let mut already_exists = 0usize;
    for h in handles {
        match h.await.expect("join") {
            Ok(stored) => {
                assert!(created_token.is_none(), "at most one Create may win");
                created_token = Some(stored.token);
            }
            Err(StoreError::AlreadyExists(_)) => already_exists += 1,
            Err(other) => panic!("unexpected Create error: {other}"),
        }
    }
    let tok0 = created_token.expect("exactly one Create must win");
    assert_eq!(already_exists, workers - 1);

    let mut cas_handles = Vec::with_capacity(workers);
    for idx in 0..workers {
        let root = dir.path().to_path_buf();
        let p = path.clone();
        let expected = tok0.clone();
        cas_handles.push(tokio::spawn(async move {
            let store = FilesystemObjectStore::open(root).expect("independent handle");
            store
                .put(
                    &p,
                    Bytes::from(format!("updater-{idx}")),
                    PutMode::Update(expected),
                )
                .await
        }));
    }
    let mut cas_winners = 0usize;
    let mut preconditions = 0usize;
    for h in cas_handles {
        match h.await.expect("join") {
            Ok(stored) => {
                assert_ne!(stored.token, tok0);
                cas_winners += 1;
            }
            Err(StoreError::Precondition(_)) => preconditions += 1,
            Err(other) => panic!("unexpected CAS Update error: {other}"),
        }
    }
    assert_eq!(cas_winners, 1);
    assert_eq!(preconditions, workers - 1);
}

#[tokio::test]
async fn unpolled_filesystem_futures_do_not_mutate_state() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open");
    let path = ObjectPath::parse("lazy/object").expect("path");
    tokio::select! {
        biased;
        () = std::future::ready(()) => {}
        _ = store.put(&path, Bytes::from_static(b"never-written"), PutMode::Create) => {
            panic!("biased ready branch must win without polling put");
        }
    }
    assert!(matches!(
        store.head(&path).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn corrupt_object_headers_fail_safely_without_panicking() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open");
    let bad_magic = ObjectPath::parse("corrupt/magic").expect("path");
    let huge_tok = ObjectPath::parse("corrupt/huge").expect("path");

    fs::create_dir_all(dir.path().join("objects/corrupt")).expect("mkdir");
    fs::write(
        dir.path().join("objects/corrupt/magic@obj"),
        b"BADMAGIC1234",
    )
    .expect("write");
    let mut huge = Vec::new();
    huge.extend_from_slice(OBJECT_MAGIC);
    huge.extend_from_slice(&u32::MAX.to_le_bytes());
    fs::write(dir.path().join("objects/corrupt/huge@obj"), &huge).expect("write");

    assert!(matches!(
        store.head(&bad_magic).await,
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        store.get(&huge_tok, None).await,
        Err(StoreError::Unavailable(_))
    ));
}
