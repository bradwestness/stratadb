use std::fs;
use std::num::NonZeroUsize;
use std::os::unix::net::UnixListener;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};
use tempfile::TempDir;

use super::FilesystemObjectStore;
use super::io::{OBJECT_MAGIC, sync_dir};
use super::lock::{LOCK_FILE_NAME, open_lock_file};

#[cfg(feature = "grpc")]
#[path = "upload_shutdown.rs"]
mod upload_shutdown;

#[path = "advisory_tests.rs"]
mod advisory_tests;
pub(super) use advisory_tests::PayloadStall;

#[test]
fn open_requires_durable_root_ancestry_even_after_a_failed_open() {
    let dir = TempDir::new().expect("tempdir");
    let base = dir.path().canonicalize().expect("resolve tempdir");
    let parent = base.join("new-parent");
    let root = parent.join("store");

    // Fail first at the immediate parent, then at the pre-existing ancestor.
    for fail_at in [parent.as_path(), base.as_path()] {
        let mut synced = Vec::new();
        let result = FilesystemObjectStore::open_with_dir_sync(root.clone(), |path| {
            if path == fail_at {
                return Err(std::io::Error::other("injected ancestor sync failure"));
            }
            sync_dir(path)?;
            synced.push(path.to_path_buf());
            Ok(())
        });
        assert!(matches!(result, Err(StoreError::Unavailable(message))
            if message.contains("injected ancestor sync failure")));
        assert!(root.is_dir());
        let required = [
            root.join("objects"),
            root.join("tmp"),
            root.clone(),
            parent.clone(),
        ];
        assert_eq!(synced, required[..if fail_at == parent { 3 } else { 4 }]);
    }

    FilesystemObjectStore::open(root).expect("retry with durable ancestors");
}

#[test]
fn symlinked_open_requires_target_and_alias_ancestry() {
    use std::os::unix::fs::symlink;

    let dir = TempDir::new().expect("tempdir");
    let base = dir.path().canonicalize().expect("resolve tempdir");
    let physical = base.join("data");
    let root = physical.join("new-parent/store");
    let aliases = base.join("aliases");
    let relay = base.join("relay");
    for path in [&root, &aliases, &relay] {
        fs::create_dir_all(path).expect("create test directory");
    }
    // Exercise both a root symlink and an aliased parent with an intermediate symlink.
    symlink(&root, aliases.join("root")).expect("symlink store root");
    symlink("../relay/link", aliases.join("parent")).expect("symlink through relay");
    symlink("../data/new-parent", relay.join("link")).expect("symlink store parent");

    for (configured, required) in [
        (aliases.join("root"), vec![&physical, &aliases]),
        (
            aliases.join("parent/store"),
            vec![&physical, &aliases, &relay],
        ),
    ] {
        for fail_at in required {
            let result = FilesystemObjectStore::open_with_dir_sync(configured.clone(), |path| {
                if path == fail_at {
                    return Err(std::io::Error::other(
                        "injected symlink ancestry sync failure",
                    ));
                }
                sync_dir(path)
            });
            assert!(matches!(result, Err(StoreError::Unavailable(message))
                if message.contains("injected symlink ancestry sync failure")));
        }
        FilesystemObjectStore::open(configured).expect("retry with durable ancestry");
    }
}

#[tokio::test]
async fn symlinked_store_subdirectories_require_durable_ancestry() {
    use std::os::unix::fs::symlink;

    let dir = TempDir::new().expect("tempdir");
    let base = dir.path().canonicalize().expect("resolve tempdir");
    let root = base.join("store");
    let data = base.join("data/staging");
    let staging = base.join("scratch/staging");
    let aliases = base.join("aliases");
    for path in [&root, &data.join("objects"), &staging.join("tmp"), &aliases] {
        fs::create_dir_all(path).expect("create directory");
    }
    symlink("../aliases/objects", root.join("objects")).expect("symlink objects alias");
    symlink("../data/staging/objects", aliases.join("objects")).expect("symlink objects target");
    symlink("../scratch/staging/tmp", root.join("tmp")).expect("symlink staging target");

    for fail_at in [&data, &aliases, &staging] {
        let result = FilesystemObjectStore::open_with_dir_sync(root.clone(), |path| {
            if path == fail_at {
                return Err(std::io::Error::other(
                    "injected subtree ancestry sync failure",
                ));
            }
            sync_dir(path)
        });
        assert!(matches!(result, Err(StoreError::Unavailable(message))
            if message.contains("injected subtree ancestry sync failure")));
    }

    let store = FilesystemObjectStore::open(root).expect("retry with durable subtree ancestry");
    let path = ObjectPath::parse("segments/node/1.stsg").expect("path");
    let bytes = Bytes::from_static(b"segment");
    let stored = store
        .put(&path, bytes.clone(), PutMode::Create)
        .await
        .expect("put");
    let object = store.get(&path, None).await.expect("get");
    assert_eq!(object.token, stored.token);
    assert_eq!(object.bytes, bytes);
    assert!(data.join("objects/segments/node/1.stsg@obj").is_file());
}

#[tokio::test]
async fn get_requires_directory_sync_after_an_indeterminate_rename() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open fs store");
    let path = ObjectPath::parse("segments/node/1.stsg").expect("path");
    let body = Bytes::from_static(b"segment");
    store
        .inner
        .fail_object_dir_sync
        .store(true, Ordering::Relaxed);

    assert!(matches!(
        store.put(&path, body.clone(), PutMode::Create).await,
        Err(StoreError::Indeterminate(_))
    ));
    let visible = store.head(&path).await.expect("renamed object is visible");
    let advisory = store.with_advisory_reads();
    for reader in [&store, &advisory] {
        assert!(matches!(
            reader.get(&path, Some(0..100)).await,
            Err(StoreError::Unavailable(_))
        ));
    }

    store
        .inner
        .fail_object_dir_sync
        .store(false, Ordering::Relaxed);
    for reader in [&store, &advisory] {
        let recovered = reader.get(&path, Some(0..100)).await.expect("durable read");
        assert_eq!(recovered.token, visible.token);
        assert_eq!(recovered.bytes, body);
    }
}

#[tokio::test]
async fn create_detects_an_occupied_slot_without_opening_it() {
    let dir = TempDir::new().unwrap();
    let store = FilesystemObjectStore::open(dir.path()).unwrap();
    let catalog = ObjectPath::parse("catalogs/minute").unwrap();
    let slot = dir.path().join("objects/catalogs/minute@obj");
    fs::create_dir(slot.parent().unwrap()).unwrap();
    // A Unix socket occupies a directory entry but cannot be opened as a file.
    let _listener = UnixListener::bind(&slot).unwrap();

    assert!(matches!(
        store
            .put(&catalog, Bytes::new(), PutMode::Create)
            .await,
        Err(StoreError::AlreadyExists(path)) if path == catalog
    ));
    assert!(slot.exists());
}

#[tokio::test]
async fn filesystem_object_store_passes_conformance_suite() {
    let dir = TempDir::new().expect("tempdir");
    let store = Arc::new(FilesystemObjectStore::open(dir.path()).expect("open fs store"));
    run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
        .await
        .expect("filesystem object store must pass OS1-OS11");
}

#[tokio::test]
async fn directory_page_can_discover_objects_while_another_writer_holds_the_store_lock() {
    let dir = TempDir::new().unwrap();
    let store = FilesystemObjectStore::open(dir.path()).unwrap();
    let prefix = ObjectPath::parse("catalogs").unwrap();
    let path = prefix.child("minute").unwrap();
    store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    let lock = open_lock_file(&dir.path().join(LOCK_FILE_NAME)).unwrap();
    lock.lock().unwrap();
    let page = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        store
            .with_advisory_reads()
            .list_child_objects_page(&prefix, None, NonZeroUsize::MIN),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(page.paths, [path]);
    drop(lock);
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
async fn malformed_object_headers_report_corruption() {
    let dir = TempDir::new().expect("tempdir");
    let store = FilesystemObjectStore::open(dir.path()).expect("open");
    let path = ObjectPath::parse("malformed").expect("path");
    let file = dir.path().join("objects/malformed@obj");
    let header = |len: u32, token: &[u8]| [OBJECT_MAGIC, &len.to_le_bytes()[..], token].concat();

    for (frame, expected) in [
        (b"BADMAGIC1234".to_vec(), "invalid header magic"),
        (OBJECT_MAGIC.to_vec(), "truncated header"),
        (header(0, b""), "invalid token length"),
        (header(u32::MAX, b""), "invalid token length"),
        (header(2, b"x"), "truncated header"),
        (header(1, b"\xff"), "invalid token UTF-8"),
    ] {
        fs::write(&file, frame).expect("write malformed frame");
        assert!(matches!(
            store.head(&path).await,
            Err(StoreError::Corrupt { path: actual, reason })
                if actual == path && reason.starts_with(expected)
        ));
        assert!(matches!(
            store.get(&path, None).await,
            Err(StoreError::Corrupt { path: actual, reason })
                if actual == path && reason.starts_with(expected)
        ));
    }
}

#[tokio::test]
async fn shallow_listing_skips_corrupt_objects_in_partition_subtrees() {
    let dir = TempDir::new().unwrap();
    let store = FilesystemObjectStore::open(dir.path().join("store")).unwrap();
    let prefix = ObjectPath::parse("partitions").unwrap();
    let head = prefix.child("p1/head").unwrap();
    let segment = prefix.child("p1/degraded/old-segment").unwrap();
    for path in [&head, &segment] {
        store
            .put(path, Bytes::from_static(b"body"), PutMode::Create)
            .await
            .unwrap();
    }
    let file = super::io::object_file_path(&store.inner.objects_root, &segment).unwrap();
    fs::write(file, b"invalid frame").unwrap();

    assert!(store.list(Some(&prefix), None).await.is_err());
    assert_eq!(
        store.list_child_prefixes(&prefix).await.unwrap(),
        [prefix.child("p1").unwrap()]
    );
    assert_eq!(
        store.get(&head, None).await.unwrap().bytes,
        Bytes::from_static(b"body")
    );
}

#[tokio::test]
async fn shallow_readback_keeps_one_directory_open_across_pages() {
    let dir = TempDir::new().unwrap();
    let store = FilesystemObjectStore::open(dir.path().join("store")).unwrap();
    let prefix = ObjectPath::parse("partitions/p1/degraded").unwrap();
    let expected = ["a", "b", "c"].map(|name| prefix.child(name).unwrap());
    for path in expected
        .iter()
        .cloned()
        .chain([prefix.child("nested/d").unwrap()])
    {
        store
            .put(&path, Bytes::new(), PutMode::Create)
            .await
            .unwrap();
    }
    let mut listing = store.child_object_listing(&prefix, NonZeroUsize::MIN, true);
    let first = listing.next_page().await.unwrap();
    assert!(first.paths.len() <= 1);
    assert!(first.continuation.is_some());
    // The open traversal can continue even after the original name is gone.
    fs::rename(
        store.inner.objects_root.join(prefix.as_str()),
        dir.path().join("renamed"),
    )
    .unwrap();
    let mut paths = first.paths;
    loop {
        let page = listing.next_page().await.unwrap();
        assert!(page.paths.len() <= 1);
        paths.extend(page.paths);
        if page.continuation.is_none() {
            break;
        }
    }
    paths.sort();
    assert_eq!(paths, expected);
}
